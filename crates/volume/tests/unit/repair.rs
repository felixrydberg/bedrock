use std::sync::Mutex;

use bedrock_lib::placement::Owner;
use bedrock_lib::storage::memory::MemoryEngine;

use super::*;

/// Sources of other cells may split a range differently; a copy counts how many cover each hash.
#[test]
fn coverage_counts_sources_per_hash() {
    let s = |start, end| Source {
        cell: "c".into(),
        node: "n".into(),
        start,
        end,
    };
    assert_eq!(coverage(&[s(0, 10), s(0, 5), s(5, 10)], 0, 10), 2);
    assert_eq!(coverage(&[s(0, 0), s(0, 10), s(10, 0)], 0, 0), 2);
    // Two of the first half and none of the second.
    assert_eq!(coverage(&[s(0, 5), s(0, 5)], 0, 10), 0);
    assert_eq!(coverage(&[], 0, 10), 0);
}

fn actor() -> pb::Actor {
    pb::Actor {
        namespace: "ns".into(),
        id: format!("eu_{}a", "c".repeat(25)),
        kind: 0,
    }
}

fn holder() -> pb::Holder {
    pb::Holder {
        cell: "cell-a".into(),
        host: "h".into(),
    }
}

/// A leaving owner's store, read in pages of two records. Before the second page it truncates the actor (as its
/// maintainer may while sealed), or a pushed set drops the range being copied.
struct Leaving {
    source: Arc<Store>,
    target: Arc<Store>,
    pages: Mutex<u32>,
    revoke: bool,
}

#[async_trait]
impl Peers for Leaving {
    async fn sources(&self, _: u64, _: u64) -> Result<Vec<Source>, Status> {
        unreachable!("a handoff copies from the leaving owner")
    }

    async fn slots(&self, _: &pb::Actor) -> Result<[String; actors::SLOTS], Status> {
        unreachable!("a handoff copies every actor")
    }

    async fn page(
        &self,
        _: &Source,
        request: pb::RepairRequest,
    ) -> Result<pb::RepairReply, Status> {
        let page = {
            let mut pages = self.pages.lock().unwrap();
            *pages += 1;
            *pages
        };
        if page == 2 {
            if self.revoke {
                self.target.keep(&[], &[(0, 0, 0)]).unwrap();
            } else {
                let actor = store::Actor::new(&actor()).unwrap();
                self.source.truncate(&actor, 2).unwrap();
            }
        }
        let (records, more) = self
            .source
            .records(request.start, request.end, &request.after, 2)
            .unwrap();
        // A read of one actor again asks for no marks.
        let (closed, left) = (request.closed_after)
            .map(|after| self.source.closed_after(&after, 2))
            .unwrap_or_default();
        Ok(pb::RepairReply {
            records,
            more: more || left,
            repaired: Vec::new(),
            closed,
        })
    }
}

fn source() -> Arc<Store> {
    let store = Store::new(Arc::new(MemoryEngine::new("volume")));
    let actor = store::Actor::new(&actor()).unwrap();
    store.claim(&actor, &holder(), 1, 0, |_| false).unwrap();
    let entries = (1..=3)
        .map(|seq| pb::Entry {
            seq,
            epoch: 1,
            changes: vec![pb::Change {
                key: format!("k{seq}").into_bytes(),
                value: Some(vec![1].into()),
            }],
            ..Default::default()
        })
        .collect();
    store
        .append(
            &actor,
            &pb::AppendRequest {
                holder: Some(holder()),
                epoch: 1,
                entries,
                commit: 3,
                ..Default::default()
            },
        )
        .unwrap();
    Arc::new(store)
}

fn handoff() -> Directory {
    Directory::from([(
        0,
        vec![
            Owner {
                node: "c".into(),
                state: State::Leaving,
            },
            Owner {
                node: "d".into(),
                state: State::Populating,
            },
        ],
    )])
}

async fn copied(revoke: bool) -> (Arc<Store>, bool) {
    let target = Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    decide(&target, &Directory::new(), "d").unwrap();
    let peers = Arc::new(Leaving {
        source: source(),
        target: target.clone(),
        pages: Mutex::new(0),
        revoke,
    });
    let held = Repair::new(target.clone(), peers, "d", "cell-c")
        .tick(&handoff(), &BTreeMap::new())
        .await
        .unwrap();
    (target, held)
}

#[tokio::test]
async fn an_actor_truncated_between_pages_is_read_again_whole() {
    let (target, held) = copied(false).await;
    assert!(held);
    let actor = store::Actor::new(&actor()).unwrap();
    let (answer, entries, _) = target.log(&actor, &holder(), 1, 0, 10).unwrap();
    let slot = answer.slot.unwrap();
    assert_eq!((slot.flushed, slot.flushed_epoch), (2, 1));
    assert_eq!(entries.iter().map(|e| e.seq).collect::<Vec<_>>(), [3]);
}

/// Marks come in pages of their own, which go on after the last record (#245).
#[tokio::test]
async fn a_copy_takes_every_page_of_closed_namespaces() {
    let marks: Vec<_> = (0..15)
        .map(|i| pb::Closed {
            namespace: format!("closed-{i:02}"),
            at_ms: 1,
        })
        .collect();
    let source = source();
    source.close(&marks).unwrap();
    let target = Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    decide(&target, &Directory::new(), "d").unwrap();
    let peers = Arc::new(Leaving {
        source,
        target: target.clone(),
        pages: Mutex::new(0),
        revoke: false,
    });
    let repair = Repair::new(target.clone(), peers, "d", "cell-c");
    assert!(repair.tick(&handoff(), &BTreeMap::new()).await.unwrap());
    assert_eq!(target.closed_after("", 99), (marks, false));
}

#[tokio::test]
async fn a_copy_whose_range_a_pushed_set_dropped_is_not_held() {
    let (target, held) = copied(true).await;
    assert!(!held);
    assert!(!target.held().overlaps(0, 0));
}

#[tokio::test]
async fn a_copy_made_for_another_assignment_is_made_again() {
    let target = Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    decide(&target, &Directory::new(), "d").unwrap();
    // A copy from an earlier assignment of the range, at generation 1.
    target.hold(0, 0, 1).unwrap();
    let peers = Arc::new(Leaving {
        source: source(),
        target: target.clone(),
        pages: Mutex::new(5),
        revoke: false,
    });
    let repair = Repair::new(target.clone(), peers, "d", "cell-c");
    let generations = BTreeMap::from([(0, BTreeMap::from([("d".to_owned(), 2)]))]);
    assert!(repair.tick(&handoff(), &generations).await.unwrap());
    assert_eq!(target.held().generation(0, 0), Some(2));
    let actor = store::Actor::new(&actor()).unwrap();
    let (_, entries, _) = target.log(&actor, &holder(), 1, 0, 10).unwrap();
    assert_eq!(entries.len(), 3, "the copy is the leaving owner's");
    // The same assignment's copy is not made again.
    assert!(!repair.tick(&handoff(), &generations).await.unwrap());
}

#[test]
fn a_log_rewritten_at_the_same_seqs_is_torn() {
    let (records, _) = source().records(0, 0, &[], store::MAX_LIMIT).unwrap();
    assert!(consistent(&records).unwrap());
    // Another holder replaced the last entry after the claim's page: its seqs still run to the claim's end.
    let mut torn = records.clone();
    let last = torn
        .iter_mut()
        .rfind(|r| r.key.ends_with(&3u64.to_be_bytes()))
        .unwrap();
    let mut entry = pb::Entry::decode(last.value.as_slice()).unwrap();
    entry.epoch = 2;
    last.value = entry.encode_to_vec();
    assert!(!consistent(&torn).unwrap());
}

/// No other slot holds anything: a repair copies nothing and leaves the range repaired.
struct Nobody;

#[async_trait]
impl Peers for Nobody {
    async fn sources(&self, _: u64, _: u64) -> Result<Vec<Source>, Status> {
        Ok(Vec::new())
    }

    async fn slots(&self, _: &pb::Actor) -> Result<[String; actors::SLOTS], Status> {
        unreachable!("nothing is copied")
    }

    async fn page(&self, _: &Source, _: pb::RepairRequest) -> Result<pb::RepairReply, Status> {
        unreachable!("there are no sources")
    }
}

#[tokio::test(start_paused = true)]
async fn a_fresh_store_given_a_range_again_repairs_its_old_copy() {
    // A cell's first owner holds its range at generation 1, with an actor in it.
    let target = source();
    decide(&target, &Directory::new(), "d").unwrap();
    target.hold(0, 0, 1).unwrap();
    let ready = Directory::from([(
        0,
        vec![Owner {
            node: "d".into(),
            state: State::Ready,
        }],
    )]);
    let generations = BTreeMap::from([(0, BTreeMap::from([("d".to_owned(), 2)]))]);
    let repair = Repair::new(target.clone(), Arc::new(Nobody), "d", "cell-c");
    assert!(held_after_hold(&repair, &ready, &generations).await);
    assert_eq!(target.held().generation(0, 0), Some(2));
    assert!(
        target.repaired().overlaps(0, 0),
        "the range is repaired, not trusted"
    );
    let (records, _) = target.records(0, 0, &[], store::MAX_LIMIT).unwrap();
    assert!(records.is_empty(), "the stale copy is gone");
}

#[tokio::test(start_paused = true)]
async fn a_revoked_copy_leaves_the_range_untrusted_and_a_later_ready_range_repairs() {
    // A fresh store's handoff copy is revoked partway: part of the leaving owner's actor is left behind, unheld.
    let (target, held) = copied(true).await;
    assert!(!held);
    assert!(!target.trusts(0, 0));
    let ready = Directory::from([(
        0,
        vec![Owner {
            node: "d".into(),
            state: State::Ready,
        }],
    )]);
    let generations = BTreeMap::from([(0, BTreeMap::from([("d".to_owned(), 2)]))]);
    let repair = Repair::new(target.clone(), Arc::new(Nobody), "d", "cell-c");
    assert!(held_after_hold(&repair, &ready, &generations).await);
    assert!(
        target.repaired().overlaps(0, 0),
        "the range is repaired, not trusted"
    );
    let (records, _) = target.records(0, 0, &[], store::MAX_LIMIT).unwrap();
    assert!(records.is_empty(), "the partial copy is gone");
}

#[tokio::test]
async fn a_cell_s_first_owner_holds_its_range_without_a_repair() {
    let target = Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    decide(&target, &Directory::new(), "d").unwrap();
    let ready = Directory::from([(
        0,
        vec![Owner {
            node: "d".into(),
            state: State::Ready,
        }],
    )]);
    let generations = BTreeMap::from([(0, BTreeMap::from([("d".to_owned(), 1)]))]);
    let held = Repair::new(target.clone(), Arc::new(Nobody), "d", "cell-c")
        .tick(&ready, &generations)
        .await
        .unwrap();
    assert!(held);
    assert_eq!(target.fresh(), Some(true));
    assert!(!target.repaired().overlaps(0, 0));
}

/// Seed 16 (#85 / B-59): a bootstrap owner that forgot one range still holds a range it never held without a repair,
/// while the forgotten range repairs. Before, the forget made the whole store untrusted, and two such owners of one
/// range each waited on the other as a repair source.
#[tokio::test(start_paused = true)]
async fn a_forgotten_range_leaves_a_never_held_range_trusted() {
    let target = Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    decide(&target, &Directory::new(), "d").unwrap();
    let (half, gone) = (1u64 << 63, (0, 1u64 << 63, 1));
    target.hold(gone.0, gone.1, gone.2).unwrap();
    target.keep(&[], &[gone]).unwrap();
    let mine = || {
        vec![Owner {
            node: "d".into(),
            state: State::Ready,
        }]
    };
    let ready = Directory::from([(0, mine()), (half, mine())]);
    let generations = BTreeMap::from([
        (0, BTreeMap::from([("d".to_owned(), 2)])),
        (half, BTreeMap::from([("d".to_owned(), 2)])),
    ]);
    let repair = Repair::new(target.clone(), Arc::new(Nobody), "d", "cell-c");
    assert!(repair.tick(&ready, &generations).await.unwrap());
    assert_eq!(target.held().generation(half, 0), Some(2));
    assert!(
        !target.repaired().overlaps(half, 0),
        "the never-held range is trusted"
    );
    tokio::time::sleep(HOLD).await;
    assert!(repair.tick(&ready, &generations).await.unwrap());
    assert_eq!(target.held().generation(0, half), Some(2));
    assert!(
        target.repaired().overlaps(0, half),
        "the forgotten range is repaired, not trusted"
    );
}

#[tokio::test]
async fn records_of_a_range_left_without_a_mark_are_cleared_once_another_owner_is_ready() {
    // A pushed set forgot the hold before the revoke was seen: the records stay, with no held or sealed mark.
    let target = source();
    decide(&target, &Directory::new(), "d").unwrap();
    let elsewhere = Directory::from([(
        0,
        vec![Owner {
            node: "e".into(),
            state: State::Ready,
        }],
    )]);
    Repair::new(target.clone(), Arc::new(Nobody), "d", "cell-c")
        .tick(&elsewhere, &BTreeMap::new())
        .await
        .unwrap();
    let (records, _) = target.records(0, 0, &[], store::MAX_LIMIT).unwrap();
    assert!(records.is_empty());
}

#[test]
fn a_log_record_whose_key_names_another_entry_is_corruption() {
    let (mut records, _) = source().records(0, 0, &[], store::MAX_LIMIT).unwrap();
    let last = records
        .iter_mut()
        .rfind(|r| r.key.ends_with(&3u64.to_be_bytes()))
        .unwrap();
    let mut entry = pb::Entry::decode(last.value.as_slice()).unwrap();
    entry.seq = 4;
    last.value = entry.encode_to_vec();
    assert_eq!(
        consistent(&records).unwrap_err().code(),
        tonic::Code::DataLoss
    );
}

/// Two other slots of the range, read in one page each; the first reports its range repaired when `repaired` is set.
struct Two {
    stores: [Arc<Store>; 2],
    repaired: bool,
}

#[async_trait]
impl Peers for Two {
    async fn sources(&self, start: u64, end: u64) -> Result<Vec<Source>, Status> {
        Ok((0..2)
            .map(|i| Source {
                cell: "cell-c".into(),
                node: format!("n{i}"),
                start,
                end,
            })
            .collect())
    }

    async fn slots(&self, _: &pb::Actor) -> Result<[String; actors::SLOTS], Status> {
        Ok(std::array::from_fn(|_| "cell-c".to_owned()))
    }

    async fn page(
        &self,
        source: &Source,
        request: pb::RepairRequest,
    ) -> Result<pb::RepairReply, Status> {
        let first = source.node == "n0";
        let store = &self.stores[usize::from(!first)];
        let (records, more) = store
            .records(request.start, request.end, &request.after, request.limit)
            .unwrap();
        let repaired = if first && self.repaired {
            vec![pb::HashSpan { start: 0, end: 0 }]
        } else {
            Vec::new()
        };
        Ok(pb::RepairReply {
            records,
            more,
            repaired,
            closed: (request.closed_after)
                .map(|after| store.closed_after(&after, store::MAX_LIMIT).0)
                .unwrap_or_default(),
        })
    }
}

/// A store that lost its disk while owning the range repairs it from `peers`.
async fn repaired_from(peers: Two) -> Arc<Store> {
    let ready = Directory::from([(
        0,
        vec![Owner {
            node: "d".into(),
            state: State::Ready,
        }],
    )]);
    let target = Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    decide(&target, &ready, "d").unwrap();
    let generations = BTreeMap::from([(0, BTreeMap::from([("d".to_owned(), 1)]))]);
    assert!(
        held_after_hold(
            &Repair::new(target.clone(), Arc::new(peers), "d", "cell-c"),
            &ready,
            &generations
        )
        .await
    );
    target
}

/// A repair copies only [`HOLD`] after its first try, so a claim attempt in flight at the
/// loss has finished or given up and any grant the lost copy gave it is at a peer too (`volume.tla` `Held`, bug
/// "unheld", #77 / B-58). Needs a paused clock.
async fn held_after_hold(
    repair: &Repair,
    view: &Directory,
    generations: &BTreeMap<u64, BTreeMap<String, u64>>,
) -> bool {
    assert!(
        !repair.tick(view, generations).await.unwrap(),
        "copied before the hold"
    );
    tokio::time::sleep(HOLD - Duration::from_millis(1)).await;
    assert!(
        !repair.tick(view, generations).await.unwrap(),
        "copied before the hold"
    );
    tokio::time::sleep(Duration::from_millis(1)).await;
    repair.tick(view, generations).await.unwrap()
}

/// #268: a node lost a range it was about to copy and got it back before a pass saw the loss. The owner replaced now is
/// another one, so its claims are waited out from the start.
#[tokio::test(start_paused = true)]
async fn a_range_given_again_waits_out_the_hold_again() {
    let target = Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    decide(&target, &Directory::new(), "d").unwrap();
    let view = Directory::from([(
        0,
        vec![Owner {
            node: "d".into(),
            state: State::Populating,
        }],
    )]);
    let given = |generation| BTreeMap::from([(0, BTreeMap::from([("d".to_owned(), generation)]))]);
    let repair = Repair::new(target.clone(), Arc::new(Nobody), "d", "cell-c");
    assert!(!repair.tick(&view, &given(1)).await.unwrap());
    tokio::time::sleep(HOLD).await;
    assert!(held_after_hold(&repair, &view, &given(2)).await);
    assert_eq!(target.held().generation(0, 0), Some(2));
}

fn voting(store: &Store, actor: &pb::Actor) -> pb::Slot {
    let actor = store::Actor::new(actor).unwrap();
    store.reserve(&actor, 9, 0).unwrap().slot.unwrap()
}

/// An actor neither other slot had a record of votes after a repair that copied both, none repaired: two repairs of
/// one range no longer leave it without a quorum (#77 / B-58, `volume.tla` `Blank` and `UntouchedVotes`). A repaired
/// source keeps the mark, and its actors stay repaired above what it reserved.
#[tokio::test(start_paused = true)]
async fn a_repair_from_two_unrepaired_slots_lets_unseen_actors_vote() {
    let empty = || Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    let unseen = pb::Actor {
        id: format!("eu_{}a", "d".repeat(25)),
        ..actor()
    };

    // The copy after the hold also brings the marks of deleted namespaces, whichever slot has them (#245).
    let marks = [pb::Closed {
        namespace: "deleted".into(),
        at_ms: 1,
    }];
    let marking = empty();
    marking.close(&marks).unwrap();
    let clean = repaired_from(Two {
        stores: [empty(), marking],
        repaired: false,
    })
    .await;
    assert_eq!(clean.closed_after("", 9).0, marks);
    assert!(!clean.repaired().overlaps(0, 0));
    assert!(voting(&clean, &unseen).voting);

    let marked = repaired_from(Two {
        stores: [empty(), empty()],
        repaired: true,
    })
    .await;
    assert!(marked.repaired().overlaps(0, 0));
    assert!(!voting(&marked, &unseen).voting);

    // The first source repaired the actor from a slot that held it; the copy here keeps it repaired.
    let held = source();
    let (records, _) = held.records(0, 0, &[], store::MAX_LIMIT).unwrap();
    let repaired = empty();
    repaired.install(&records, true).unwrap();
    let copy = repaired_from(Two {
        stores: [repaired, empty()],
        repaired: false,
    })
    .await;
    let slot = voting(&copy, &actor());
    assert!(!slot.voting);
    assert!(
        slot.reserved >= 1,
        "the floor is what the repaired copy reserved"
    );
}

/// Routes that lag the view: only the first of the two other owners is listed.
struct Lagging(Two);

#[async_trait]
impl Peers for Lagging {
    async fn sources(&self, start: u64, end: u64) -> Result<Vec<Source>, Status> {
        let mut sources = self.0.sources(start, end).await?;
        sources.truncate(1);
        Ok(sources)
    }

    async fn slots(&self, actor: &pb::Actor) -> Result<[String; actors::SLOTS], Status> {
        self.0.slots(actor).await
    }

    async fn page(
        &self,
        source: &Source,
        request: pb::RepairRequest,
    ) -> Result<pb::RepairReply, Status> {
        self.0.page(source, request).await
    }
}

/// A repair whose routes list one source while this node's view lists two waits for the routes, rather than copying one
/// slot and leaving the range marked `repaired` with nothing to lift it (soak seed 1, #77 / B-58).
#[tokio::test(start_paused = true)]
async fn a_repair_waits_for_routes_that_list_every_other_owner() {
    let empty = || Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    let owner = |node: &str| Owner {
        node: node.into(),
        state: State::Ready,
    };
    let view = Directory::from([(0, vec![owner("d"), owner("n0"), owner("n1")])]);
    let target = empty();
    decide(&target, &view, "d").unwrap();
    let generations = BTreeMap::from([(0, BTreeMap::from([("d".to_owned(), 1)]))]);
    let two = || Two {
        stores: [empty(), empty()],
        repaired: false,
    };
    let held = Repair::new(target.clone(), Arc::new(Lagging(two())), "d", "cell-c")
        .tick(&view, &generations)
        .await
        .unwrap();
    assert!(!held, "one listed source is not enough");
    let repair = Repair::new(target.clone(), Arc::new(two()), "d", "cell-c");
    assert!(held_after_hold(&repair, &view, &generations).await);
    assert!(
        !target.repaired().overlaps(0, 0),
        "both copied, so the mark is lifted"
    );
}
