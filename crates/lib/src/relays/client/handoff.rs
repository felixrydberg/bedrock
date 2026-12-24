use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;
use tonic::Status;

use super::consumer::Consumer;
use super::driver::send;
use super::markers::held;
use super::{Progress, Pushed, Scope, Selection, Target, changed, local, range, span, storage};
use crate::relays::ranges::{self, Range};
use crate::replication::log::Watched;
use crate::replication::pb;
use crate::storage::{StorageEngine, WriteBatch, l2_span};

/// Members whose copy of `dataset` is quarantined, with the quarantined ranges ([`ranges::Unhealthy`]).
fn unhealthy(members: &BTreeMap<String, pb::Member>, dataset: &str) -> ranges::Unhealthy {
    members
        .values()
        .filter_map(|member| {
            let ranges = crate::membership::quarantined(member, dataset)?;
            Some((member.node_id.clone(), ranges))
        })
        .collect()
}

/// Applies each pushed range set whose revision the member's own directory view has reached: follows new ranges,
/// narrows split ones, drops revoked ones the view confirms and refuses the rest, then acknowledges the set. The
/// relay counts acknowledgements toward readiness only after that (`docs/spec/handoff.tla`, `ReadyFor`).
pub(super) async fn settle(
    requests: &mpsc::Sender<pb::RelayRequest>,
    consumers: &mut BTreeMap<Scope, Consumer>,
    pushed: &mut Pushed,
    progress: &Mutex<Progress>,
    changes: &Watched<u64>,
) -> Result<(), Status> {
    let Some((node, view)) = pushed.me.clone() else {
        pushed.pending.clear();
        return Ok(());
    };
    let Some(membership) = consumers.get(&view).filter(|c| c.validated()) else {
        return Ok(());
    };
    let due: Vec<String> = pushed
        .pending
        .iter()
        .filter(|(_, frame)| frame.revision <= membership.applied)
        .map(|(dataset, _)| dataset.clone())
        .collect();
    if due.is_empty() {
        return Ok(());
    }
    let (members, directories) =
        crate::membership::read(membership.target.engine.as_ref(), &membership.target.prefix)?;
    for dataset in due {
        let frame = pushed.pending.remove(&dataset).unwrap();
        // A replacement set supersedes its old merges even if local storage cannot read the new plan.
        pushed.merges.remove(&dataset);
        let mut refused = Vec::new();
        let mut reasons = Vec::new();
        if let Some(engine) = pushed.ranged.get(&dataset).cloned() {
            let held: Vec<Range> = pushed
                .groups
                .keys()
                .filter(|(d, _)| *d == dataset)
                .map(|(_, range)| *range)
                .collect();
            // A range unreadable when the session started has no group, and only this can still drop it.
            let stored: Vec<Range> = match self::held(engine.as_ref(), &dataset) {
                Err(error) if local(&error) => {
                    tracing::warn!(%dataset, %error, "stored ranges unreadable; refusing this set");
                    // Stored drops are unknown; refuse the whole space, including an empty pushed set.
                    let ack = pb::RangesAck {
                        dataset,
                        revision: frame.revision,
                        refused: vec![pb::Span { start: 0, end: 0 }],
                        reason: error.to_string(),
                        ..Default::default()
                    };
                    send(
                        requests,
                        pb::RelayRequest {
                            kind: Some(pb::relay_request::Kind::Ranges(ack)),
                        },
                    )
                    .await?;
                    continue;
                }
                stored => stored?.into_iter().collect(),
            };
            let plan = ranges::plan(&held, &stored, &frame.spans)?;
            // Held ranges a refused cut leaves whole: a merge or new range over them waits for the next push.
            let mut blocked = Vec::new();
            for change in &plan.changed {
                let unhealthy = unhealthy(&members, &dataset);
                let confirmed =
                    ranges::confirm(directories.get(&dataset), &node, change, &unhealthy);
                let confirmed = match confirmed {
                    Ok(confirmed) => confirmed,
                    Err(reason) => {
                        tracing::warn!(%dataset, held = ?change.held, %reason, "refused a revoke the directory view does not confirm");
                        refused.extend(change.dropped.iter().filter_map(|d| span(Some(*d))));
                        reasons.push(reason);
                        blocked.push(change.held);
                        continue;
                    }
                };
                let narrowed = narrow(
                    &dataset, &engine, confirmed, consumers, pushed, progress, changes,
                )?;
                if narrowed.is_empty() {
                    let dropped = if change.dropped.is_empty() {
                        std::slice::from_ref(&change.held)
                    } else {
                        &change.dropped
                    };
                    refused.extend(dropped.iter().filter_map(|d| span(Some(*d))));
                    reasons.push("stored range progress unreadable".into());
                    blocked.push(change.held);
                    continue;
                }
                for kind in narrowed {
                    send(requests, pb::RelayRequest { kind: Some(kind) }).await?;
                }
            }
            let clear = |range: &Range| !blocked.iter().any(|b| ranges::overlaps(*b, *range));
            // The latest set decides: a merge it no longer has is dropped before it starts.
            let merges = plan.merged.iter().filter(|m| clear(&m.into)).cloned();
            pushed.merges.insert(dataset.clone(), merges.collect());
            for absorbed in plan.absorbed.iter().filter(|a| clear(&a.into)) {
                for kind in absorb(
                    &dataset, &engine, absorbed, consumers, pushed, progress, changes,
                )? {
                    send(requests, pb::RelayRequest { kind: Some(kind) }).await?;
                }
            }
            for range in plan.added.into_iter().filter(clear) {
                // Where each namespace resumes; the relay starts the others at their first revision, as a new range does.
                let mut from_namespaces = BTreeMap::new();
                for consumer in Consumer::missing(&dataset, range, &engine, |scope| {
                    consumers.contains_key(scope)
                })? {
                    if consumer.resume() != 1 {
                        from_namespaces.insert(
                            consumer.target.selection.namespace.clone(),
                            consumer.resume(),
                        );
                    }
                    let scope = consumer.scope();
                    changed(progress, changes, |state| {
                        state.scopes.insert(
                            scope.clone(),
                            (consumer.applied, None, consumer.validated()),
                        );
                    });
                    consumers.insert(scope, consumer);
                }
                pushed
                    .groups
                    .insert((dataset.clone(), range), engine.clone());
                let follow = pb::Follow {
                    dataset: dataset.clone(),
                    namespace: String::new(),
                    from: 0,
                    span: span(Some(range)),
                    from_namespaces,
                    ..Default::default()
                };
                send(
                    requests,
                    pb::RelayRequest {
                        kind: Some(pb::relay_request::Kind::Follow(follow)),
                    },
                )
                .await?;
            }
        }
        // A held range the set drops is forgotten only as the view confirms, as a streamed one is deleted
        // (`handoff.tla`, `Confirms`): a relay that lost its view pushes an empty set, and every owner forgetting at
        // once would repair from no held copy (#77 / B-58).
        let mut confirmed = true;
        let all = pushed
            .holdings
            .get(&dataset)
            .map(|h| h.all(&dataset))
            .unwrap_or_default();
        if pushed.holdings.contains_key(&dataset) {
            let held: Vec<Range> = all.iter().filter_map(|s| range(Some(s))).collect();
            for change in ranges::plan(&held, &[], &frame.spans)?.changed {
                let unhealthy = unhealthy(&members, &dataset);
                if let Err(reason) =
                    ranges::confirm(directories.get(&dataset), &node, &change, &unhealthy)
                {
                    tracing::warn!(%dataset, held = ?change.held, %reason, "refused forgetting a range the directory view does not confirm");
                    refused.extend(change.dropped.iter().filter_map(|d| span(Some(*d))));
                    reasons.push(reason);
                    confirmed = false;
                }
            }
        }
        let report = holdings(pushed, &frame, confirmed.then_some(all.as_slice()));
        if confirmed && pushed.holdings.contains_key(&dataset) {
            pushed.applied.insert(dataset.clone(), frame.clone());
        }
        let ack = pb::RangesAck {
            dataset,
            revision: frame.revision,
            refused,
            reason: reasons.join("; "),
            ..report
        };
        send(
            requests,
            pb::RelayRequest {
                kind: Some(pb::relay_request::Kind::Ranges(ack)),
            },
        )
        .await?;
    }
    Ok(())
}

/// The report on what the member holds of `frame`'s dataset, as the `ready` and `generations` of an acknowledgement:
/// nothing for a dataset relays stream unless it reports holdings, or when its record cannot be written. `settle` for a
/// newly applied set, with the held ranges whose drops were confirmed; a later report only reads.
pub(super) fn holdings(
    pushed: &Pushed,
    frame: &pb::Ranges,
    settle: Option<&[pb::Span]>,
) -> pb::RangesAck {
    let Some(holdings) = pushed.holdings.get(&frame.dataset) else {
        return pb::RangesAck::default();
    };
    let held = if let Some(confirmed) = settle {
        // Reporting none keeps every range of the set unready. A later report reads the marks, inside this set and for its
        // generations only, so a span this failed to forget is still not reported.
        holdings
            .settle(&frame.dataset, &frame.spans, &frame.generations, confirmed)
            .unwrap_or_else(|error| {
                tracing::warn!(dataset = %frame.dataset, %error, "held ranges unknown; reporting none");
                Vec::new()
            })
    } else {
        holdings.held(&frame.dataset, &frame.spans, &frame.generations)
    };
    pb::RangesAck {
        dataset: frame.dataset.clone(),
        revision: frame.revision,
        generations: held.iter().map(|(_, g)| *g).collect(),
        ready: held.into_iter().map(|(s, _)| s).collect(),
        ..Default::default()
    }
}

/// Joins the consumers of each pending merge whose parts agree: every namespace of the dataset has a validated consumer
/// for every part, all at one revision. One atomic batch retires them and gives the merged range that coverage
/// (`docs/spec/merge.tla`); merging at a lower revision would roll a part back, at a higher one skip some of its events.
/// Returns the requests that move the relay's streams to the merged ranges. Write and consumer errors propagate.
pub(super) fn join(
    consumers: &mut BTreeMap<Scope, Consumer>,
    pushed: &mut Pushed,
    progress: &Mutex<Progress>,
    changes: &Watched<u64>,
) -> Result<Vec<pb::relay_request::Kind>, Status> {
    let mut requests = Vec::new();
    for (dataset, merges) in pushed.merges.clone() {
        let Some(engine) = pushed.ranged.get(&dataset).cloned() else {
            continue;
        };
        for merge in merges {
            let mut scopes = Vec::new();
            let mut level = true;
            for namespace in crate::placement::namespaces(&dataset) {
                let parts: Vec<Scope> = merge
                    .parts
                    .iter()
                    .map(|part| (dataset.clone(), (*namespace).to_owned(), Some(*part)))
                    .collect();
                let applied: Option<BTreeSet<u64>> = parts
                    .iter()
                    .map(|scope| {
                        consumers
                            .get(scope)
                            .filter(|c| c.validated())
                            .map(|c| c.applied)
                    })
                    .collect();
                level &= applied.is_some_and(|applied| applied.len() == 1);
                scopes.extend(parts);
            }
            if !level {
                continue;
            }
            let mut batch = WriteBatch::default();
            for scope in &scopes {
                consumers[scope].retire(&mut batch);
            }
            for scope in scopes
                .iter()
                .filter(|scope| scope.2 == Some(merge.parts[0]))
            {
                consumers[scope].carry(&mut batch, merge.into);
            }
            if let Err(error) = engine.write(batch) {
                // The batch may have committed, so these cursors may no longer be stored.
                for scope in &scopes {
                    consumers.get_mut(scope).unwrap().distrust();
                }
                return Err(storage(error));
            }
            for scope in &scopes {
                consumers.remove(scope);
            }
            changed(progress, changes, |state| {
                for scope in &scopes {
                    state.scopes.remove(scope);
                    state.rebuilt.remove(scope);
                }
            });
            let group = Target {
                selection: Selection {
                    dataset: dataset.clone(),
                    namespace: String::new(),
                },
                engine: engine.clone(),
                prefix: Vec::new(),
                span: None,
            };
            let mut from_namespaces = BTreeMap::new();
            for namespace in crate::placement::namespaces(&dataset) {
                let consumer = Consumer::in_range(&group, namespace, merge.into)?;
                from_namespaces.insert((*namespace).to_owned(), consumer.resume());
                let scope = consumer.scope();
                changed(progress, changes, |state| {
                    state.scopes.insert(
                        scope.clone(),
                        (consumer.applied, None, consumer.validated()),
                    );
                });
                consumers.insert(scope, consumer);
            }
            for part in &merge.parts {
                pushed.groups.remove(&(dataset.clone(), *part));
                pushed.retired.insert((dataset.clone(), *part));
                requests.push(pb::relay_request::Kind::Unfollow(pb::Unfollow {
                    dataset: dataset.clone(),
                    namespace: String::new(),
                    span: span(Some(*part)),
                }));
            }
            pushed
                .groups
                .insert((dataset.clone(), merge.into), engine.clone());
            requests.push(pb::relay_request::Kind::Follow(pb::Follow {
                dataset: dataset.clone(),
                namespace: String::new(),
                from: 0,
                span: span(Some(merge.into)),
                from_namespaces,
                ..Default::default()
            }));
            if let Some(pending) = pushed.merges.get_mut(&dataset) {
                pending.retain(|m| *m != merge);
            }
        }
    }
    pushed.merges.retain(|_, merges| !merges.is_empty());
    Ok(requests)
}

/// Retires the consumers of held ranges inside `absorbed.into`, which the caller then follows as a new range: it
/// bootstraps over their data, which is never dropped. Returns the requests that end the parts' streams. Write errors
/// propagate.
fn absorb(
    dataset: &str,
    engine: &Arc<dyn StorageEngine>,
    absorbed: &ranges::Merge,
    consumers: &mut BTreeMap<Scope, Consumer>,
    pushed: &mut Pushed,
    progress: &Mutex<Progress>,
    changes: &Watched<u64>,
) -> Result<Vec<pb::relay_request::Kind>, Status> {
    let scopes: Vec<Scope> = consumers
        .keys()
        .filter(|(d, _, range)| d == dataset && range.is_some_and(|r| absorbed.parts.contains(&r)))
        .cloned()
        .collect();
    let mut batch = WriteBatch::default();
    for scope in &scopes {
        consumers[scope].retire(&mut batch);
    }
    engine.write(batch).map_err(storage)?;
    for scope in &scopes {
        consumers.remove(scope);
    }
    changed(progress, changes, |state| {
        for scope in &scopes {
            state.scopes.remove(scope);
            state.rebuilt.remove(scope);
        }
    });
    let mut requests = Vec::new();
    for part in &absorbed.parts {
        pushed.groups.remove(&(dataset.to_owned(), *part));
        pushed.retired.insert((dataset.to_owned(), *part));
        requests.push(pb::relay_request::Kind::Unfollow(pb::Unfollow {
            dataset: dataset.to_owned(),
            namespace: String::new(),
            span: span(Some(*part)),
        }));
    }
    Ok(requests)
}

/// Carries a held range's coverage to the parts a split kept and deletes the dropped parts in one atomic batch, then
/// attempts to compact them. Returns the requests that move the relay's streams to the kept parts. Unreadable local
/// stored progress leaves the change unconfirmed and returns no requests. Other read, write and consumer initialization
/// errors propagate; compaction errors are logged and do not fail the operation.
pub(super) fn narrow(
    dataset: &str,
    engine: &Arc<dyn StorageEngine>,
    confirmed: ranges::Confirmed<'_>,
    consumers: &mut BTreeMap<Scope, Consumer>,
    pushed: &mut Pushed,
    progress: &Mutex<Progress>,
    changes: &Watched<u64>,
) -> Result<Vec<pb::relay_request::Kind>, Status> {
    let change = confirmed.change();
    let scopes: Vec<Scope> = consumers
        .keys()
        .filter(|(d, _, range)| d == dataset && *range == Some(change.held))
        .cloned()
        .collect();
    let group = Target {
        selection: Selection {
            dataset: dataset.to_owned(),
            namespace: String::new(),
        },
        engine: engine.clone(),
        prefix: Vec::new(),
        span: None,
    };
    let mut batch = WriteBatch::default();
    for &(start, end) in &change.dropped {
        batch.delete_range(l2_span(start, end));
    }
    // Left behind, stored progress would resume over deleted or replaced data. It may have no consumer yet, and an earlier
    // attempt that committed but reported failure can have left it on parts of the range, which no group follows.
    let stored = match held(engine.as_ref(), dataset) {
        Err(error) if local(&error) => {
            tracing::warn!(%dataset, %error, "stored ranges unreadable; refusing this change");
            return Ok(Vec::new());
        }
        stored => stored?,
    };
    let followed = |range: &Range| pushed.groups.contains_key(&(dataset.to_owned(), *range));
    for range in stored.into_iter().filter(|range| {
        *range == change.held || (ranges::overlaps(*range, change.held) && !followed(range))
    }) {
        let resumed = match Consumer::resumed(&group, range) {
            Err(error) if local(&error) => {
                tracing::warn!(%dataset, %error, "stored range progress unreadable; refusing this change");
                return Ok(Vec::new());
            }
            resumed => resumed?,
        };
        for consumer in resumed {
            // The held range's own progress counts when no consumer knows better, as it would after a restart (#219). What
            // an earlier attempt left on parts never does.
            let trusted = range == change.held && !consumers.contains_key(&consumer.scope());
            consumer.retire(&mut batch);
            for &kept in &change.kept {
                if trusted {
                    consumer.carry(&mut batch, kept);
                } else {
                    consumer.mark(&mut batch, kept);
                }
            }
        }
    }
    for scope in &scopes {
        let consumer = &consumers[scope];
        consumer.retire(&mut batch);
        for &kept in &change.kept {
            consumer.carry(&mut batch, kept);
        }
    }
    if let Err(error) = engine.write(batch) {
        // The batch may have committed, so these cursors may now describe deleted data.
        for scope in &scopes {
            consumers.get_mut(scope).unwrap().distrust();
        }
        return Err(storage(error));
    }
    for &(start, end) in &change.dropped {
        // ponytail: compacts inline on the session task; move it to a blocking task if it stalls deliveries.
        if let Err(error) = engine.compact(&l2_span(start, end)) {
            tracing::warn!(%error, "compacting a dropped range failed; its space is reclaimed by later compaction");
        }
    }
    pushed.groups.remove(&(dataset.to_owned(), change.held));
    pushed.retired.insert((dataset.to_owned(), change.held));
    for scope in &scopes {
        consumers.remove(scope);
    }
    changed(progress, changes, |state| {
        for scope in &scopes {
            state.scopes.remove(scope);
            // Ranges only split, so a dropped scope never comes back under its old range (#66 / B-61).
            state.rebuilt.remove(scope);
        }
    });
    let mut requests = vec![pb::relay_request::Kind::Unfollow(pb::Unfollow {
        dataset: dataset.to_owned(),
        namespace: String::new(),
        span: span(Some(change.held)),
    })];
    for &kept in &change.kept {
        // A stored range can surround a part already followed.
        if pushed.groups.contains_key(&(dataset.to_owned(), kept)) {
            continue;
        }
        // Every namespace marked above, also those of a held range that was unreadable and so had no consumers (#219).
        // Read before the group exists: if this fails, the next pushed set still adds the part and asks where it resumes.
        let mut resumed = Consumer::resumed(&group, kept)?;
        // A namespace without a mark may need a recovery too, in an engine that was emptied (#227).
        let held: BTreeSet<Scope> = resumed.iter().map(Consumer::scope).collect();
        resumed.extend(Consumer::missing(dataset, kept, engine, |scope| {
            held.contains(scope)
        })?);
        pushed
            .groups
            .insert((dataset.to_owned(), kept), engine.clone());
        let mut from_namespaces = BTreeMap::new();
        for consumer in resumed {
            if consumer.resume() != 1 {
                from_namespaces.insert(
                    consumer.target.selection.namespace.clone(),
                    consumer.resume(),
                );
            }
            let scope = consumer.scope();
            changed(progress, changes, |state| {
                state.scopes.insert(
                    scope.clone(),
                    (consumer.applied, None, consumer.validated()),
                );
            });
            consumers.insert(scope, consumer);
        }
        requests.push(pb::relay_request::Kind::Follow(pb::Follow {
            dataset: dataset.to_owned(),
            namespace: String::new(),
            from: 0,
            span: span(Some(kept)),
            from_namespaces,
            ..Default::default()
        }));
    }
    Ok(requests)
}
