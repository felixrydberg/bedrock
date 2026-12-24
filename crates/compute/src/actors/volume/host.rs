use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bedrock_lib::actors::{Kind, SLOTS};
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use tokio::time::{Instant, sleep};

use super::slot::{ENDED_PER_BEAT, FENCE, HEARTBEAT, Slot, call, gather};

/// Longer than Volume's 5 s `LEASE`: after this much silence with no active users, stop polling the dead node,
/// stashing any unacknowledged `ended` records to send on the first heartbeat if this host ever uses that node again.
const DEAD_NODE: Duration = Duration::from_secs(6);

/// A Compute host's heartbeats: one per [`HEARTBEAT`] to every volume node holding a slot of an actor it holds.
pub struct Host {
    pub(super) peers: Arc<Peers>,
    pub(super) holder: pb::Holder,
    nodes: Mutex<BTreeMap<String, Node>>,
    /// Unacknowledged lease endings for nodes that stopped answering past [`DEAD_NODE`]. Kept off the 1 s heartbeat
    /// loop until this host joins another actor on that node, preventing a later host heartbeat from resurrecting
    /// an abandoned claim's lease.
    dormant_ended: Mutex<BTreeMap<String, Vec<pb::Ended>>>,
    /// Durable Object namespaces a volume node said it closed (#245). Their IDs are never used again.
    // ponytail: kept until the process ends, one short string per namespace deleted meanwhile.
    pub(super) closed: Mutex<BTreeSet<String>>,
}

pub(super) struct Node {
    slot: Slot,
    pub(super) users: usize,
    /// The runs of heartbeats, newest last: when each started, and when its newest acknowledged heartbeat was sent. No
    /// lease of this host's can have ended on the node during a run: each acknowledgement arrived within [`FENCE`] of when
    /// the one before it was sent, and a slot's lease lasts longer than that. After a longer gap the node may have promised
    /// an actor to another host. A run also ends when the node seals a range ([`Self::seals`]); its last heartbeat still
    /// holds the leases proven in it for [`FENCE`], so writers have time to prove them again.
    pub(super) runs: Vec<(Instant, Instant)>,
    /// How many ranges the node had sealed as of its last answer. It answers for a sealed range's actors no more, and the
    /// range's new owner may promise them to another host (#259).
    pub(super) seals: u64,
    /// When this node entry was added, used to bound eviction when it has never answered a heartbeat.
    since: Instant,
    /// Claims this host stopped running during the current active period, sent with each heartbeat until acknowledged.
    pub(super) ended: Vec<pb::Ended>,
    /// Unacknowledged endings restored from [`Host::dormant_ended`] when this node was rejoined; shared fairly with
    /// [`Self::ended`] in each heartbeat so a restored backlog cannot starve freshly abandoned claims.
    pub(super) restored_ended: Vec<pb::Ended>,
}

impl Node {
    /// Records the answer to a heartbeat sent at `sent`, which arrived at `now` and counted `seals`.
    pub(super) fn answered(&mut self, sent: Instant, now: Instant, seals: u64) {
        match self.runs.last_mut() {
            // An answer that a later heartbeat's overtook says nothing new.
            Some((_, acked)) if sent <= *acked => {}
            Some((_, acked)) if now.duration_since(*acked) < FENCE && seals == self.seals => {
                *acked = sent;
            }
            _ => {
                self.runs
                    .retain(|(_, acked)| now.duration_since(*acked) < FENCE);
                self.runs.push((now, sent));
                self.seals = seals;
            }
        }
    }

    /// When the newest heartbeat was sent that holds a lease proven at `proof`: the newest of the run it was proven in.
    fn held(&self, proof: Instant) -> Option<Instant> {
        let run = self.runs.iter().rev().find(|(run, _)| proof >= *run);
        run.map(|(_, acked)| *acked)
    }
}

/// Picks up to `limit` endings for one heartbeat, guaranteeing freshly abandoned claims up to half
/// the batch so a restored backlog from a rejoined peer cannot starve them while still draining
/// both queues at full capacity.
pub(super) fn select_ended(
    fresh: &[pb::Ended],
    restored: &[pb::Ended],
    limit: usize,
) -> Vec<pb::Ended> {
    let fresh_take = fresh.len().min((limit / 2).max(1).min(limit));
    let restored_take = restored.len().min(limit - fresh_take);
    let extra_fresh = (fresh.len() - fresh_take).min(limit - fresh_take - restored_take);
    fresh[..fresh_take + extra_fresh]
        .iter()
        .chain(&restored[..restored_take])
        .cloned()
        .collect()
}

/// Drops the endings a slot `recorded`. The others it was `sent` go to the back, so endings the slot keeps refusing
/// do not hold the front of every heartbeat; they are resent after the rest.
pub(super) fn requeue(queue: &mut Vec<pb::Ended>, sent: &[pb::Ended], recorded: &[pb::Ended]) {
    let (refused, rest): (Vec<_>, Vec<_>) = std::mem::take(queue)
        .into_iter()
        .filter(|e| !recorded.contains(e))
        .partition(|e| sent.contains(e));
    *queue = rest;
    queue.extend(refused);
}

impl Host {
    /// Starts heartbeating as `holder` (this host's cell and node ID); stops once the host is dropped.
    pub fn start(peers: Arc<Peers>, holder: pb::Holder) -> Arc<Self> {
        let host = Arc::new(Host {
            peers,
            holder,
            nodes: Mutex::default(),
            dormant_ended: Mutex::default(),
            closed: Mutex::default(),
        });
        let weak = Arc::downgrade(&host);
        tokio::spawn(async move {
            loop {
                sleep(HEARTBEAT).await;
                let Some(host) = weak.upgrade() else { break };
                let slots = host.active_slots(bedrock_lib::monotonic_now());
                for slot in slots {
                    let host = host.clone();
                    tokio::spawn(async move { host.beat(slot).await });
                }
            }
        });
        host
    }

    pub(super) fn active_slots(&self, now: Instant) -> Vec<Slot> {
        let mut nodes = self.lock();
        let mut retired = Vec::new();
        nodes.retain(|addr, n| {
            let keep = n.users > 0
                || now.duration_since(n.runs.last().map_or(n.since, |r| r.1)) < DEAD_NODE;
            if !keep && (!n.ended.is_empty() || !n.restored_ended.is_empty()) {
                let mut stashed = std::mem::take(&mut n.restored_ended);
                stashed.extend(std::mem::take(&mut n.ended));
                retired.push((addr.clone(), stashed));
            }
            keep
        });
        if !retired.is_empty() {
            let mut dormant = self
                .dormant_ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for (addr, ended) in retired {
                dormant.entry(addr).or_default().extend(ended);
            }
        }
        nodes.values().map(|n| n.slot.clone()).collect()
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, BTreeMap<String, Node>> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn beat(&self, slot: Slot) {
        let sent = bedrock_lib::monotonic_now();
        let ended: Vec<pb::Ended> = self
            .lock()
            .get(&slot.address)
            .map(|n| select_ended(&n.ended, &n.restored_ended, ENDED_PER_BEAT))
            .unwrap_or_default();
        let request = pb::HeartbeatRequest {
            holder: Some(self.holder.clone()),
            ended: ended.clone(),
        };
        let beat = call(&self.peers, &slot, |mut c| async move {
            c.heartbeat(request).await
        });
        if let Ok(reply) = beat.await {
            (self.closed.lock())
                .unwrap_or_else(PoisonError::into_inner)
                .extend(reply.closed);
            let mut nodes = self.lock();
            if let Some(node) = nodes.get_mut(&slot.address) {
                node.answered(sent, bedrock_lib::monotonic_now(), reply.seals);
                requeue(&mut node.ended, &ended, &reply.ended);
                requeue(&mut node.restored_ended, &ended, &reply.ended);
                if node.users == 0 && node.ended.is_empty() && node.restored_ended.is_empty() {
                    nodes.remove(&slot.address);
                }
            }
        }
    }

    /// Whether a volume node said that `actor`'s namespace is deleted.
    pub(super) fn closed(&self, actor: &pb::Actor) -> bool {
        let closed = self.closed.lock().unwrap_or_else(PoisonError::into_inner);
        actor.kind == Kind::Do as i32 && closed.contains(&actor.namespace)
    }

    /// Adds `slots` to the heartbeat set. The guard leaves it on drop, also when the caller is cancelled.
    pub(super) fn join(self: &Arc<Self>, slots: &[Slot; SLOTS], actor: &pb::Actor) -> Joined {
        let mut nodes = self.lock();
        for slot in slots {
            self.node(&mut nodes, slot).users += 1;
        }
        Joined {
            host: self.clone(),
            slots: slots.clone(),
            actor: actor.clone(),
            claimed: Vec::new(),
        }
    }

    fn node<'a>(&self, nodes: &'a mut BTreeMap<String, Node>, slot: &Slot) -> &'a mut Node {
        nodes.entry(slot.address.clone()).or_insert_with(|| {
            let restored_ended = self
                .dormant_ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&slot.address)
                .unwrap_or_default();
            Node {
                slot: slot.clone(),
                users: 0,
                runs: Vec::new(),
                seals: 0,
                since: bedrock_lib::monotonic_now(),
                ended: Vec::new(),
                restored_ended,
            }
        })
    }

    /// Heartbeats `slots` once now.
    pub(super) async fn beat_all(self: &Arc<Self>, slots: &[Slot]) {
        let beats = slots.iter().map(|slot| {
            let (host, slot) = (self.clone(), slot.clone());
            async move { host.beat(slot).await }
        });
        gather(beats, |_| false).await;
    }

    fn leave(&self, slots: &[Slot]) {
        let mut nodes = self.lock();
        for slot in slots {
            if let Some(node) = nodes.get_mut(&slot.address) {
                node.users -= 1;
                if node.users == 0 && node.ended.is_empty() && node.restored_ended.is_empty() {
                    nodes.remove(&slot.address);
                }
            }
        }
    }

    /// When fewer than two of `slots` will have acknowledged a heartbeat sent within [`FENCE`], unless another is
    /// acknowledged first; `None` when fewer than two ever have.
    pub(super) fn deadline(&self, slots: &[(Slot, Instant)]) -> Option<Instant> {
        let mut acked = self.held(slots);
        acked.sort_unstable_by(|a, b| b.cmp(a));
        acked.get(1).map(|sent| *sent + FENCE)
    }

    /// How many of `slots` acknowledged a heartbeat sent within [`FENCE`].
    pub(super) fn live(&self, slots: &[(Slot, Instant)]) -> usize {
        let now = bedrock_lib::monotonic_now();
        self.held(slots)
            .into_iter()
            .filter(|sent| now.duration_since(*sent) < FENCE)
            .count()
    }

    /// When the newest heartbeat was sent that holds the lease at each of `slots` ([`Node::held`]).
    fn held(&self, slots: &[(Slot, Instant)]) -> Vec<Instant> {
        let nodes = self.lock();
        slots
            .iter()
            .filter_map(|(slot, proof)| nodes.get(&slot.address)?.held(*proof))
            .collect()
    }

    /// Whether `slot` has given no `proof` of its promise yet, or a run of heartbeats started since.
    pub(super) fn unproven(&self, slot: &Slot, proof: Option<Instant>) -> bool {
        let nodes = self.lock();
        let run = nodes.get(&slot.address).and_then(|n| n.runs.last());
        proof.is_none_or(|proof| run.is_some_and(|(run, _)| proof < *run))
    }
}

/// A writer's place in its host's heartbeat set, left on drop. Dropped, it also ends the lease of every claim it sent:
/// whether the claim failed or its writer stopped, this host no longer runs the actor at it (`Live` in `volume.tla`).
/// Only epochs this writer claimed are named, so a later claim of the same host keeps its lease.
pub(super) struct Joined {
    pub(super) host: Arc<Host>,
    pub(super) slots: [Slot; SLOTS],
    actor: pb::Actor,
    pub(super) claimed: Vec<u64>,
}

impl Drop for Joined {
    fn drop(&mut self) {
        let mut nodes = self.host.lock();
        // An unreachable slot's placeholder (no address) can never record an ending; queued, it would never leave.
        for slot in self.slots.iter().filter(|s| !s.address.is_empty()) {
            let node = self.host.node(&mut nodes, slot);
            for &epoch in &self.claimed {
                node.ended.push(pb::Ended {
                    actor: Some(self.actor.clone()),
                    epoch,
                });
            }
        }
        drop(nodes);
        self.host.leave(&self.slots);
    }
}
