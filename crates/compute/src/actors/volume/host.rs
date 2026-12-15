use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bedrock_lib::actors::SLOTS;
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
}

pub(super) struct Node {
    slot: Slot,
    pub(super) users: usize,
    /// When the newest acknowledged heartbeat was sent.
    pub(super) acked: Option<Instant>,
    /// When this node entry was added or last had a claim ending queued, giving at least [`DEAD_NODE`] of retries
    /// before retiring to `dormant_ended`.
    since: Instant,
    /// Claims this host stopped running, sent with each heartbeat until one is acknowledged.
    pub(super) ended: Vec<pb::Ended>,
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
            let last = n.acked.map_or(n.since, |acked| acked.max(n.since));
            let keep = n.users > 0 || now.duration_since(last) < DEAD_NODE;
            if !keep && !n.ended.is_empty() {
                retired.push((addr.clone(), std::mem::take(&mut n.ended)));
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
            .map(|n| n.ended.iter().take(ENDED_PER_BEAT).cloned().collect())
            .unwrap_or_default();
        let request = pb::HeartbeatRequest {
            holder: Some(self.holder.clone()),
            ended: ended.clone(),
        };
        let beat = call(&self.peers, &slot, |mut c| async move {
            c.heartbeat(request).await
        });
        if let Ok(reply) = beat.await {
            let mut nodes = self.lock();
            if let Some(node) = nodes.get_mut(&slot.address) {
                node.acked = node.acked.max(Some(sent));
                requeue(&mut node.ended, &ended, &reply.ended);
                if node.users == 0 && node.ended.is_empty() {
                    nodes.remove(&slot.address);
                }
            }
        }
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
            let ended = self
                .dormant_ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&slot.address)
                .unwrap_or_default();
            Node {
                slot: slot.clone(),
                users: 0,
                acked: None,
                since: bedrock_lib::monotonic_now(),
                ended,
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
                if node.users == 0 && node.ended.is_empty() {
                    nodes.remove(&slot.address);
                }
            }
        }
    }

    /// When fewer than two of `slots` will have acknowledged a heartbeat sent within [`FENCE`], unless another is
    /// acknowledged first; `None` when fewer than two ever have.
    pub(super) fn deadline(&self, slots: &[Slot]) -> Option<Instant> {
        let nodes = self.lock();
        let mut acked: Vec<Instant> = slots
            .iter()
            .filter_map(|s| nodes.get(&s.address).and_then(|n| n.acked))
            .collect();
        acked.sort_unstable_by(|a, b| b.cmp(a));
        acked.get(1).map(|sent| *sent + FENCE)
    }

    /// How many of `slots` acknowledged a heartbeat sent within [`FENCE`].
    pub(super) fn live(&self, slots: &[Slot]) -> usize {
        let now = bedrock_lib::monotonic_now();
        let nodes = self.lock();
        slots
            .iter()
            .filter(|s| {
                nodes
                    .get(&s.address)
                    .and_then(|n| n.acked)
                    .is_some_and(|sent| now.duration_since(sent) < FENCE)
            })
            .count()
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
        let now = bedrock_lib::monotonic_now();
        let mut nodes = self.host.lock();
        // An unreachable slot's placeholder (no address) can never record an ending; queued, it would never leave.
        for slot in self.slots.iter().filter(|s| !s.address.is_empty()) {
            let node = self.host.node(&mut nodes, slot);
            if !self.claimed.is_empty() {
                node.since = now;
            }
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
