//! The freshness request of §4 decision 15 (#140 / B-57b, `docs/spec/freshness.tla`). A process proves its copy of a
//! namespace current by asking its relay for the writer's head. A relay never answers from its own head, which cannot
//! reveal a stopped parent: it asks upward, merges the asks that wait on it and reuses an answer for [`REUSE`]. Every
//! answer carries its age, and each tier adds the time it held the answer plus its round trip, measured from when it
//! sent the ask the answer names. No clocks are compared, so a relay cut off from its parent can only let proofs age.
//! Asks and answers never touch applied state.
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use tokio::time::Instant;

use crate::replication::pb;

/// How often a prover asks.
pub const POLL: Duration = Duration::from_secs(5);
/// How long a relay reuses an answer.
pub const REUSE: Duration = Duration::from_secs(5);
/// How old a proof may be and still count.
pub const BOUND: Duration = Duration::from_secs(30);

/// `(dataset, namespace)`.
pub type Key = (String, String);

/// Only the fixed namespaces of a pushed dataset can be asked about, which bounds what relays keep.
pub fn askable(dataset: &str, namespace: &str) -> bool {
    super::pushed(dataset)
        && crate::datasets::capabilities::namespaces(dataset).contains(&namespace)
}

fn ask(key: &Key, id: u64) -> pb::Fresh {
    pb::Fresh {
        dataset: key.0.clone(),
        namespace: key.1.clone(),
        id,
        ..Default::default()
    }
}

fn millis(age: Duration) -> u64 {
    u64::try_from(age.as_millis()).unwrap_or(u64::MAX)
}

/// Asks this process sent upward, by id, with when each left. Asks older than [`BOUND`] are forgotten: an answer to
/// one could never count.
#[derive(Default)]
struct Sent {
    asked: BTreeMap<u64, (Key, Instant)>,
    next: u64,
}

impl Sent {
    fn send(&mut self, key: &Key, now: Instant) -> pb::Fresh {
        self.asked
            .retain(|_, (_, sent)| now.saturating_duration_since(*sent) < BOUND);
        self.next += 1;
        self.asked.insert(self.next, (key.clone(), now));
        ask(key, self.next)
    }
    /// The answer's age on arrival, from when its ask left; `None` for an answer to no ask of this session.
    fn arrived(&mut self, answer: &pb::Fresh, now: Instant) -> Option<(Key, Duration)> {
        let (key, sent) = self.asked.remove(&answer.id)?;
        (key.0 == answer.dataset && key.1 == answer.namespace).then(|| {
            let age = Duration::from_millis(answer.age_ms) + now.saturating_duration_since(sent);
            (key, age)
        })
    }
}

/// A leaf session's proofs: what it proves, and each namespace's answers younger than [`BOUND`].
#[derive(Default)]
pub struct Proofs {
    proving: BTreeSet<Key>,
    sent: Sent,
    /// The writer's head, and the earliest time it can have been read.
    proofs: BTreeMap<Key, Vec<(u64, Instant)>>,
}

impl Proofs {
    pub fn prove(&mut self, key: Key) {
        self.proving.insert(key);
    }
    pub fn proving(&self) -> bool {
        !self.proving.is_empty()
    }
    /// One ask per proven namespace, to send now.
    pub fn asks(&mut self, now: Instant) -> Vec<pb::Fresh> {
        let proving: Vec<Key> = self.proving.iter().cloned().collect();
        proving.iter().map(|key| self.sent.send(key, now)).collect()
    }
    /// A new session: answers to asks of the old one never arrive. Proofs stay true.
    pub fn reconnect(&mut self) {
        self.sent.asked.clear();
    }
    pub fn answer(&mut self, answer: &pb::Fresh, now: Instant) {
        let Some((key, age)) = self.sent.arrived(answer, now) else {
            return;
        };
        let Some(at) = now.checked_sub(age) else {
            return;
        };
        let proofs = self.proofs.entry(key).or_default();
        proofs.retain(|(_, at)| now.saturating_duration_since(*at) < BOUND);
        proofs.push((answer.head, at));
    }
    /// Whether some proof younger than [`BOUND`] has a head at or below `applied`.
    pub fn fresh(&self, key: &Key, applied: Option<u64>, now: Instant) -> bool {
        let Some(applied) = applied else {
            return false;
        };
        self.proofs.get(key).is_some_and(|proofs| {
            proofs
                .iter()
                .any(|(head, at)| *head <= applied && now.saturating_duration_since(*at) < BOUND)
        })
    }
}

/// A relay's side: asks from its subscribers, its own asks upward and the answers it may reuse.
#[derive(Default)]
pub struct Asks {
    /// Per namespace: the latest answer's head, its age on arrival and when it arrived.
    answers: BTreeMap<Key, (u64, Duration, Instant)>,
    /// Per namespace: the newest ask of each waiting subscriber.
    waiting: BTreeMap<Key, BTreeMap<u64, u64>>,
    sent: Sent,
    /// Namespaces that need an ask sent upward.
    wanted: BTreeSet<Key>,
}

impl Asks {
    /// An ask from `subscriber`: an answer when one younger than [`REUSE`] is held, with the time it was held added.
    /// Otherwise the ask waits, and an ask goes upward unless one went within [`REUSE`].
    pub fn ask(&mut self, subscriber: u64, ask: &pb::Fresh, now: Instant) -> Option<pb::Fresh> {
        let key = (ask.dataset.clone(), ask.namespace.clone());
        if let Some((head, age, at)) = self.answers.get(&key) {
            let held = now.saturating_duration_since(*at);
            if held < REUSE {
                return Some(pb::Fresh {
                    head: *head,
                    age_ms: millis(*age + held),
                    ..ask.clone()
                });
            }
        }
        self.waiting
            .entry(key.clone())
            .or_default()
            .insert(subscriber, ask.id);
        let pending = self
            .sent
            .asked
            .values()
            .any(|(k, sent)| *k == key && now.saturating_duration_since(*sent) < REUSE);
        if !pending {
            self.wanted.insert(key);
        }
        None
    }
    pub fn wanted(&self) -> bool {
        !self.wanted.is_empty()
    }
    /// The asks to send upward now.
    pub fn send(&mut self, now: Instant) -> Vec<pb::Fresh> {
        let wanted = std::mem::take(&mut self.wanted);
        wanted.iter().map(|key| self.sent.send(key, now)).collect()
    }
    /// A new upstream session: answers to the old one's asks never arrive, so every waiting namespace asks again.
    pub fn reconnect(&mut self) {
        self.sent.asked.clear();
        self.wanted = self.waiting.keys().cloned().collect();
    }
    /// An answer from upstream: kept for reuse and sent to every subscriber waiting on its namespace.
    pub fn answered(&mut self, answer: &pb::Fresh, now: Instant) -> Vec<(u64, pb::Fresh)> {
        let Some((key, age)) = self.sent.arrived(answer, now) else {
            return Vec::new();
        };
        self.answers
            .retain(|_, (_, _, at)| now.saturating_duration_since(*at) < REUSE);
        self.answers.insert(key.clone(), (answer.head, age, now));
        self.waiting
            .remove(&key)
            .unwrap_or_default()
            .into_iter()
            .map(|(subscriber, id)| {
                (
                    subscriber,
                    pb::Fresh {
                        dataset: key.0.clone(),
                        namespace: key.1.clone(),
                        id,
                        head: answer.head,
                        age_ms: millis(age),
                    },
                )
            })
            .collect()
    }
    /// A closed subscriber session.
    pub fn remove(&mut self, subscriber: u64) {
        self.waiting.retain(|_, waiting| {
            waiting.remove(&subscriber);
            !waiting.is_empty()
        });
    }
}

#[cfg(test)]
#[path = "../../tests/unit/relays/fresh.rs"]
mod tests;
