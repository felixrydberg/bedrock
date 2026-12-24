use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use tokio::time::Instant;

use tonic::Status;

use super::consumer::Consumer;
use super::{Scope, local};
use crate::replication::pb;
use crate::storage::{WriteBatch, l2_span};

pub(super) enum Action {
    Delivery(pb::Delivery),
    Range(pb::ReplayRange),
    Bootstrap(pb::Bootstrap),
    Error(pb::RelayError),
}

#[derive(Default)]
pub(super) struct Effect {
    pub(super) acknowledge: bool,
    pub(super) refollow: bool,
    pub(super) head: Option<u64>,
    pub(super) error: Option<Status>,
}

/// The longest wait between two recovery requests for a scope.
pub(super) const RETRY: Duration = Duration::from_secs(10);

/// 1, 2, 4, 8, then [`RETRY`] seconds, less up to half as seeded jitter so failed scopes do not return together.
// madsim's `rand` re-exports the real crate in normal builds, seeded in simulation.
#[allow(clippy::disallowed_methods)]
fn delay(attempts: u32) -> Duration {
    let full = Duration::from_secs(1 << attempts.min(4)).min(RETRY);
    let half = full.as_millis() as u64 / 2;
    full - Duration::from_millis(madsim::rand::random::<u64>() % half)
}

#[derive(Default)]
pub(super) struct Retry {
    attempts: u32,
    /// When to ask again; `None` while a request is out.
    at: Option<Instant>,
}

#[derive(Default)]
pub(super) struct Intake {
    pub(super) failed: BTreeSet<Scope>,
    /// Kept until the scope validates, so that the delay keeps growing over failed requests.
    pub(super) retries: BTreeMap<Scope, Retry>,
}

impl Intake {
    /// Drops the failures and retries of scopes a revoke or split removed while they were pending.
    pub(super) fn forget(&mut self, consumers: &BTreeMap<Scope, Consumer>) {
        self.failed.retain(|scope| consumers.contains_key(scope));
        self.retries
            .retain(|scope, _| consumers.contains_key(scope));
    }

    /// When [`due`](Self::due) next has something to look at.
    pub(super) fn next_retry(&self) -> Option<Instant> {
        self.retries.values().filter_map(|retry| retry.at).min()
    }

    /// Takes the retries to send by `now`. A quarantined engine refuses every install until its rebuild starts, and
    /// starting it requests again, so those wait: each request would hold one of the relay's few recovery slots for
    /// nothing, starving other recoveries, including this node's rebuild of another dataset. Once a quarantine is narrowed
    /// to some ranges (#103 / B-62), only the scopes overlapping them wait, which a read at the range's first key tells.
    pub(super) fn due(
        &mut self,
        consumers: &BTreeMap<Scope, Consumer>,
        now: Instant,
    ) -> Vec<Scope> {
        let mut due = Vec::new();
        for (scope, retry) in &mut self.retries {
            if retry.at.is_none_or(|at| at > now) {
                continue;
            }
            let target = &consumers[scope].target;
            if target.engine.health().is_ok()
                && target.span.is_none_or(|(start, end)| {
                    target.engine.get(&l2_span(start, end).start).is_ok()
                })
            {
                retry.at = None;
                due.push(scope.clone());
            } else {
                retry.at = Some(now + RETRY);
            }
        }
        due
    }

    pub(super) fn fail(&mut self, scope: &Scope, consumer: &mut Consumer, error: Status) -> Effect {
        consumer.distrust();
        let mut batch = WriteBatch::default();
        batch.set_revision(&consumer.pending_confirmation, 1);
        // A failed engine may reject this marker too; the in-process gate still isolates that scope.
        let _ = consumer.target.engine.write(batch);
        self.failed.insert(scope.clone());
        let retry = self.retries.entry(scope.clone()).or_default();
        if retry.at.is_none() {
            retry.at = Some(crate::monotonic_now() + delay(retry.attempts));
            retry.attempts += 1;
        }
        assert!(!consumer.validated(), "a failed scope still counts");
        Effect {
            error: Some(error),
            ..Effect::default()
        }
    }

    pub(super) fn apply(
        &mut self,
        scope: &Scope,
        consumer: &mut Consumer,
        action: Action,
    ) -> Result<Effect, Status> {
        let action = match action {
            Action::Error(error) => {
                return Ok(self.fail(
                    scope,
                    consumer,
                    Status::new(tonic::Code::from_i32(error.code as i32), error.detail),
                ));
            }
            other => other,
        };
        // Drain the previous subscription until a fresh baseline installs, also that of a range revoked and assigned again.
        // Coverage stays validated.
        if consumer.recover {
            match &action {
                Action::Delivery(delivery) => {
                    consumer.delivery_events(delivery)?;
                    return Ok(Effect::default());
                }
                Action::Bootstrap(chunk) if !chunk.begin && consumer.bootstrap.is_none() => {
                    return Ok(Effect::default());
                }
                _ => {}
            }
        }
        let result = match action {
            Action::Delivery(delivery) => consumer.delivery(delivery).map(|applied| Effect {
                acknowledge: applied,
                refollow: !applied,
                ..Effect::default()
            }),
            Action::Range(range) => consumer.range(&range).map(|()| Effect {
                head: Some(range.head),
                ..Effect::default()
            }),
            Action::Bootstrap(chunk) => consumer.bootstrap(chunk).map(|acknowledge| Effect {
                acknowledge,
                ..Effect::default()
            }),
            Action::Error(_) => unreachable!(),
        };
        match result {
            Err(error) if local(&error) => Ok(self.fail(scope, consumer, error)),
            Err(error) => Err(error),
            Ok(effect) => {
                if consumer.validated() {
                    self.failed.remove(scope);
                    self.retries.remove(scope);
                }
                Ok(effect)
            }
        }
    }
}
