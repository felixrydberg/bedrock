//! Cron Triggers (S-13, #121, `statefull/v2.md` §8): one actor of kind `cron` per Worker holds its schedules, with its
//! alarm (S-09) at the earliest next fire time.
//!
//! - **Updates** are [`cron::Request`]s from the deploy control plane, ignored unless newer than the stored revision. A
//!   schedule that stays keeps its last run, so a due time it has not run yet is not lost.
//! - **Runs.** An alarm runs `scheduled()` of the Worker's active deployment for every due schedule at once, then
//!   records the runs and moves the alarm in one entry: a holder that dies before that commit runs them again, and
//!   after it does not. Times missed while no holder ran are one run, not one each.
//! - **Failures.** A Worker that cannot start is retried with the alarm. Once `scheduled()` ran, failed or over
//!   [`cron::RUN_LIMIT`], the run is recorded and not repeated, as Cloudflare does.
//! - **Deletion** is admitted and done by `actors/serve.rs`, not here.

use std::sync::Arc;

use async_trait::async_trait;
use bedrock_lib::cron;
use bedrock_lib::volume as pb;
use futures_util::future::join_all;
use prost::Message;

use crate::actors::storage::Storage;
use crate::runtime::{self, Error, ExecutionSpec, Executor, Instance};

const STATE: &[u8] = b"s";

/// Built-in handler for `Kind::Cron`, registered on [`runtime::RustExecutor`]. `workers` runs `scheduled()`.
pub fn cron_handler(workers: Arc<dyn Executor>) -> runtime::Handler {
    Arc::new(move |_, storage| {
        Box::new(Cron {
            workers: workers.clone(),
            storage,
        })
    })
}

struct Cron {
    workers: Arc<dyn Executor>,
    storage: Storage,
}

#[derive(Clone, PartialEq, Message)]
struct State {
    #[prost(string, tag = "1")]
    worker: String,
    #[prost(uint64, tag = "2")]
    revision: u64,
    #[prost(message, repeated, tag = "3")]
    schedules: Vec<Schedule>,
}

#[derive(Clone, PartialEq, Message)]
struct Schedule {
    #[prost(string, tag = "1")]
    cron: String,
    /// When it last ran, or when it was added: it is next due at the first fire time after this.
    #[prost(uint64, tag = "2")]
    last_ms: u64,
}

impl Schedule {
    fn due(&self) -> Result<u64, Error> {
        cron::next_after(&self.cron, self.last_ms).map_err(Error::Handler)
    }
}

impl State {
    /// The index and due time of the schedule due first.
    fn next(&self) -> Result<Option<(usize, u64)>, Error> {
        let mut next: Option<(usize, u64)> = None;
        for (i, schedule) in self.schedules.iter().enumerate() {
            let due = schedule.due()?;
            if next.is_none_or(|(_, at)| due < at) {
                next = Some((i, due));
            }
        }
        Ok(next)
    }

    /// Replaces the schedules with `crons`, added ones last run at `now_ms`.
    fn set(&mut self, crons: Vec<String>, now_ms: u64) {
        let mut schedules: Vec<Schedule> = Vec::with_capacity(crons.len());
        for cron in crons {
            if schedules.iter().any(|s| s.cron == cron) {
                continue;
            }
            let last_ms = self
                .schedules
                .iter()
                .find(|s| s.cron == cron)
                .map_or(now_ms, |s| s.last_ms);
            schedules.push(Schedule { cron, last_ms });
        }
        self.schedules = schedules;
    }
}

impl Cron {
    async fn state(&self) -> Result<State, Error> {
        let value = self.storage.get(vec![STATE.to_vec()]).await?.pop();
        match value.and_then(|v| v.value) {
            Some(bytes) => {
                State::decode(bytes.as_slice()).map_err(|e| Error::Handler(e.to_string()))
            }
            None => Ok(State::default()),
        }
    }

    /// Commits `state` and the alarm at its next due time as one entry.
    async fn save(&self, state: &State) -> Result<(), Error> {
        let at = state.next()?.map(|(_, at)| at);
        let change = pb::Change {
            key: STATE.to_vec(),
            value: Some(state.encode_to_vec()),
        };
        self.storage.commit_with_alarm(vec![change], at).await?;
        Ok(())
    }
}

#[async_trait]
impl Instance for Cron {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        let request = cron::Request::decode(request.as_slice())
            .map_err(|e| Error::Handler(format!("not a cron request: {e}")))?;
        if request.delete {
            return Err(Error::Unsupported(
                "deletion is handled by Compute admission".into(),
            ));
        }
        let mut state = self.state().await?;
        if request.revision > state.revision {
            state.worker = request.worker;
            state.revision = request.revision;
            state.set(request.crons, bedrock_lib::wall_ms());
            self.save(&state).await?;
        }
        Ok(Vec::new())
    }

    async fn alarm(&mut self, _at_ms: u64) -> Result<(), Error> {
        let now = bedrock_lib::wall_ms();
        let mut state = self.state().await?;
        let mut runs = Vec::new();
        for (i, schedule) in state.schedules.iter().enumerate() {
            let due = schedule.due()?;
            if due > now {
                continue;
            }
            let worker = self
                .workers
                .start(ExecutionSpec::Worker {
                    worker: state.worker.clone(),
                    deployment: String::new(),
                    min_revision: state.revision,
                })
                .await?;
            runs.push((i, schedule.cron.clone(), due, worker));
        }
        // Together, so one alarm event takes at most one run's limit however many are due.
        let runs = runs
            .into_iter()
            .map(|(i, cron, due, mut worker)| async move {
                let run = tokio::time::timeout(cron::RUN_LIMIT, worker.scheduled(&cron, due));
                (i, run.await)
            });
        let mut died = None;
        for (i, outcome) in join_all(runs).await {
            let (worker, cron) = (&state.worker, &state.schedules[i].cron);
            match outcome {
                Ok(Ok(())) => {}
                // The sandbox died under the run, which says nothing about the code: run it again.
                Ok(Err(Error::Volume(error))) => {
                    died = Some(error);
                    continue;
                }
                Ok(Err(error)) => {
                    tracing::warn!(%worker, %cron, %error, "scheduled() failed")
                }
                Err(_) => tracing::warn!(%worker, %cron, "scheduled() passed its time limit"),
            }
            state.schedules[i].last_ms = now;
        }
        // Also when nothing was due, as after a clock step back: it moves the alarm.
        self.save(&state).await?;
        match died {
            Some(error) => Err(Error::Handler(format!("scheduled(): {error}"))),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/cron.rs"]
mod tests;
