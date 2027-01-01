//! Cron Triggers (S-13, #121, `statefull/v2.md` §8): one actor of kind `cron` per Worker holds its schedules, with its
//! alarm (S-09) at the earliest next fire time.
//!
//! - **Schedules** are read from the Worker's active deployment, on a [`cron::Request`] and on every alarm, which is set
//!   at most [`cron::RECHECK`] away: they follow every activation, also one whose request never arrived. A read is
//!   ignored unless newer than the stored revision. A schedule that stays keeps its last run, so a due time it has not
//!   run yet is not lost. An added one counts from the read that first saw it: due times between its activation and
//!   that read never run.
//! - **Runs.** An alarm runs `scheduled()` for every due schedule at once, of the deployment it read them from, also when
//!   another was activated since. Then it records the runs and moves the alarm in one entry: a holder that dies before
//!   that commit runs them again, and after it does not. A schedule's times missed while no holder ran are one run, not
//!   one each.
//! - **Failures.** A Worker that cannot start, or that its sandbox could not be reached to run ([`Error::Refused`]), is
//!   retried with the alarm. Any other run is recorded and not repeated, as Cloudflare does: also when it failed, passed
//!   [`cron::RUN_LIMIT`] or took its sandbox down. The bundle's limits apply too (`sandbox.rs`, limits): a run past its
//!   wall time writes nothing more, and a handler that never yields has its process killed.
//! - **Deletion** is admitted and done by `actors/serve.rs`, not here.

use std::sync::Arc;

use async_trait::async_trait;
use bedrock_lib::client::Client;
use bedrock_lib::volume as pb;
use bedrock_lib::{cron, deploy};
use futures_util::future::join_all;
use prost::Message;
use zeroize::Zeroizing;

use crate::actors::crypto::crypto_error_to_volume;
use crate::actors::storage::Storage;
use crate::runtime::{self, Error, ExecutionSpec, Executor, Instance};

const STATE: &[u8] = b"s";

/// Built-in handler for `Kind::Cron`, registered on [`runtime::RustExecutor`]. `workers` runs `scheduled()`.
pub fn cron_handler(client: Arc<Client>, workers: Arc<dyn Executor>) -> runtime::Handler {
    Arc::new(move |actor, storage| {
        Box::new(Cron {
            client: client.clone(),
            workers: workers.clone(),
            id: actor.id,
            storage,
        })
    })
}

struct Cron {
    client: Arc<Client>,
    workers: Arc<dyn Executor>,
    id: String,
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
                let plain = self
                    .storage
                    .actor_keys()
                    .decrypt_meta(STATE, &bytes)
                    .await
                    .map_err(|err| {
                        if matches!(
                            err,
                            bedrock_lib::crypto::CryptoError::Revoked { .. }
                                | bedrock_lib::crypto::CryptoError::RegionDenied { .. }
                        ) {
                            self.storage.evict_crypto_state();
                        }
                        Error::from(crypto_error_to_volume(err))
                    })?;
                State::decode(plain.as_slice()).map_err(|e| Error::Handler(e.to_string()))
            }
            None => Ok(State::default()),
        }
    }

    /// Takes the active deployment's schedules, read at `revision` or later, unless `state` is as new. Returns that
    /// deployment.
    async fn read(&self, state: &mut State, revision: u64) -> Result<String, Error> {
        let min_revision = revision.max(state.revision);
        let (deployment, crons, revision) =
            deploy::crons(&self.client, &state.worker, min_revision)
                .await
                .map_err(|e| Error::Handler(format!("reading the schedules: {e}")))?;
        if revision > state.revision {
            state.revision = revision;
            state.set(crons, bedrock_lib::wall_ms());
        }
        Ok(deployment)
    }

    /// Commits `state` and the alarm, at its next due time or the next recheck, as one entry.
    async fn save(&self, state: &State) -> Result<(), Error> {
        let recheck = bedrock_lib::wall_ms() + cron::RECHECK.as_millis() as u64;
        let at = state.next()?.map_or(recheck, |(_, due)| due.min(recheck));
        let plain = Zeroizing::new(state.encode_to_vec());
        let encrypted = self
            .storage
            .actor_keys()
            .encrypt_meta(STATE, &plain)
            .await
            .map_err(|err| {
                if matches!(
                    err,
                    bedrock_lib::crypto::CryptoError::Revoked { .. }
                        | bedrock_lib::crypto::CryptoError::RegionDenied { .. }
                ) {
                    self.storage.evict_crypto_state();
                }
                Error::from(crypto_error_to_volume(err))
            })?;
        let change = pb::Change {
            key: STATE.to_vec(),
            value: Some(encrypted.into()),
        };
        self.storage
            .commit_with_alarm(vec![change], Some(at))
            .await?;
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
        if state.worker.is_empty() {
            let named =
                deploy::is_cron_actor(&self.client, &request.worker, &self.id, request.revision)
                    .await
                    .map_err(|e| Error::Handler(format!("reading the Worker's record: {e}")))?;
            if named {
                state.worker = request.worker.clone();
            }
        }
        if state.worker.is_empty() || state.worker != request.worker {
            return Err(Error::Refused(format!(
                "not the cron actor of Worker {}",
                request.worker
            )));
        }
        self.read(&mut state, request.revision).await?;
        self.save(&state).await?;
        Ok(Vec::new())
    }

    async fn alarm(&mut self, _at_ms: u64) -> Result<(), Error> {
        let mut state = self.state().await?;
        let deployment = self.read(&mut state, 0).await?;
        let now = bedrock_lib::wall_ms();
        let mut runs = Vec::new();
        for (i, schedule) in state.schedules.iter().enumerate() {
            let due = schedule.due()?;
            if due > now {
                continue;
            }
            let started = self
                .workers
                .start(ExecutionSpec::Worker {
                    worker: state.worker.clone(),
                    deployment: deployment.clone(),
                    min_revision: state.revision,
                    preview: false,
                    owner: None,
                })
                .await;
            let worker = match started {
                // Stopped while loading: a failed run, so the schedule moves on and the next tick does not repeat it.
                Err(error @ Error::Limit(_)) => Err(error),
                started => Ok(started?),
            };
            runs.push((i, schedule.cron.clone(), due, worker));
        }
        // Together, so one alarm event takes at most one run's limit however many are due.
        let runs = runs.into_iter().map(|(i, cron, due, worker)| async move {
            let run = async {
                match worker {
                    Ok(mut worker) => worker.scheduled(&cron, due).await,
                    Err(error) => Err(error),
                }
            };
            (i, tokio::time::timeout(cron::RUN_LIMIT, run).await)
        });
        for (i, outcome) in join_all(runs).await {
            let (worker, cron) = (&state.worker, &state.schedules[i].cron);
            match outcome {
                Ok(Ok(())) => {}
                // Nothing ran: still due, so the alarm retries it.
                Ok(Err(Error::Refused(error))) => {
                    tracing::warn!(%worker, %cron, %error, "scheduled() was not delivered");
                    continue;
                }
                Ok(Err(error)) => {
                    tracing::warn!(%worker, %cron, %error, "scheduled() failed")
                }
                Err(_) => tracing::warn!(%worker, %cron, "scheduled() passed its time limit"),
            }
            state.schedules[i].last_ms = now;
        }
        self.save(&state).await
    }
}

#[cfg(test)]
#[path = "../../tests/unit/cron.rs"]
mod tests;
