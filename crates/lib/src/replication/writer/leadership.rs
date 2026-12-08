use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::sync::mpsc;

use super::super::materialized::validate_scope;
use super::super::pb;
use super::super::quorum::Event as RaftEvent;
use super::super::raft::Machine;
use super::Writer;
use super::leader::Leader;
use super::types::{CommitError, MAX_BACKOFF, unavailable};
use crate::storage::StorageError;

/// The tonic service for [`Writer::raft_service`].
pub struct RaftService(pub(super) Arc<Writer>);

#[tonic::async_trait]
impl pb::writer_raft_server::WriterRaft for RaftService {
    async fn step(
        &self,
        request: tonic::Request<pb::WriterPacket>,
    ) -> Result<tonic::Response<pb::WriterAck>, tonic::Status> {
        pb::writer_raft_server::WriterRaft::step(&self.0.service, request).await
    }
}

impl Writer {
    /// Applies committed entries and follows leadership changes, in log order.
    pub(super) async fn apply_events(
        self: Arc<Self>,
        mut events: mpsc::UnboundedReceiver<RaftEvent>,
        mut handed: u64,
    ) {
        while let Some(event) = events.recv().await {
            match event {
                RaftEvent::Entry(entry, reply) => {
                    handed = entry.index;
                    match self.current() {
                        Some(leader) => leader.apply(&self, &entry, reply).await,
                        None => {
                            if let Some(reply) = reply {
                                let _ = reply.send(Err(CommitError::NotLeader));
                            }
                        }
                    }
                }
                RaftEvent::Role { leader, term } => {
                    self.step_down().await;
                    let mut backoff = Duration::from_millis(100);
                    // A voter of a larger group keeps trying while it still leads; a single voter reports the failure.
                    while leader
                        && !self.closed.load(Ordering::SeqCst)
                        && !self.lead(term, handed).await
                        && self.service.voters.len() > 1
                        && self.leads(term)
                    {
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                    }
                }
            }
        }
        self.step_down().await;
        // The Raft actor stopped: a start still waiting for leadership gives up.
        self.failed
            .lock()
            .unwrap()
            .get_or_insert_with(|| unavailable("write log stopped"));
        self.started.update(|v| *v += 1);
    }

    /// Rebuilds every namespace from its database and replays the log through `handed`. False if a database failed.
    async fn lead(self: &Arc<Self>, term: u64, handed: u64) -> bool {
        let started = crate::monotonic_now();
        let leader = Arc::new(Leader::new(
            term,
            self.clock,
            self.persistence.retention.event_retention_ms,
        ));
        // Published before it opens anything, so `close` and a step-down stop whatever the rebuild opened. It serves
        // nothing until it is ready.
        *self.leader.write().unwrap() = Some(leader.clone());
        if self.closed.load(Ordering::SeqCst) || !self.leads(term) {
            // Closed, or a queued promotion whose term already ended: opening databases would fence the real leader.
            self.step_down().await;
            return false;
        }
        let rebuilt = async {
            for (dataset, namespace) in self.persistence.factory.namespaces().await? {
                validate_scope(&dataset, &namespace)?;
                if !self.leads(term) {
                    return Err(unavailable("leadership ended during the rebuild"));
                }
                leader.load(self, &dataset, &namespace).await?;
            }
            Ok::<_, StorageError>(())
        }
        .await;
        if let Err(error) = rebuilt {
            tracing::error!(%error, term, "write leader could not rebuild its namespaces");
            self.step_down().await;
            *self.failed.lock().unwrap() = Some(error);
            self.started.update(|v| *v += 1);
            return false;
        }
        let (truncated, entries) = {
            let saved = self.store.0.read().unwrap();
            let entries: Vec<_> = saved
                .entries
                .iter()
                .filter(|entry| entry.index <= handed)
                .cloned()
                .collect();
            (saved.disk.truncated().0, entries)
        };
        leader.applied.store(truncated, Ordering::SeqCst);
        if let Some(cut) = self.store.0.read().unwrap().disk.cut.clone() {
            leader.records.lock().unwrap().push_back(cut);
        }
        for entry in &entries {
            leader.apply(self, entry, None).await;
        }
        self.persistence.metrics.leaderships.inc();
        if let Some(histogram) = &self.persistence.metrics.recovery {
            histogram.observe(started.elapsed().as_secs_f64());
        }
        *self.failed.lock().unwrap() = None;
        self.started.update(|v| *v += 1);
        tracing::info!(
            term,
            truncated,
            replayed = entries.len(),
            "leading the write API"
        );
        true
    }

    async fn step_down(&self) {
        let leader = self.leader.write().unwrap().take();
        if let Some(leader) = leader {
            leader.stop().await;
            self.started.update(|v| *v += 1);
        }
    }
}
