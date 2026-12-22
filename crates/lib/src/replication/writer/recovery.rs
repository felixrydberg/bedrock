use std::sync::{Arc, Mutex, Weak};

use super::super::Event;
use super::super::materialized::{Snapshot, View, validate_scope};
use super::Writer;
use super::namespace::Namespace;
use super::types::{Ack, RECOVERY_LEASE, RECOVERY_MAX, RecoveryLease, unavailable};
use crate::storage::{StorageError, StorageResult};

impl Writer {
    /// Owns a complete coherent view of the durable state.
    pub async fn bootstrap(
        self: &Arc<Self>,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<View> {
        validate_scope(dataset, namespace)?;
        let leader = self.serving_leader()?;
        let ns = leader.namespace(self, dataset, namespace).await?;
        // Settle the retained tail first, so the view is everything applied, or say why it cannot be.
        while !ns.state.lock().unwrap().tail.is_empty() {
            leader.persist_batch(self, &ns).await?;
        }
        // With no persistence in flight, the handle holds only flushed batches: a failed flush discards it.
        let _persisting = ns.persisting.lock().await;
        let source = ns.source(self, &leader).await?;
        let view = source.view().await;
        if let Err(error) = &view {
            ns.discard(self, &leader, &source, error).await;
        }
        view
    }

    pub async fn begin_recovery(
        self: &Arc<Self>,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<(Snapshot, Arc<RecoveryLease>)> {
        validate_scope(dataset, namespace)?;
        let leader = self.serving_leader()?;
        let ns = leader.namespace(self, dataset, namespace).await?;
        {
            let mut recovery = ns.recovery.lock().unwrap();
            recovery.retain(|lease| lease.upgrade().is_some_and(|l| l.valid()));
            if recovery.len() >= 4 {
                return Err(unavailable("namespace recovery capacity exhausted"));
            }
        }
        let source = ns.source(self, &leader).await?;
        // File protection outlasts bounded capture plus the absolute tail lease.
        let view = tokio::time::timeout(
            RECOVERY_LEASE,
            source.snapshot(RECOVERY_MAX + 2 * RECOVERY_LEASE),
        )
        .await
        .map_err(|_| unavailable("snapshot capture timed out"))
        .and_then(|view| view);
        if let Err(error) = &view {
            ns.discard(self, &leader, &source, error).await;
        }
        let view = view?;
        // A failed flush can leave a buffered batch in the handle; in durable mode nothing past `durable` is visible.
        if self.settings.ack == Ack::Durable && view.sequence > ns.state.lock().unwrap().durable {
            ns.discard(self, &leader, &source, &unavailable("buffered state"))
                .await;
            return Err(unavailable("the namespace has unpersisted writes; retry"));
        }
        let now = crate::monotonic_now();
        let lease = Arc::new(RecoveryLease {
            dataset: dataset.into(),
            namespace: namespace.into(),
            boundary: view.sequence,
            expires: Mutex::new(now + RECOVERY_LEASE),
            deadline: now + RECOVERY_MAX,
        });
        ns.recovery.lock().unwrap().push(Arc::downgrade(&lease));
        Ok((view, lease))
    }

    pub async fn recovery_events(
        self: &Arc<Self>,
        dataset: &str,
        namespace: &str,
        from: u64,
        lease: &RecoveryLease,
    ) -> StorageResult<Vec<Event>> {
        if !lease.valid()
            || from <= lease.boundary
            || lease.dataset != dataset
            || lease.namespace != namespace
        {
            return Err(unavailable(
                "recovery lease expired or invalid scope/cursor",
            ));
        }
        let leader = self.serving_leader()?;
        let ns = leader.namespace(self, dataset, namespace).await?;
        let durable = ns.state.lock().unwrap().durable;
        if from > durable {
            // Applied but not yet persisted: the leader's log has it, and in durable mode nothing past `durable` is
            // visible anyway.
            return leader
                .log
                .read(dataset, namespace, from, 256)
                .await
                .map_err(|status| unavailable(status.message()));
        }
        let source = ns.source(self, &leader).await?;
        let events = source.events_from(from, 256).await;
        // Any other error may be about the events asked for, not the handle.
        if let Err(error @ StorageError::Fenced(_)) = &events {
            ns.discard(self, &leader, &source, error).await;
        }
        // The store can also hold batches whose flush has not succeeded, and a crash may yet erase those, so nothing
        // past the durable head goes out.
        Ok(events?
            .into_iter()
            .map(|entry| entry.event)
            .take_while(|event| event.sequence <= durable)
            .collect())
    }

    /// Cleanup is the only post-response flow. It never decides commit success.
    pub async fn cleanup(self: &Arc<Self>, dataset: &str, namespace: &str) -> StorageResult<()> {
        validate_scope(dataset, namespace)?;
        let leader = self.serving_leader()?;
        let ns = leader.namespace(self, dataset, namespace).await?;
        // Retry records expire only at the store's last revision time, which every later entry is applied at or
        // after, so a record that answers a later retry is kept. The tail reaches the store first.
        loop {
            let (fenced, empty) = {
                let state = ns.state.lock().unwrap();
                (state.fenced, state.tail.is_empty())
            };
            if fenced {
                return Ok(());
            }
            if empty {
                break;
            }
            leader.persist_batch(self, &ns).await?;
        }
        let now = (self.clock)();
        let source = ns.source(self, &leader).await?;
        let _slot = self
            .slots
            .acquire()
            .await
            .map_err(|_| unavailable("persistence closed"))?;
        let through = {
            let mut recovery = ns.recovery.lock().unwrap();
            recovery.retain(|lease| lease.upgrade().is_some_and(|l| l.valid()));
            recovery
                .iter()
                .filter_map(Weak::upgrade)
                .map(|lease| lease.boundary)
                .min()
                .unwrap_or(u64::MAX)
        };
        let removed = match source
            .cleanup_through(now, &self.persistence.retention, through)
            .await
        {
            Ok(removed) => removed,
            Err(error) => {
                ns.discard(self, &leader, &source, &error).await;
                return Err(error);
            }
        };
        assert!(
            removed <= through,
            "cleanup removed through {removed}, past recovery boundary {through}"
        );
        leader
            .log
            .prune(dataset, namespace, removed)
            .map_err(|detail| unavailable(&detail))?;
        Ok(())
    }

    pub(super) fn schedule_cleanup(self: &Arc<Self>, ns: Arc<Namespace>) {
        {
            let mut flow = ns.flow.lock().unwrap();
            flow.requested = flow.requested.saturating_add(1);
            if flow.running {
                return;
            }
            flow.running = true;
        }
        let writer = self.clone();
        tokio::spawn(async move {
            loop {
                let requested = ns.flow.lock().unwrap().requested;
                if let Err(error) = writer.cleanup(&ns.dataset, &ns.name).await {
                    tracing::warn!(
                        dataset = %ns.dataset,
                        namespace = %ns.name,
                        %error,
                        "background retention cleanup failed"
                    );
                }
                let mut flow = ns.flow.lock().unwrap();
                if flow.requested <= requested {
                    flow.running = false;
                    return;
                }
            }
        });
    }
}
