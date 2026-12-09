use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::datasets::capabilities::{full_replica, ranged_datasets};
use bedrock_lib::membership::{
    DATASET, Published, RANGE, SERVICES, encode_generations, key, namespace,
};
use bedrock_lib::node::MembershipSettings;
use bedrock_lib::placement::Directory;
use bedrock_lib::placement::coverage::{self, Report};
use bedrock_lib::reconciliation::drain::{self, Drain};
use bedrock_lib::relays::client::Session;
use bedrock_lib::relays::siblings::{Members, Siblings};
use bedrock_lib::relays::{Hub, IDLE};
use bedrock_lib::replication::pb;
use bedrock_lib::transport::Peers;
use prost::Message;
use tonic::Status;

use super::{
    Change, DirectoryAt, Observed, commit, completeness, control, place, publication_plan,
    retain_readable, validated_revision,
};

const TIMEOUT: Duration = Duration::from_secs(5);
/// Re-plans at least this often, which is what expires grace periods.
const RECONCILE: Duration = Duration::from_secs(1);

/// A cell relay's membership publisher.
pub struct Cell {
    published: Vec<(&'static str, Published)>,
    hub: Hub,
    siblings: Arc<Siblings>,
    me: String,
    relays: Vec<String>,
    cell: String,
    grace: Duration,
    /// Per-service placement settings (#82 / B-34).
    settings: MembershipSettings,
    control: Arc<control::Control>,
    drain_hooks: BTreeMap<String, Vec<Arc<dyn drain::Hook>>>,
    report: Report,
}

impl Cell {
    /// Publishes from this relay's members and its watched siblings; abort the returned task on shutdown. `me` is this
    /// relay's advertised address, as its siblings list it.
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        admin: &Admin,
        hub: Hub,
        peers: Arc<Peers>,
        siblings: Arc<Siblings>,
        settings: &MembershipSettings,
        me: String,
        cell: String,
        control: Arc<control::Control>,
    ) -> Result<tokio::task::JoinHandle<()>, Status> {
        let mut published = Vec::new();
        let mut targets = Vec::new();
        let mut drain_hooks = BTreeMap::new();
        for service in SERVICES {
            let (view, target) = Published::new(service, &cell);
            let hooks = drain::ranged_with(service, {
                let view = view.clone();
                move |dataset| view.directory(dataset)
            });
            drain_hooks.insert(service.to_owned(), hooks);
            published.push((service, view));
            targets.push(target);
        }
        // Bootstrap and delivery come from this relay's durable cell authority, never an upstream service.
        let session = Session::start(peers, vec![me.clone()], targets)?;
        let relays = std::iter::once(me.clone())
            .chain(siblings.state().into_keys())
            .collect();
        let report = Report::register(admin, &cell);
        let cell = Self {
            report,
            published,
            hub,
            siblings,
            me,
            relays,
            cell,
            grace: Duration::from_millis(settings.grace_ms),
            settings: settings.clone(),
            control,
            drain_hooks,
        };
        Ok(tokio::spawn(async move { cell.publish(session).await }))
    }

    async fn publish(&self, session: Session) {
        let published = &self.published;
        let version = self.hub.member_version();
        let mut absent = BTreeMap::new();
        // After a successful write, plan again at once: placement takes a pass per step.
        let mut again = false;
        loop {
            let (members_at, siblings_at) = (version.get(), self.siblings.version());
            if !std::mem::take(&mut again) {
                tokio::select! {
                    biased;
                    _ = version.wait_until(|v| *v != members_at) => {},
                    _ = self.siblings.changed(siblings_at) => {},
                    _ = tokio::time::sleep(RECONCILE) => {},
                }
            }
            // Writing from a stale view could resurrect or remove the wrong entries; freeze instead.
            if !session.ready() {
                // Reconnects may pass unseen while the local view is recovering; restart grace conservatively.
                absent.clear();
                for (service, _) in published {
                    self.unverified(service);
                }
                continue;
            }
            // Read each directory, its drains and its cursor from one applied snapshot.
            let mut based = BTreeMap::new();
            let mut actual = Members::new();
            let mut directories = Vec::new();
            let mut drains = BTreeMap::new();
            let mut drain_records = BTreeMap::new();
            let mut readable = BTreeSet::new();
            for (service, view) in published {
                let hooks = self
                    .drain_hooks
                    .get(*service)
                    .map_or(&[][..], Vec::as_slice);
                let (members, directory, records, revision, generations) = match view
                    .validated(service, &self.cell, hooks)
                {
                    Ok(read) => read,
                    Err(error) => {
                        tracing::warn!(%error, service, "published service unreadable; not publishing it");
                        self.unverified(service);
                        continue;
                    }
                };
                let applied = session.applied(DATASET, &namespace(service, &self.cell));
                let empty = members.is_empty() && directory.is_empty() && records.is_empty();
                let Some(revision) = validated_revision(revision, applied, empty) else {
                    self.unverified(service);
                    continue;
                };
                based.insert((*service).to_owned(), revision);
                readable.insert(*service);
                drains.insert(
                    *service,
                    records.iter().map(|(_, record)| record.clone()).collect(),
                );
                drain_records.insert(*service, records);
                for (id, member) in members {
                    actual.insert(((*service).into(), id), member);
                }
                directories.push((
                    *service,
                    DirectoryAt {
                        revision,
                        directories: directory,
                        generations,
                    },
                ));
            }
            let mut local = self.hub.members();
            let mut remote = self.siblings.state();
            retain_readable(&readable, &mut local, &mut remote, &mut absent);
            self.push(&local, &directories);
            let seen = Observed {
                me: &self.me,
                relays: &self.relays,
                cell: &self.cell,
                local: &local,
                remote: &remote,
            };
            self.report(&seen, &actual, &directories);
            // Every relay observes membership and pushes its committed view; only Raft's leader writes.
            let term = self.control.term();
            let Some(mut changes) = publication_plan(
                &seen,
                &actual,
                &mut absent,
                bedrock_lib::monotonic_now(),
                self.grace,
                self.control.is_leader(),
            ) else {
                continue;
            };
            // Placement plans only from applied membership.
            if changes.is_empty() {
                // Readiness comes from each member's holding relay: this one, or a live sibling.
                let mut ready = self.hub.ready();
                ready.extend(self.siblings.ready());
                for (service, snapshot) in &directories {
                    let drains = drains.get(service).map_or(&[][..], Vec::as_slice);
                    changes.extend(place(
                        service,
                        &actual,
                        &snapshot.directories,
                        &snapshot.generations,
                        snapshot.revision,
                        &ready,
                        drains,
                        self.settings.replicas(service),
                        self.settings.max_moving(service),
                    ));
                }
            }
            if changes.is_empty() {
                for (service, records) in &drain_records {
                    let hooks = self
                        .drain_hooks
                        .get(*service)
                        .map_or(&[][..], Vec::as_slice);
                    for (id, record) in records {
                        match drain::completed(hooks, record) {
                            Ok(Some(record)) => changes.push(Change::Drain {
                                service: (*service).to_owned(),
                                id: id.clone(),
                                record,
                            }),
                            Ok(None) => {}
                            Err(error) => {
                                tracing::warn!(%error, service, id, "drain progress unavailable");
                            }
                        }
                    }
                }
            }
            let written = commit(changes, based, |change, base| async move {
                tracing::debug!(relay = %self.me, base, ?change, "membership write");
                match tokio::time::timeout(TIMEOUT, self.write(&change, base, term)).await {
                    Ok(Ok(revision)) => Some(revision),
                    Ok(Err(error)) => {
                        tracing::warn!(?change, %error, "membership write failed");
                        None
                    }
                    Err(_) => {
                        tracing::warn!(?change, "membership write timed out");
                        None
                    }
                }
            })
            .await;
            // The next plan must see these writes, or it would repeat them.
            again = !written.is_empty();
            for (service, revision) in written {
                let namespace = namespace(&service, &self.cell);
                let _ = tokio::time::timeout(IDLE, session.wait_for(DATASET, &namespace, revision))
                    .await;
            }
        }
    }

    /// Pushes each of this relay's leaf members in the cell the ranges it owns of each dataset its service places,
    /// from the published directory at the revision applied (#22 / B-21).
    fn push(&self, local: &Members, directories: &[(&str, DirectoryAt)]) {
        for ((service, node), member) in local {
            let Some((_, published)) = directories.iter().find(|(s, _)| s == service) else {
                continue;
            };
            if member.cell != self.cell {
                continue;
            }
            for dataset in ranged_datasets(service) {
                let frame = published.ranges(dataset, node);
                self.hub
                    .push_ranges(&(service.clone(), node.clone()), frame);
            }
        }
    }

    /// Reports each `full_replica` dataset's completeness (#87 / B-40, [`completeness`]). Every relay reports from its
    /// own view; none writes anything.
    fn report(&self, seen: &Observed, actual: &Members, directories: &[(&str, DirectoryAt)]) {
        for (service, published) in directories {
            for dataset in ranged_datasets(service).filter(|d| full_replica(d)) {
                let empty = Directory::new();
                let directory = published.directories.get(dataset).unwrap_or(&empty);
                self.report.set(
                    dataset,
                    completeness(
                        seen,
                        actual,
                        service,
                        dataset,
                        directory,
                        self.settings.replicas(service),
                    ),
                );
            }
        }
    }

    /// Reports `service`'s `full_replica` datasets degraded with nothing confirmed held, while this relay cannot read a
    /// validated view of them: a stale report would claim coverage nobody checked.
    fn unverified(&self, service: &str) {
        for dataset in ranged_datasets(service).filter(|d| full_replica(d)) {
            self.report.set(
                dataset,
                coverage::Coverage {
                    complete: 0,
                    redundant: 0,
                },
            );
        }
    }

    /// Commits a plan through the cell quorum, fenced by its original service revision and Raft leadership term.
    async fn write(&self, change: &Change, base: u64, term: u64) -> Result<u64, String> {
        let ((service, key), value) = match change {
            Change::Set(member) => (key(member), Some(member.encode_to_vec())),
            Change::Delete(key) => (key.clone(), None),
            Change::Range {
                service,
                dataset,
                start,
                owners,
                generations,
            } => (
                (service.clone(), format!("{RANGE}{dataset}/{start:016x}")),
                Some(encode_generations(owners, generations)),
            ),
            Change::Merge {
                service,
                dataset,
                start,
            } => (
                (service.clone(), format!("{RANGE}{dataset}/{start:016x}")),
                None,
            ),
            Change::Drain {
                service,
                id,
                record,
            } => ((service.clone(), Drain::key(id)), Some(record.encode())),
        };
        self.control
            .write(pb::ControlWrite {
                namespace: namespace(&service, &self.cell),
                key: key.into_bytes(),
                value,
                expected: Some(base),
                idempotency_key: String::new(),
                expected_term: term,
            })
            .await
            .map_err(|error| error.to_string())
    }
}
