use std::collections::BTreeMap;
use std::sync::Arc;

use prost::Message;
use sha2::{Digest, Sha256};
use tonic::Status;

use super::markers::{Names, marker_prefix, marker_range};
use super::{Scope, Selection, Target, covers, range, span, storage};
use crate::placement::{hash_of, in_span};
use crate::relays::ranges::{self, Range};
use crate::replication::{Event, pb};
use crate::storage::{KeyRange, StorageEngine, WriteBatch, l2_key, l2_parts, l2_span, prefixed};

pub(super) struct BootstrapState {
    boundary: u64,
    committed_at: u64,
    digest: Sha256,
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

pub(super) struct Consumer {
    pub(super) target: Target,
    /// Range consumers only: the revision marking that this namespace of the range is held.
    pub(super) marker: Option<String>,
    pub(super) revision: String,
    pub(super) pending_confirmation: String,
    pub(super) active: String,
    active_prefix: String,
    pub(super) applied: u64,
    pub(super) recover: bool,
    pub(super) awaiting_confirmation: bool,
    pub(super) bootstrap: Option<BootstrapState>,
    /// The rebuild generation this consumer has started recovering for.
    pub(super) rebuild: u64,
}

impl Consumer {
    /// The consumers of every namespace a range target held before a restart.
    pub(super) fn resumed(target: &Target, range: (u64, u64)) -> Result<Vec<Self>, Status> {
        let prefix = marker_prefix(&target.selection.dataset, range);
        let revisions = target
            .engine
            .snapshot()
            .map_err(storage)?
            .revisions_in(&[prefixed(&prefix)])
            .map_err(storage)?;
        revisions
            .iter()
            .filter(|(_, value)| **value == 1)
            .filter_map(|(name, _)| name.strip_prefix(&prefix))
            .map(|namespace| Self::in_range(target, namespace, range))
            .collect()
    }

    /// The consumer of one namespace of a range target.
    pub(super) fn in_range(
        target: &Target,
        namespace: &str,
        range: (u64, u64),
    ) -> Result<Self, Status> {
        Self::new(Target {
            selection: Selection {
                dataset: target.selection.dataset.clone(),
                namespace: namespace.to_owned(),
            },
            engine: target.engine.clone(),
            prefix: Vec::new(),
            span: Some(range),
        })
    }

    pub(super) fn new(target: Target) -> Result<Self, Status> {
        let selection = &target.selection;
        if !crate::relays::pushed(&selection.dataset)
            || selection.namespace.is_empty()
            || selection.dataset.contains('\0')
            || selection.namespace.contains('\0')
        {
            return Err(Status::invalid_argument("invalid relay selection"));
        }
        let Names {
            active_prefix,
            active,
            revision,
            pending: pending_confirmation,
            marker,
        } = Names::of(
            &selection.dataset,
            &selection.namespace,
            &target.prefix,
            target.span,
        );
        let snapshot = target.engine.snapshot().map_err(storage)?;
        let revisions = snapshot
            .revisions_in(&[prefixed(&active_prefix)])
            .map_err(storage)?;
        let matches = revisions.get(&active) == Some(&1);
        let previous = revisions
            .iter()
            .any(|(name, value)| name.starts_with(&active_prefix) && *value == 1);
        if revisions
            .iter()
            .filter(|(name, value)| name.starts_with(&active_prefix) && **value == 1)
            .count()
            > 1
        {
            return Err(Status::data_loss("multiple active relay selectors"));
        }
        drop(snapshot);
        let populated = !stored(&target, true)?.is_empty();
        let snapshot = target.engine.snapshot().map_err(storage)?;
        let applied = if matches {
            snapshot
                .revision(&revision)
                .map_err(storage)?
                .ok_or_else(|| Status::data_loss("relay selector has no committed cursor"))?
        } else {
            0
        };
        let awaiting_confirmation =
            matches && snapshot.revision(&pending_confirmation).map_err(storage)? == Some(1);
        let recover = awaiting_confirmation
            || (!matches
                && (previous
                    || populated
                    || snapshot
                        .revision(&selection.namespace)
                        .map_err(storage)?
                        .is_some()));
        drop(snapshot);
        let consumer = Self {
            target,
            marker,
            revision,
            pending_confirmation,
            active,
            active_prefix,
            applied,
            recover,
            awaiting_confirmation,
            bootstrap: None,
            rebuild: 0,
        };
        // A range consumer starting from nothing holds its namespace at revision 0, the empty state every namespace
        // starts from: what its first commit would store for its own scope. Without it, a namespace no event has
        // reached yet has no stored progress, and an owner could never prove even revision 0 to a reader (#56 / B-25).
        if consumer.target.span.is_some() && !matches && !consumer.recover {
            let mut batch = WriteBatch::default();
            if let Some(marker) = &consumer.marker {
                batch.set_revision(marker, 1);
            }
            batch
                .set_revision(&consumer.active, 1)
                .set_revision(&consumer.revision, 0);
            consumer.target.engine.write(batch).map_err(storage)?;
        }
        Ok(consumer)
    }

    /// Consumers for the namespaces of `dataset` in `range` that `has` none yet. A namespace's first frame would open
    /// its consumer, but a namespace nothing was written to sends none.
    pub(super) fn missing(
        dataset: &str,
        range: Range,
        engine: &Arc<dyn StorageEngine>,
        has: impl Fn(&Scope) -> bool,
    ) -> Result<Vec<Self>, Status> {
        let group = Target {
            selection: Selection {
                dataset: dataset.to_owned(),
                namespace: String::new(),
            },
            engine: engine.clone(),
            prefix: Vec::new(),
            span: Some(range),
        };
        crate::placement::namespaces(dataset)
            .iter()
            .filter(|namespace| !has(&(dataset.to_owned(), (**namespace).to_owned(), Some(range))))
            .map(|namespace| Self::in_range(&group, namespace, range))
            .collect()
    }

    pub(super) fn scope(&self) -> Scope {
        (
            self.target.selection.dataset.clone(),
            self.target.selection.namespace.clone(),
            self.target.span,
        )
    }

    /// Where `key` is stored: under the namespace prefix, or hash-first for a range.
    fn physical(&self, key: &[u8]) -> Vec<u8> {
        let s = &self.target.selection;
        match self.target.span {
            Some(_) => l2_key(hash_of(&s.dataset, &s.namespace, key), &s.namespace, key),
            None => [self.target.prefix.as_slice(), key].concat(),
        }
    }

    pub(super) fn validated(&self) -> bool {
        !self.recover && !self.awaiting_confirmation && self.bootstrap.is_none()
    }

    /// Nothing this consumer has applied counts until a fresh baseline installs.
    pub(super) fn distrust(&mut self) {
        self.recover = true;
        self.awaiting_confirmation = true;
        self.bootstrap = None;
    }

    pub(super) fn reconnect(&mut self) {
        self.bootstrap = None;
        self.recover |= self.awaiting_confirmation;
    }

    /// Whether a rebuild covering this consumer was requested since it last started one.
    pub(super) fn rebuild_requested(
        &self,
        requested: &BTreeMap<String, (u64, Vec<Range>)>,
    ) -> bool {
        requested
            .get(&self.target.selection.dataset)
            .is_some_and(|(generation, ranges)| {
                *generation > self.rebuild && covers(ranges, self.target.span)
            })
    }

    /// Starts recovering for a requested rebuild: no coverage counts until a fresh bootstrap installs.
    pub(super) fn start_rebuild(
        &mut self,
        requested: &BTreeMap<String, (u64, Vec<Range>)>,
    ) -> bool {
        if !self.rebuild_requested(requested) {
            return false;
        }
        self.rebuild = requested[&self.target.selection.dataset].0;
        self.recover = true;
        self.bootstrap = None;
        true
    }

    pub(super) fn range(&mut self, range: &pb::ReplayRange) -> Result<(), Status> {
        if range.dataset != self.target.selection.dataset
            || range.namespace != self.target.selection.namespace
            || super::range(range.span.as_ref()) != self.target.span
            || (range.first == 0) != (range.last == 0)
            || range.first > range.last
            || range.last > range.head
        {
            return Err(Status::data_loss("invalid replay range"));
        }
        if range.recovered
            && self.awaiting_confirmation
            && self.bootstrap.is_none()
            && self.applied >= range.head
            && !self.recover
        {
            let mut batch = WriteBatch::default();
            batch.delete_revision(&self.pending_confirmation);
            self.target.engine.write(batch).map_err(storage)?;
            self.awaiting_confirmation = false;
        }
        Ok(())
    }

    fn selected(&self, key: &[u8]) -> bool {
        let s = &self.target.selection;
        span(self.target.span)
            .is_none_or(|span| in_span(&span, hash_of(&s.dataset, &s.namespace, key)))
    }

    fn follow(&self) -> pb::Follow {
        pb::Follow {
            dataset: self.target.selection.dataset.clone(),
            namespace: self.target.selection.namespace.clone(),
            from: self.applied.saturating_add(1),
            span: span(self.target.span),
            from_namespaces: BTreeMap::new(),
            ..Default::default()
        }
    }

    /// Where a range follow should start this namespace: its next revision, or 0 for a fresh baseline.
    pub(super) fn resume(&self) -> u64 {
        if self.recover || self.awaiting_confirmation {
            0
        } else {
            self.applied.saturating_add(1)
        }
    }

    /// Stops holding this stream: a restart no longer resumes it.
    /// Deletes this consumer's names. Setting them to 0 instead would keep every retired name, and each commit reads them
    /// all, so a node would slow with its range history (B-61). Nothing reads a cursor without its active flag.
    pub(super) fn retire(&self, batch: &mut WriteBatch) {
        batch
            .delete_revision(&self.active)
            .delete_revision(&self.revision)
            .delete_revision(&self.pending_confirmation);
        if let Some(marker) = &self.marker {
            batch.delete_revision(marker);
        }
    }

    /// Retires cursors on parts of this range. A split that committed but reported failure leaves them behind while this
    /// consumer carries on, and this batch moves the data past what they claim.
    fn overtake(&self, revisions: &BTreeMap<String, u64>, batch: &mut WriteBatch) {
        let Some(span) = self.target.span else {
            return;
        };
        let s = &self.target.selection;
        let prefix = format!("relay:range:{}:", s.dataset);
        for rest in revisions
            .iter()
            .filter(|(_, value)| **value == 1)
            .filter_map(|(name, _)| name.strip_prefix(&prefix))
        {
            let (Some(part), Some(namespace)) = (marker_range(rest), rest.get(34..)) else {
                continue;
            };
            if namespace == s.namespace && part != span && ranges::within(part, span) {
                let names = Names::of(&s.dataset, namespace, &[], Some(part));
                batch
                    .delete_revision(&names.active)
                    .delete_revision(&names.revision)
                    .delete_revision(&names.pending);
                if let Some(marker) = &names.marker {
                    batch.delete_revision(marker);
                }
            }
        }
    }

    /// Records that `range`, a part of this consumer's range a split kept, is held: its data stays either way.
    pub(super) fn mark(&self, batch: &mut WriteBatch, range: Range) {
        let s = &self.target.selection;
        let names = Names::of(&s.dataset, &s.namespace, &[], Some(range));
        if let Some(marker) = &names.marker {
            batch.set_revision(marker, 1);
        }
    }

    /// Hands this range consumer's coverage to `range`: a part of its range a split kept, or a merged range whose every part
    /// is at this revision. Unvalidated progress is not handed on; the range bootstraps.
    pub(super) fn carry(&self, batch: &mut WriteBatch, range: Range) {
        self.mark(batch, range);
        let s = &self.target.selection;
        let names = Names::of(&s.dataset, &s.namespace, &[], Some(range));
        if self.validated() {
            batch
                .set_revision(&names.active, 1)
                .set_revision(&names.revision, self.applied)
                .delete_revision(&names.pending);
        }
    }

    pub(super) fn request(&self) -> pb::RelayRequest {
        let kind = if self.recover || self.awaiting_confirmation {
            let mut follow = self.follow();
            follow.from = 0;
            pb::relay_request::Kind::Recover(pb::Recover {
                follow: Some(follow),
                visited: Vec::new(),
            })
        } else {
            pb::relay_request::Kind::Follow(self.follow())
        };
        pb::RelayRequest { kind: Some(kind) }
    }

    fn commit(&mut self, mut batch: WriteBatch, boundary: u64) -> Result<(), Status> {
        assert!(self.bootstrap.is_none(), "committed during a bootstrap");
        // Only a recovery, which abandoned its coverage, may land behind it.
        assert!(
            self.recover || boundary >= self.applied,
            "applied revision moved backwards"
        );
        // Only the names this commit retires, and the markers of ranges starting inside its own that it may overtake:
        // not every name the engine holds, which grow with range history (#66 / B-61).
        let mut names = vec![prefixed(&self.active_prefix)];
        if let Some((start, end)) = self.target.span {
            let markers = format!("relay:range:{}:", self.target.selection.dataset);
            let to = match end {
                0 => prefixed(&markers).1,
                end => format!("{markers}{end:016x}"),
            };
            names.push((format!("{markers}{start:016x}"), to));
        }
        let revisions = self
            .target
            .engine
            .snapshot()
            .map_err(storage)?
            .revisions_in(&names)
            .map_err(storage)?;
        for name in revisions
            .keys()
            .filter(|name| name.starts_with(&self.active_prefix))
        {
            batch.delete_revision(name);
        }
        self.overtake(&revisions, &mut batch);
        if let Some(marker) = &self.marker {
            batch.set_revision(marker, 1);
        }
        batch
            .set_revision(&self.active, 1)
            .set_revision(&self.revision, boundary);
        if self.awaiting_confirmation {
            batch.set_revision(&self.pending_confirmation, 1);
        } else {
            batch.delete_revision(&self.pending_confirmation);
        }
        self.target.engine.write(batch).map_err(storage)?;
        self.applied = boundary;
        self.recover = false;
        Ok(())
    }

    pub(super) fn delivery_events(&self, delivery: &pb::Delivery) -> Result<Vec<Event>, Status> {
        if delivery.dataset != self.target.selection.dataset
            || delivery.namespace != self.target.selection.namespace
            || range(delivery.span.as_ref()) != self.target.span
            || delivery.from == 0
            || delivery.through < delivery.from
        {
            return Err(Status::data_loss("invalid relay coverage"));
        }
        let mut events = Vec::with_capacity(delivery.events.len());
        let mut previous = delivery.from - 1;
        for encoded in &delivery.events {
            let event = Event::from(
                pb::Event::decode(encoded.clone())
                    .map_err(|error| Status::data_loss(error.to_string()))?,
            );
            if event.dataset != self.target.selection.dataset
                || event.namespace != self.target.selection.namespace
                || event.sequence <= previous
                || event.sequence < delivery.from
                || event.sequence > delivery.through
                || !event.well_formed()
                || !event.changes().iter().all(|(key, _)| self.selected(key))
            {
                return Err(Status::data_loss("event outside selected ordered coverage"));
            }
            previous = event.sequence;
            events.push(event);
        }
        if self.target.span.is_none()
            && (events.len() as u64 != delivery.through - delivery.from + 1
                || events
                    .iter()
                    .enumerate()
                    .any(|(i, e)| e.sequence != delivery.from + i as u64))
        {
            return Err(Status::data_loss("unfiltered delivery omitted an event"));
        }
        Ok(events)
    }

    /// Applies ordered selected coverage. Returns true for applied or already-applied coverage and false for a gap,
    /// so the caller can reissue Follow at the committed cursor. Invalid coverage returns a data-loss status; storage
    /// failures return an internal status.
    pub(super) fn delivery(&mut self, delivery: pb::Delivery) -> Result<bool, Status> {
        let events = self.delivery_events(&delivery)?;
        if self.bootstrap.is_some() || self.recover {
            return Err(Status::data_loss("delivery before baseline installation"));
        }
        if delivery.through <= self.applied {
            return Ok(true);
        }
        if delivery.from != self.applied.saturating_add(1) {
            return Ok(false);
        }
        let mut batch = WriteBatch::default();
        // A bulk's share of the range commits with the coverage, all of it or none (#76 / B-09c).
        for event in &events {
            for (key, value) in event.changes() {
                let key = self.physical(key);
                match value {
                    Some(value) => {
                        batch.put(key, value.to_vec());
                    }
                    None => {
                        batch.delete(key);
                    }
                }
            }
        }
        self.commit(batch, delivery.through)?;
        Ok(true)
    }

    /// Validates bootstrap chunks and atomically replaces the selected keys at completion. Returns false until the
    /// final chunk and true after installation. Invalid chunks or checksums return a data-loss status; storage
    /// failures return an internal status.
    pub(super) fn bootstrap(&mut self, chunk: pb::Bootstrap) -> Result<bool, Status> {
        if chunk.dataset != self.target.selection.dataset
            || chunk.namespace != self.target.selection.namespace
            || range(chunk.span.as_ref()) != self.target.span
        {
            return Err(Status::data_loss("bootstrap scope changed"));
        }
        if chunk.begin {
            if self.bootstrap.is_some() || chunk.boundary < self.applied {
                return Err(Status::data_loss(
                    "invalid bootstrap boundary or nested begin",
                ));
            }
            self.bootstrap = Some(BootstrapState {
                boundary: chunk.boundary,
                committed_at: chunk.committed_at,
                digest: bootstrap_digest(
                    &chunk.dataset,
                    &chunk.namespace,
                    chunk.boundary,
                    chunk.committed_at,
                ),
                entries: BTreeMap::new(),
            });
            self.awaiting_confirmation = true;
        }
        for entry in &chunk.entries {
            if !self.selected(&entry.key) {
                return Err(Status::data_loss("bootstrap entry outside selection"));
            }
        }
        let Some(state) = self.bootstrap.as_mut() else {
            return Err(Status::data_loss("bootstrap without begin"));
        };
        if state.boundary != chunk.boundary
            || state.committed_at != chunk.committed_at
            || (!chunk.end && !chunk.checksum.is_empty())
        {
            return Err(Status::data_loss("bootstrap header changed"));
        }
        for entry in chunk.entries {
            if state
                .entries
                .last_key_value()
                .is_some_and(|(key, _)| key >= &entry.key)
            {
                return Err(Status::data_loss("bootstrap keys are not strictly sorted"));
            }
            for part in [&entry.key, &entry.value] {
                state.digest.update((part.len() as u64).to_be_bytes());
                state.digest.update(part);
            }
            state.entries.insert(entry.key, entry.value);
        }
        if !chunk.end {
            return Ok(false);
        }
        let state = self.bootstrap.take().unwrap();
        if &state.digest.finalize()[..] != chunk.checksum.as_slice() {
            return Err(Status::data_loss("bootstrap checksum mismatch"));
        }
        let mut batch = WriteBatch::default();
        match self.target.span {
            None => {
                batch.delete_range(KeyRange::prefix(self.target.prefix.clone()));
            }
            Some(_) => {
                for key in stored(&self.target, false)? {
                    batch.delete(key);
                }
            }
        }
        for (key, value) in state.entries {
            batch.put(self.physical(&key), value);
        }
        self.commit(batch, state.boundary)?;
        Ok(true)
    }
}

/// The stored keys of a consumer's target: every key under a namespace prefix, or this namespace's keys in a range.
/// With `first`, stops after one.
fn stored(target: &Target, first: bool) -> Result<Vec<Vec<u8>>, Status> {
    let (scan, namespace) = match target.span {
        Some((start, end)) => (
            l2_span(start, end),
            Some(target.selection.namespace.as_bytes()),
        ),
        None => (KeyRange::prefix(target.prefix.clone()), None),
    };
    let mut keys = Vec::new();
    for entry in target.engine.scan(&scan).map_err(storage)? {
        let (key, _) = entry.map_err(storage)?;
        if namespace.is_none_or(|ns| l2_parts(&key).is_some_and(|(n, _)| n == ns)) {
            keys.push(key);
            if first {
                break;
            }
        }
    }
    Ok(keys)
}

pub(in crate::relays) fn bootstrap_digest(
    dataset: &str,
    namespace: &str,
    boundary: u64,
    committed_at: u64,
) -> Sha256 {
    let mut digest = Sha256::new();
    for part in [dataset.as_bytes(), namespace.as_bytes()] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(boundary.to_be_bytes());
    digest.update(committed_at.to_be_bytes());
    digest
}
