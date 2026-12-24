//! Hash spans, durable range marks (`m/*`) and range sizing.

use std::collections::BTreeMap;
use std::sync::{PoisonError, RwLockReadGuard, RwLockWriteGuard};

use bedrock_lib::placement::span_end;
use bedrock_lib::replication::pb::{RangeSize, Span};
use bedrock_lib::storage::{ErrorContext, StorageError, StorageResult, WriteBatch};
use bedrock_lib::volume as pb;
use prost::Message as _;
use tokio::time::Instant;

use super::{Actor, Error, Store, span};
use crate::serve::LEASE;

/// Hash spans `[start, end)`, each with a generation (0 where it has none): start → (end, generation), with 2⁶⁴ as the
/// end of the hash space. Touching spans of one generation coalesce.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Spans(BTreeMap<u64, (u128, u64)>);

impl Spans {
    pub fn contains(&self, hash: u64) -> bool {
        self.0
            .range(..=hash)
            .next_back()
            .is_some_and(|(_, (end, _))| u128::from(hash) < *end)
    }

    /// The generation of the one span that covers `[start, end)` (`end` 0 meaning 2⁶⁴).
    pub fn generation(&self, start: u64, end: u64) -> Option<u64> {
        self.0
            .range(..=start)
            .next_back()
            .filter(|(_, (e, _))| span_end(end) <= *e)
            .map(|(_, (_, generation))| *generation)
    }

    /// Whether `[start, end)` lies inside one span.
    pub fn covers(&self, start: u64, end: u64) -> bool {
        self.generation(start, end).is_some()
    }

    pub fn overlaps(&self, start: u64, end: u64) -> bool {
        self.0
            .iter()
            .any(|(s, (e, _))| u128::from(*s) < span_end(end) && *e > u128::from(start))
    }

    pub fn add(&mut self, start: u64, end: u64) {
        self.add_generation(start, end, 0);
    }

    /// Adds `[start, end)` for `generation`, replacing what it overlaps.
    pub fn add_generation(&mut self, start: u64, end: u64, generation: u64) {
        self.remove(start, end);
        let (mut from, mut to) = (u128::from(start), span_end(end));
        let touching: Vec<u64> = self
            .0
            .iter()
            .filter(|(s, (e, g))| *g == generation && (u128::from(**s) == to || *e == from))
            .map(|(s, _)| *s)
            .collect();
        for s in touching {
            let (e, _) = self.0.remove(&s).unwrap();
            from = from.min(u128::from(s));
            to = to.max(e);
        }
        self.0.insert(from as u64, (to, generation));
    }

    pub fn remove(&mut self, start: u64, end: u64) {
        let (from, to) = (u128::from(start), span_end(end));
        let cut: Vec<(u64, (u128, u64))> = self
            .0
            .iter()
            .filter(|(s, (e, _))| u128::from(**s) < to && *e > from)
            .map(|(s, e)| (*s, *e))
            .collect();
        for (s, (e, g)) in cut {
            self.0.remove(&s);
            if u128::from(s) < from {
                self.0.insert(s, (from, g));
            }
            if e > to {
                self.0.insert(to as u64, (e, g));
            }
        }
    }

    /// The spans as `(start, end)`, `end` 0 meaning 2⁶⁴.
    pub fn list(&self) -> Vec<(u64, u64)> {
        self.entries().into_iter().map(|(s, e, _)| (s, e)).collect()
    }

    /// The spans as `(start, end, generation)`.
    pub fn entries(&self) -> Vec<(u64, u64, u64)> {
        self.0
            .iter()
            .map(|(s, (e, g))| (*s, if *e == 1 << 64 { 0 } else { *e as u64 }, *g))
            .collect()
    }

    /// The parts of these spans inside `[start, end)`.
    pub fn within(&self, start: u64, end: u64) -> Spans {
        let mut inside = self.clone();
        if start > 0 {
            inside.remove(0, start);
        }
        if end != 0 {
            inside.remove(end, 0);
        }
        inside
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        self.entries()
            .into_iter()
            .flat_map(|(s, e, g)| [s.to_be_bytes(), e.to_be_bytes(), g.to_be_bytes()].concat())
            .collect()
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let (triples, rest) = bytes.as_chunks::<24>();
        if !rest.is_empty() {
            return Err(Error::Storage(StorageError::Corruption(ErrorContext {
                engine: "volume",
                instance: "volume".into(),
                file: None,
                partition: None,
                detail: "a range mark is not whole spans".into(),
            })));
        }
        let mut spans = Spans::default();
        for triple in triples {
            let word = |i: usize| u64::from_be_bytes(triple[i * 8..i * 8 + 8].try_into().unwrap());
            if word(1) != 0 && word(1) <= word(0) {
                return Err(Error::Storage(StorageError::Corruption(ErrorContext {
                    engine: "volume",
                    instance: "volume".into(),
                    file: None,
                    partition: None,
                    detail: "a range mark holds an empty span".into(),
                })));
            }
            spans.add_generation(word(0), word(1), word(2));
        }
        Ok(spans)
    }
}

fn spans_of(kept: &[(u64, u64, u64)]) -> Spans {
    let mut spans = Spans::default();
    for (start, end, generation) in kept {
        spans.add_generation(*start, *end, *generation);
    }
    spans
}

/// The parts of `held` inside `inside` with the same generation.
fn kept_of(held: &Spans, inside: &Spans) -> Spans {
    let mut stays = Spans::default();
    for (start, end, generation) in held.entries() {
        for (s, e, g) in inside.within(start, end).entries() {
            if g == generation {
                stays.add_generation(s, e, g);
            }
        }
    }
    stays
}

/// The range marks, as stored under `m/`.
#[derive(Clone, Default)]
pub(super) struct Marks {
    pub(super) held: Spans,
    pub(super) sealed: Spans,
    pub(super) repaired: Spans,
    /// Spans a fresh store no longer trusts: it forgot or cleared them, and every copy clears first (seed 16, #85 /
    /// B-59). Grow-only.
    pub(super) stale: Spans,
    pub(super) initialized: bool,
    /// Whether the store started empty while the node owned no range, decided once.
    pub(super) fresh: bool,
    /// Bumped whenever a held span, or one being copied, is forgotten: a copy that saw it change may be stale.
    pub(super) forgotten: u64,
    /// Spans a copy is filling (in memory only: a copy cut short starts over).
    pub(super) copying: Spans,
    /// How many spans this store ever sealed. Durable with the seal, so no restart brings back a number that a host
    /// heard before it.
    pub(super) seals: u64,
    /// Spans `[start, end)` whose copy ended less than [`LEASE`] ago, and when (in memory only: a restarted node treats
    /// every holder as live).
    pub(super) received: Vec<(u64, u64, Instant)>,
}

pub(super) const HELD: &[u8] = b"m/held";
pub(super) const SEALED: &[u8] = b"m/sealed";
pub(super) const SEALS: &[u8] = b"m/seals";
pub(super) const REPAIRED: &[u8] = b"m/repaired";
pub(super) const STALE: &[u8] = b"m/stale";
/// Present once the node has decided whether its store started fresh; holds 1 while it is fresh.
pub(super) const FRESH: &[u8] = b"m/fresh";

impl Store {
    pub(super) fn marks(&self) -> RwLockReadGuard<'_, Marks> {
        self.marks.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn marks_mut(&self) -> RwLockWriteGuard<'_, Marks> {
        self.marks.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// The spans this node holds a complete copy of.
    pub fn held(&self) -> Spans {
        self.marks().held.clone()
    }

    /// Whether this node holds a complete copy of the range containing `hash`.
    pub fn holds(&self, hash: u64) -> bool {
        self.marks().held.contains(hash)
    }

    pub fn sealed(&self) -> Spans {
        self.marks().sealed.clone()
    }

    pub fn seals(&self) -> u64 {
        self.marks().seals
    }

    /// Whether this node received the range of `hash` less than [`LEASE`] ago. A holder may still count the owner it came
    /// from for up to 4 s after the seal, which came before the copy (`Moved` in `volume.tla`, #259).
    pub fn received(&self, hash: u64) -> bool {
        let now = bedrock_lib::monotonic_now();
        self.marks().received.iter().any(|(start, end, at)| {
            span_end(*end) > u128::from(hash) && *start <= hash && now.duration_since(*at) < LEASE
        })
    }

    /// Spans where an actor with no claim record here starts `repaired`.
    pub fn repaired(&self) -> Spans {
        self.marks().repaired.clone()
    }

    /// Whether the node decided yet if its store started fresh, and whether it did.
    pub fn fresh(&self) -> Option<bool> {
        let marks = self.marks();
        marks.initialized.then_some(marks.fresh)
    }

    /// Whether a range given `ready` may be held without a copy: the store started fresh and never forgot or cleared any
    /// of `[start, end)`, so it holds every promise it gave there. A forget elsewhere, or a hold that did not go through
    /// before anything was cleared, leaves it trusted (seed 16, #85 / B-59).
    pub fn trusts(&self, start: u64, end: u64) -> bool {
        let marks = self.marks();
        marks.initialized && marks.fresh && !marks.stale.overlaps(start, end)
    }

    /// How often a held span was forgotten.
    pub fn forgotten(&self) -> u64 {
        self.marks().forgotten
    }

    /// Changes the marks durably, then in memory: `change` edits a copy, which is written in one batch.
    fn remark(&self, change: impl FnOnce(&mut Marks)) -> Result<(), Error> {
        let mut marks = self.marks_mut();
        let mut next = marks.clone();
        change(&mut next);
        let mut batch = WriteBatch::default();
        let mut written = false;
        for (key, old, new) in [
            (HELD, &marks.held, &next.held),
            (SEALED, &marks.sealed, &next.sealed),
            (REPAIRED, &marks.repaired, &next.repaired),
            (STALE, &marks.stale, &next.stale),
        ] {
            if old != new {
                batch.put(key.to_vec(), new.encode());
                written = true;
            }
        }
        if (marks.initialized, marks.fresh) != (next.initialized, next.fresh) {
            batch.put(FRESH.to_vec(), vec![u8::from(next.fresh)]);
            written = true;
        }
        if marks.seals != next.seals {
            batch.put(SEALS.to_vec(), next.seals.encode_to_vec());
            written = true;
        }
        if written {
            self.commit(batch)?;
        }
        *marks = next;
        Ok(())
    }

    /// Records whether the store started fresh, once.
    pub fn initialize(&self, fresh: bool) -> Result<(), Error> {
        self.remark(|m| {
            m.initialized = true;
            m.fresh = fresh;
        })
    }

    /// Holds a complete copy of `[start, end)`, made for the assignment `generation`.
    pub fn hold(&self, start: u64, end: u64, generation: u64) -> Result<(), Error> {
        self.remark(|m| m.held.add_generation(start, end, generation))
    }

    /// Ends the copy of `[start, end)` that [`Store::start_copy`] began, and holds it for `generation` if it `copied` and
    /// no held span or copy was forgotten since `start_copy` returned `forgotten`: the copy may then be stale. Both happen
    /// under the marks lock, so a [`Store::keep`] either sees the copy being made or the span held. Returns whether it
    /// holds. A copy cut short needs no mark here: [`Store::clear`] ended the span's trust before the first record.
    pub fn finish_copy(
        &self,
        start: u64,
        end: u64,
        generation: u64,
        forgotten: u64,
        copied: bool,
    ) -> Result<bool, Error> {
        let mut held = false;
        self.remark(|m| {
            m.copying.remove(start, end);
            if copied && m.forgotten == forgotten {
                m.held.add_generation(start, end, generation);
                let now = bedrock_lib::monotonic_now();
                m.received
                    .retain(|(.., at)| now.duration_since(*at) < LEASE);
                m.received.push((start, end, now));
                held = true;
            }
        })?;
        // The copy may hold objects of namespaces closed here before.
        self.erase_again();
        Ok(held)
    }

    /// The held spans inside `kept` (a pushed range set, each span with this node's generation of it), held for that
    /// generation. Changes nothing.
    pub fn holding(&self, kept: &[(u64, u64, u64)]) -> Spans {
        kept_of(&self.marks().held, &spans_of(kept))
    }

    /// Forgets held spans outside `kept` (a pushed range set, each span with this node's generation of it) or held for
    /// another generation, and returns what stays held. A forgotten span is no longer trusted: a range given `ready`
    /// there again needs a repair. It reads and writes the marks
    /// under their lock, so a copy held meanwhile is judged against this set too. `confirmed` is what the caller saw held
    /// and confirmed may go: a held span outside it (a copy that finished since) is not forgotten unconfirmed, and the
    /// call changes nothing and fails.
    pub fn keep(
        &self,
        kept: &[(u64, u64, u64)],
        confirmed: &[(u64, u64, u64)],
    ) -> Result<Spans, Error> {
        let inside = spans_of(kept);
        let confirmed = spans_of(confirmed);
        let mut stays = Spans::default();
        let mut unconfirmed = false;
        self.remark(|m| {
            stays = kept_of(&m.held, &inside);
            unconfirmed =
                m.held.entries().iter().any(|(s, e, g)| {
                    stays.generation(*s, *e) != Some(*g) && !confirmed.covers(*s, *e)
                });
            if unconfirmed {
                return;
            }
            if m.copying
                .entries()
                .iter()
                .any(|(s, e, g)| inside.generation(*s, *e) != Some(*g))
            {
                m.forgotten += 1;
            }
            if stays != m.held {
                let mut lost = m.held.clone();
                for (s, e) in stays.list() {
                    lost.remove(s, e);
                }
                for (s, e) in lost.list() {
                    m.stale.add(s, e);
                }
                m.held = stays.clone();
                m.forgotten += 1;
            }
        })?;
        if unconfirmed {
            return Err(Error::Invalid(
                "a held range was not confirmed for forgetting".into(),
            ));
        }
        Ok(stays)
    }

    /// Notes that a copy is filling `[start, end)` for `generation`, and returns how often a held span was forgotten, read
    /// under the same lock: a pushed set without the span from now on makes the copy stale ([`Store::finish_copy`]).
    pub fn start_copy(&self, start: u64, end: u64, generation: u64) -> u64 {
        let mut marks = self.marks_mut();
        marks.copying.add_generation(start, end, generation);
        marks.forgotten
    }

    /// Seals `[start, end)` for a range handoff: once this returns, no reservation, claim or append there is in flight or
    /// accepted later, so a copy made after it holds every promise this slot gave. [`Store::seals`] changes in the same
    /// step: a host that heard the new number finds the seal, whatever it asks for afterwards.
    pub fn seal(&self, start: u64, end: u64) -> Result<(), Error> {
        if !self.marks().sealed.covers(start, end) {
            self.remark(|m| {
                m.sealed.add(start, end);
                m.seals += 1;
            })?;
        }
        // Every call waits, even one that finds the span sealed: a concurrent first seal may still be waiting.
        self.drain();
        Ok(())
    }

    /// Waits out the writes in flight. They check the marks under their actor's stripe lock, so taking each lock once
    /// waits for those already past the check.
    pub(super) fn drain(&self) {
        for lock in &self.locks {
            drop(lock.lock().unwrap_or_else(PoisonError::into_inner));
        }
    }

    pub fn mark_repaired(&self, start: u64, end: u64) -> Result<(), Error> {
        self.remark(|m| m.repaired.add(start, end))
    }

    /// Lifts the range mark once a repair copied every other slot and none was repaired: an actor none of them had a
    /// record of then votes (`volume.tla` `Blank`, #77 / B-58).
    pub fn unmark_repaired(&self, start: u64, end: u64) -> Result<(), Error> {
        self.remark(|m| m.repaired.remove(start, end))
    }

    pub(super) fn check_sealed(&self, actor: &Actor) -> Result<(), Error> {
        if self.marks().sealed.contains(actor.hash) {
            return Err(Error::Sealed);
        }
        Ok(())
    }

    /// Spans as protocol messages.
    pub fn messages(spans: &Spans) -> Vec<pb::HashSpan> {
        spans
            .list()
            .into_iter()
            .map(|(start, end)| pb::HashSpan { start, end })
            .collect()
    }

    /// About how many bytes the slots of `[start, end)` hold (`end` 0 meaning 2⁶⁴), and a hash with about half of them
    /// below it, or 0 when the range is empty or one hash wide. Placement balances ranges on these (#111 / S-03).
    pub fn size(&self, start: u64, end: u64) -> StorageResult<RangeSize> {
        let bytes = self.engine.approximate_size(&span(start, end))?;
        let to = span_end(end);
        let (mut low, mut high) = (u128::from(start), to);
        // Twenty halvings put the middle within a millionth of the span.
        for _ in 0..20 {
            if bytes == 0 || high - low < 2 {
                break;
            }
            let mid = (low + high) / 2;
            if self.engine.approximate_size(&span(start, mid as u64))? * 2 < bytes {
                low = mid;
            } else {
                high = mid;
            }
        }
        let inside = bytes > 0 && high > u128::from(start) && high < to;
        Ok(RangeSize {
            span: Some(Span { start, end }),
            bytes,
            middle: if inside { high as u64 } else { 0 },
            healing: self.healing(start, end)?,
            ..Default::default()
        })
    }

    /// Whether this node holds no complete copy of `[start, end)` (it lost its disk and has not repaired yet, #282), the
    /// span holds a repaired actor that still waits for a claim to vote here, or it is still marked repaired: an actor first written there later starts repaired, so the span heals only once a clean repair lifts
    /// the mark (sweep seed 133, #77 / B-58). Every repaired actor is among the alarm hints until then (`heal`), so
    /// only those are read.
    // ponytail: one claim read per hinted actor in the span; an in-memory count per span if hints grow large.
    fn healing(&self, start: u64, end: u64) -> StorageResult<bool> {
        let marks = self.marks();
        if !marks.held.covers(start, end) || marks.repaired.overlaps(start, end) {
            return Ok(true);
        }
        drop(marks);
        let range = span(start, end);
        let prefixes: Vec<_> = self
            .alarms
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .range(range.start.clone()..)
            .take_while(|p| range.end.as_ref().is_none_or(|end| *p < end))
            .cloned()
            .collect();
        for prefix in prefixes {
            let Some(bytes) = self.engine.get(&[prefix.as_slice(), b"claim"].concat())? else {
                continue;
            };
            let Ok(claim) = pb::ClaimRecord::decode(bytes.as_slice()) else {
                return Ok(true);
            };
            // No claim heals an object of a closed namespace, and none needs to.
            let closed = Actor::parse(&prefix, claim.kind)
                .is_some_and(|a| self.closed_at(&a.namespace, a.kind).is_some());
            if claim.repaired && claim.deleted.is_none() && claim.moved.is_none() && !closed {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
