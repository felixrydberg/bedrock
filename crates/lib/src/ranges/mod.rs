//! Shared hash spans, range sizing and served-load tracking.

pub mod load;

pub use load::{APPEND_BYTES, Load};

use std::collections::BTreeMap;

use crate::placement::span_end;
use crate::storage::{ErrorContext, KeyRange, StorageEngine, StorageError, StorageResult};
use crate::volume as pb;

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

    pub fn encode(&self) -> Vec<u8> {
        self.entries()
            .into_iter()
            .flat_map(|(s, e, g)| [s.to_be_bytes(), e.to_be_bytes(), g.to_be_bytes()].concat())
            .collect()
    }

    pub fn decode(bytes: &[u8], engine: &'static str) -> StorageResult<Self> {
        let (triples, rest) = bytes.as_chunks::<24>();
        if !rest.is_empty() {
            return Err(StorageError::Corruption(ErrorContext {
                engine,
                instance: engine.into(),
                file: None,
                partition: None,
                detail: "a range mark is not whole spans".into(),
            }));
        }
        let mut spans = Spans::default();
        for triple in triples {
            let word = |i: usize| u64::from_be_bytes(triple[i * 8..i * 8 + 8].try_into().unwrap());
            if word(1) != 0 && word(1) <= word(0) {
                return Err(StorageError::Corruption(ErrorContext {
                    engine,
                    instance: engine.into(),
                    file: None,
                    partition: None,
                    detail: "a range mark holds an empty span".into(),
                }));
            }
            spans.add_generation(word(0), word(1), word(2));
        }
        Ok(spans)
    }
}

pub fn spans_of(kept: &[(u64, u64, u64)]) -> Spans {
    let mut spans = Spans::default();
    for (start, end, generation) in kept {
        spans.add_generation(*start, *end, *generation);
    }
    spans
}

/// The parts of `held` inside `inside` with the same generation.
pub fn kept_of(held: &Spans, inside: &Spans) -> Spans {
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

/// Spans as protocol messages.
pub fn hash_spans(spans: &Spans) -> Vec<pb::HashSpan> {
    spans
        .list()
        .into_iter()
        .map(|(start, end)| pb::HashSpan { start, end })
        .collect()
}

/// Estimates bytes in `[start, end)` (`end` 0 meaning 2⁶⁴) and a split hash near the midpoint, or 0 when empty or one hash wide.
pub fn bisect_range_size(
    engine: &dyn StorageEngine,
    key_range: impl Fn(u64, u64) -> KeyRange,
    start: u64,
    end: u64,
) -> StorageResult<(u64, u64)> {
    let bytes = engine.approximate_size(&key_range(start, end))?;
    let to = span_end(end);
    let (mut low, mut high) = (u128::from(start), to);
    // Twenty halvings put the middle within a millionth of the span.
    for _ in 0..20 {
        if bytes == 0 || high - low < 2 {
            break;
        }
        let mid = (low + high) / 2;
        if engine.approximate_size(&key_range(start, mid as u64))? * 2 < bytes {
            low = mid;
        } else {
            high = mid;
        }
    }
    let inside = bytes > 0 && high > u128::from(start) && high < to;
    Ok((bytes, if inside { high as u64 } else { 0 }))
}
