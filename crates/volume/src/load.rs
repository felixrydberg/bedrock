//! Served load per range, for placement to balance on (#127 / S-19, `statefull/v2.md` §11).
//!
//! A node counts the appends, reads and scans it serves in [`LOAD_BUCKETS`] equal hash sub-buckets of each range it
//! holds, and at every measure folds the counts into a smoothed load, halving the old one. Placement cuts ranges only at
//! sub-bucket edges, so a hot actor is narrowed 64 times per split. When the ranges change, the new ones take the old
//! loads they overlap, so a split range keeps its load; until a new range has measured its own spread for [`SETTLE`]
//! measures it publishes only its total, which placement moves whole but never cuts.
//!
//! Counts stay in memory: a restarted node learns its loads again within a few measures.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use bedrock_lib::placement::{LOAD_BUCKETS, sub_bucket};

/// What one served append costs per 4 KiB written, on top of one for the request; a read or scan costs one.
// ponytail: one blended cost; weigh reads and bytes apart if measurements show either dominates a node.
pub const APPEND_BYTES: u64 = 4096;
/// Measures a new range waits before publishing its sub-buckets: by then its own counts outweigh the spread it inherited
/// seven to one.
const SETTLE: u32 = 3;

#[derive(Clone)]
struct Range {
    end: u128,
    counts: [u64; LOAD_BUCKETS],
    smoothed: [f64; LOAD_BUCKETS],
    age: u32,
}

#[derive(Default)]
pub struct Load {
    /// Held ranges by start, as of the last measure.
    ranges: Mutex<BTreeMap<u64, Range>>,
}

/// The sub-bucket of `[start, end)` holding `hash`, between the edges placement cuts at.
fn bucket(start: u64, end: u128, hash: u64) -> usize {
    let span = end - u128::from(start);
    let mut i = (u128::from(hash - start) * LOAD_BUCKETS as u128 / span) as usize;
    while i + 1 < LOAD_BUCKETS && edge(start, end, i + 1) <= u128::from(hash) {
        i += 1;
    }
    i
}

fn edge(start: u64, end: u128, i: usize) -> u128 {
    sub_bucket(u128::from(start), end, i)
}

impl Load {
    /// Counts `cost` served for the actor at `hash`, if it lies in a range held at the last measure.
    pub fn record(&self, hash: u64, cost: u64) {
        let mut ranges = self.ranges.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((&start, range)) = ranges.range_mut(..=hash).next_back()
            && u128::from(hash) < range.end
        {
            range.counts[bucket(start, range.end, hash)] += cost;
        }
    }

    /// Ends a measure over the ranges now `held` (`(start, end)`, `end` 0 meaning 2⁶⁴, in order) and returns each one's
    /// smoothed sub-bucket loads to publish: all of them, or only their total while the range is new.
    pub fn measure(&self, held: &[(u64, u64)]) -> Vec<Vec<u64>> {
        let mut ranges = self.ranges.lock().unwrap_or_else(PoisonError::into_inner);
        for range in ranges.values_mut() {
            for (smoothed, count) in range.smoothed.iter_mut().zip(&mut range.counts) {
                *smoothed = *smoothed / 2.0 + *count as f64 / 2.0;
                *count = 0;
            }
            range.age += 1;
        }
        let old = std::mem::take(&mut *ranges);
        *ranges = held
            .iter()
            .map(|&(start, end)| {
                let end = if end == 0 { 1 << 64 } else { u128::from(end) };
                match old.get(&start) {
                    Some(range) if range.end == end => (start, range.clone()),
                    _ => {
                        let mut smoothed = [0.0; LOAD_BUCKETS];
                        for (i, value) in smoothed.iter_mut().enumerate() {
                            *value = inherited(&old, edge(start, end, i), edge(start, end, i + 1));
                        }
                        let range = Range {
                            end,
                            counts: [0; LOAD_BUCKETS],
                            smoothed,
                            age: 0,
                        };
                        (start, range)
                    }
                }
            })
            .collect();
        ranges
            .values()
            .map(|range| {
                if range.age >= SETTLE {
                    range.smoothed.iter().map(|l| l.round() as u64).collect()
                } else {
                    // Summed before rounding, so a load inherited thinly across sub-buckets is not lost.
                    vec![range.smoothed.iter().sum::<f64>().round() as u64]
                }
            })
            .collect()
    }
}

/// The smoothed load of the old ranges in `[from, to)`, spread evenly inside each sub-bucket.
fn inherited(ranges: &BTreeMap<u64, Range>, from: u128, to: u128) -> f64 {
    let mut load = 0.0;
    if to <= from {
        return load;
    }
    let below = u64::try_from(to - 1).expect("a hash");
    for (&start, range) in ranges
        .range(..=below)
        .rev()
        .take_while(|(_, r)| r.end > from)
    {
        for (i, value) in range.smoothed.iter().enumerate() {
            let (low, high) = (edge(start, range.end, i), edge(start, range.end, i + 1));
            let overlap = high.min(to).saturating_sub(low.max(from));
            if overlap > 0 {
                load += value * overlap as f64 / (high - low) as f64;
            }
        }
    }
    load
}

#[cfg(test)]
#[path = "../tests/unit/load.rs"]
mod tests;
