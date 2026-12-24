//! The oracle for #25 / B-23: what the writer acknowledged, and whether what nodes hold could have come from it.
//!
//! Clients retry every write with its idempotency key until it is acknowledged, so a finished run knows the operation at
//! every sequence. A stream that services also write, as `bedrock-kv` writes namespace records, is learned from its own
//! events instead ([`History::committed`]), and every acknowledgement must agree with them. A follower that fell behind
//! the writer's retained events gets a snapshot instead ([`History::bootstrapped`]): the sequences it skipped stay
//! unknown until acknowledgements name them, and checks at revisions inside the gap are skipped and counted. Copies
//! sampled during the run are checked once the history can explain their revision. The core check
//! is that a copy at revision R holds exactly the stream's state at R, because data and progress commit atomically. Each
//! mismatch is named for the invariant it breaks, using the names in the issue.
//!
//! A soak would outgrow memory keeping everything, so a stream forgets what lies more than [`KEPT`] sequences behind what it
//! knows, apart from each key's newest value. A copy or an answer older than that fails the run rather than go unchecked.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Far more than any copy lags or any retry takes: the API's retry records expire long before this many writes.
pub const KEPT: u64 = 100_000;

pub type Key = Vec<u8>;
pub type Value = Vec<u8>;
/// `(dataset, namespace)`: one writer sequence.
pub type Stream = (String, String);

/// A broken invariant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub invariant: &'static str,
    pub detail: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.invariant, self.detail)
    }
}

fn violation<T>(invariant: &'static str, detail: String) -> Result<T, Violation> {
    Err(Violation { invariant, detail })
}

fn text(bytes: &[u8]) -> String {
    bytes.escape_ascii().to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Operation {
    /// The client's identity for this operation, its idempotency key. `None` until a client's acknowledgement names an
    /// operation the stream's own events delivered first, and for ones no workload client wrote (#77 / B-58).
    id: Option<String>,
    /// Every key it changed: one, or a bulk's many (#76 / B-09c).
    changes: Vec<Change>,
    /// Skipped by a bootstrap and named by no acknowledgement yet: what it changed is unknown.
    unknown: bool,
}

/// Sequences a bootstrap skipped, `from..=through`, `through` being its boundary (#77 / B-58).
struct Gap {
    from: u64,
    through: u64,
    /// The stream's live keys at `through`, until the gap settles.
    snapshot: Option<BTreeMap<Key, Value>>,
    /// Keys whose value at `through` came from the snapshot.
    adopted: Vec<Key>,
}

/// A key and its new value, `None` deleting.
pub type Change = (Key, Option<Value>);

#[derive(Default)]
pub struct History {
    streams: BTreeMap<Stream, BTreeMap<u64, Operation>>,
    sequences: BTreeMap<(Stream, String), u64>,
    /// Each key's values by sequence, `None` when deleted, so a lookup does not depend on how long the run has been.
    versions: BTreeMap<Stream, BTreeMap<Key, BTreeMap<u64, Option<Value>>>>,
    /// The sequence up to which every operation of a stream is known.
    known: BTreeMap<Stream, u64>,
    /// The sequence up to which a stream has been forgotten.
    forgotten: BTreeMap<Stream, u64>,
    /// Keys a client acknowledged a write of.
    written: BTreeMap<Stream, BTreeSet<Key>>,
    gaps: BTreeMap<Stream, Vec<Gap>>,
    /// Checks skipped because their revision fell inside a gap.
    skipped: std::cell::Cell<u64>,
}

impl History {
    /// Records that the writer acknowledged operation `id` at `sequence`. The same answer may arrive more than once.
    pub fn acknowledged(
        &mut self,
        stream: &Stream,
        sequence: u64,
        id: &str,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<(), Violation> {
        let change = (key.to_vec(), value.map(<[u8]>::to_vec));
        self.acknowledged_changes(stream, sequence, id, &[change])
    }

    /// Records that the writer acknowledged operation `id`, which changed every key of `changes`, at `sequence`.
    pub fn acknowledged_changes(
        &mut self,
        stream: &Stream,
        sequence: u64,
        id: &str,
        changes: &[Change],
    ) -> Result<(), Violation> {
        // A forgotten sequence's operation is gone too, so an answer there cannot be told from a reused sequence.
        self.kept(stream, sequence.saturating_sub(1))?;
        let earlier = self.sequences.entry((stream.clone(), id.to_owned()));
        let known = *earlier.or_insert(sequence);
        if known != sequence {
            return violation(
                "RetryProtection",
                format!("{stream:?} applied {id} at both {known} and {sequence}"),
            );
        }
        let written = self.written.entry(stream.clone()).or_default();
        written.extend(changes.iter().map(|(key, _)| key.clone()));
        self.record(stream, sequence, Some(id), changes)
    }

    /// Records the event the stream itself committed at `sequence`, as an exact-cursor follower delivers it (#77 / B-58).
    /// It names no client, so it also learns writes no workload client made, and it must agree with any acknowledgement.
    pub fn committed(
        &mut self,
        stream: &Stream,
        sequence: u64,
        changes: &[Change],
    ) -> Result<(), Violation> {
        self.kept(stream, sequence.saturating_sub(1))?;
        self.record(stream, sequence, None, changes)
    }

    fn record(
        &mut self,
        stream: &Stream,
        sequence: u64,
        id: Option<&str>,
        changes: &[Change],
    ) -> Result<(), Violation> {
        let operations = self.streams.entry(stream.clone()).or_default();
        if operations.get(&sequence).is_some_and(|other| other.unknown) {
            // A bootstrap skipped it; this names it.
            operations.remove(&sequence);
        } else if let Some(other) = operations.get_mut(&sequence) {
            let named = |id: Option<&str>| id.unwrap_or("a committed event").to_owned();
            let renamed = other.id.is_some() && id.is_some() && other.id.as_deref() != id;
            if other.changes != changes || renamed {
                return violation(
                    "NoLostAck",
                    format!(
                        "{stream:?} has both {} and {} at the same sequence {sequence}",
                        named(other.id.as_deref()),
                        named(id)
                    ),
                );
            }
            if other.id.is_none() {
                other.id = id.map(str::to_owned);
            }
            return Ok(());
        }
        operations.insert(
            sequence,
            Operation {
                id: id.map(str::to_owned),
                changes: changes.to_vec(),
                unknown: false,
            },
        );
        let known = self.known.entry(stream.clone()).or_default();
        while operations.contains_key(&(*known + 1)) {
            *known += 1;
        }
        let versions = self.versions.entry(stream.clone()).or_default();
        for (key, value) in changes {
            let key = versions.entry(key.clone()).or_default();
            key.insert(sequence, value.clone());
        }
        self.forget(stream);
        Ok(())
    }

    /// Records a bootstrap at `boundary` that left the stream's live keys `snapshot`, for an exact-cursor follower that fell
    /// behind the writer's retained events (#77 / B-58). The sequences it skipped stay unknown until acknowledgements name
    /// them. Call [`History::settle`] once every client write in flight when it arrived has been acknowledged.
    pub fn bootstrapped(
        &mut self,
        stream: &Stream,
        boundary: u64,
        snapshot: BTreeMap<Key, Value>,
    ) -> Result<(), Violation> {
        let from = self.known.get(stream).copied().unwrap_or(0) + 1;
        self.kept(stream, from.saturating_sub(1))?;
        let operations = self.streams.entry(stream.clone()).or_default();
        for sequence in from..=boundary {
            operations.entry(sequence).or_insert(Operation {
                id: None,
                changes: Vec::new(),
                unknown: true,
            });
        }
        let known = self.known.entry(stream.clone()).or_default();
        while operations.contains_key(&(*known + 1)) {
            *known += 1;
        }
        self.gaps.entry(stream.clone()).or_default().push(Gap {
            from,
            through: boundary,
            snapshot: Some(snapshot),
            adopted: Vec::new(),
        });
        Ok(())
    }

    /// Settles `stream`'s gaps: every client write that could fall inside one has been acknowledged, so what is still
    /// unknown no client wrote. A key a client wrote must hold at the boundary what the snapshot says, or an
    /// acknowledgement was lost; any other key takes the snapshot's value there.
    pub fn settle(&mut self, stream: &Stream) -> Result<(), Violation> {
        let Some(gaps) = self.gaps.get_mut(stream) else {
            return Ok(());
        };
        let mut unsettled = Vec::new();
        for (n, gap) in gaps.iter_mut().enumerate() {
            if let Some(snapshot) = gap.snapshot.take() {
                unsettled.push((n, gap.through, snapshot));
            }
        }
        for (n, through, snapshot) in unsettled {
            let empty = BTreeSet::new();
            let written = self.written.get(stream).unwrap_or(&empty);
            let mut keys: BTreeSet<Key> = snapshot.keys().cloned().collect();
            keys.extend(
                self.versions
                    .get(stream)
                    .into_iter()
                    .flat_map(|v| v.keys().cloned()),
            );
            let mut adopted = Vec::new();
            for key in keys {
                let held = snapshot.get(&key).map(Vec::as_slice);
                if self.value_at(stream, through, &key) == held {
                    continue;
                }
                if written.contains(&key) {
                    return violation(
                        "NoLostAck",
                        format!(
                            "{stream:?} key {} bootstrapped at {through} as {:?}, not as acknowledged",
                            text(&key),
                            held.map(text)
                        ),
                    );
                }
                adopted.push((key, held.map(<[u8]>::to_vec)));
            }
            let versions = self.versions.entry(stream.clone()).or_default();
            for (key, value) in &adopted {
                versions
                    .entry(key.clone())
                    .or_default()
                    .insert(through, value.clone());
            }
            self.gaps.get_mut(stream).unwrap()[n].adopted =
                adopted.into_iter().map(|(key, _)| key).collect();
        }
        Ok(())
    }

    /// Whether `revision` of `stream` falls inside a bootstrap's gap where the state is not known: a sequence of the gap at
    /// or below it is still unknown, or already forgotten, so it may have been. Counts the check it skips.
    pub fn blind(&self, stream: &Stream, revision: u64) -> bool {
        let operations = self.streams.get(stream);
        let forgotten = self.forgotten.get(stream).copied().unwrap_or(0);
        let blind = self.gaps.get(stream).is_some_and(|gaps| {
            gaps.iter().any(|g| {
                g.from <= revision
                    && revision < g.through
                    && (g.from <= forgotten
                        || operations
                            .is_some_and(|o| o.range(g.from..=revision).any(|(_, o)| o.unknown)))
            })
        });
        self.skipped.set(self.skipped.get() + u64::from(blind));
        blind
    }

    /// How many checks fell inside a gap.
    pub fn skipped(&self) -> u64 {
        self.skipped.get()
    }

    /// Forgets what lies more than [`KEPT`] behind what `stream` knows. An unacknowledged sequence stops `known`, so nothing
    /// a client may still be retrying is forgotten.
    fn forget(&mut self, stream: &Stream) {
        let known = self.known_through(stream);
        let forgotten = self.forgotten.entry(stream.clone()).or_default();
        while *forgotten + KEPT < known {
            *forgotten += 1;
            let sequence = *forgotten;
            let operations = self.streams.get_mut(stream).expect("it was just written");
            let operation = operations.remove(&sequence).expect("it is below known");
            if let Some(id) = operation.id {
                self.sequences.remove(&(stream.clone(), id));
            }
            let versions = self.versions.get_mut(stream).expect("it was just written");
            let mut changed: Vec<Key> = operation.changes.into_iter().map(|(key, _)| key).collect();
            let gaps = self.gaps.get_mut(stream);
            let passed: Vec<Gap> = match gaps {
                Some(gaps) => {
                    let (passed, kept) = std::mem::take(gaps)
                        .into_iter()
                        .partition(|gap| gap.through == sequence);
                    *gaps = kept;
                    passed
                }
                None => Vec::new(),
            };
            changed.extend(passed.into_iter().flat_map(|gap| gap.adopted));
            for key in changed {
                let tombstoned = match versions.get_mut(&key) {
                    Some(key_versions) => {
                        *key_versions = key_versions.split_off(&sequence);
                        key_versions.len() == 1
                            && key_versions.values().next().is_some_and(Option::is_none)
                    }
                    None => false,
                };
                // A forgotten delete keeps its key in `written`, so a bootstrap that brings the key back still
                // fails `NoLostAck` in `settle` instead of being adopted.
                if tombstoned {
                    versions.remove(&key);
                }
            }
        }
    }

    /// Fails on a revision the history no longer holds: not a bug found, but a run it can no longer check.
    fn kept(&self, stream: &Stream, revision: u64) -> Result<(), Violation> {
        let forgotten = self.forgotten.get(stream).copied().unwrap_or(0);
        if revision < forgotten {
            return violation(
                "HistoryKept",
                format!("{stream:?} reached back to {revision}, below {forgotten}"),
            );
        }
        Ok(())
    }

    /// The highest acknowledged sequence of `stream`.
    pub fn head(&self, stream: &Stream) -> u64 {
        self.streams
            .get(stream)
            .and_then(|operations| operations.keys().next_back().copied())
            .unwrap_or(0)
    }

    /// The sequence up to which every operation of `stream` is known: a copy at or below it can be checked. An unsettled
    /// gap may still hide client writes, so it stops there.
    pub fn known_through(&self, stream: &Stream) -> u64 {
        let known = self.known.get(stream).copied().unwrap_or(0);
        let unsettled = self.gaps.get(stream).into_iter().flatten();
        unsettled
            .filter(|gap| gap.snapshot.is_some())
            .map(|gap| gap.from - 1)
            .fold(known, u64::min)
    }

    pub fn streams(&self) -> impl Iterator<Item = &Stream> {
        self.streams.keys()
    }

    /// Every sequence up to each head was acknowledged. Call once no write is outstanding.
    pub fn gap_free(&self) -> Result<(), Violation> {
        for stream in self.streams.keys() {
            let head = self.head(stream);
            let known = self.known_through(stream);
            if known < head {
                let missing = known + 1;
                return violation(
                    "GapFreeApply",
                    format!("{stream:?} has no operation at {missing} below head {head}"),
                );
            }
        }
        Ok(())
    }

    /// The writer's durable head can only be at or above everything it acknowledged.
    pub fn check_head(&self, stream: &Stream, durable: u64) -> Result<(), Violation> {
        let head = self.head(stream);
        if durable < head {
            return violation(
                "NoLostAck",
                format!("{stream:?} acknowledged {head} but holds only {durable}"),
            );
        }
        Ok(())
    }

    /// The values of the keys of `stream` that `selected` accepts, after `revision`.
    pub fn state_at(
        &self,
        stream: &Stream,
        revision: u64,
        selected: impl Fn(&[u8]) -> bool,
    ) -> BTreeMap<Key, Value> {
        let keys = self.versions.get(stream).into_iter().flatten();
        keys.filter(|(key, _)| selected(key))
            .filter_map(|(key, versions)| {
                let (_, value) = versions.range(..=revision).next_back()?;
                Some((key.clone(), value.clone()?))
            })
            .collect()
    }

    fn versions(&self, stream: &Stream, key: &[u8]) -> Option<&BTreeMap<u64, Option<Value>>> {
        self.versions.get(stream)?.get(key)
    }

    /// `held` is a copy of the keys of `stream` that `selected` accepts, at applied `revision`.
    pub fn check_copy(
        &self,
        stream: &Stream,
        revision: u64,
        selected: impl Fn(&[u8]) -> bool,
        held: &BTreeMap<Key, Value>,
    ) -> Result<(), Violation> {
        self.kept(stream, revision)?;
        if self.blind(stream, revision) {
            return Ok(());
        }
        let head = self.head(stream);
        if revision > head {
            return violation(
                "NoLostAck",
                format!("{stream:?} is applied at {revision}, past the writer's head {head}"),
            );
        }
        let expected = self.state_at(stream, revision, selected);
        let keys: BTreeSet<&Key> = expected.keys().chain(held.keys()).collect();
        for key in keys {
            self.check_key(stream, revision, key, expected.get(key), held.get(key))?;
        }
        Ok(())
    }

    /// A read at or above a minimum revision: `observed` came from a copy applied at `revision`, and that revision proves
    /// both values and absence.
    pub fn check_read(
        &self,
        stream: &Stream,
        min_revision: u64,
        revision: u64,
        key: &[u8],
        observed: Option<&[u8]>,
    ) -> Result<(), Violation> {
        if revision < min_revision {
            return violation(
                "MinRevisionReads",
                format!("{stream:?} served at {revision}, below the minimum {min_revision}"),
            );
        }
        self.kept(stream, revision)?;
        if self.blind(stream, revision) {
            return Ok(());
        }
        let expected = self.value_at(stream, revision, key);
        if observed != expected {
            return violation(
                "MinRevisionReads",
                format!(
                    "{stream:?} key {} at {revision} read {:?}, expected {:?}",
                    text(key),
                    observed.map(text),
                    expected.map(text)
                ),
            );
        }
        Ok(())
    }

    /// What `key` of `stream` held after `revision`.
    pub fn value_at(&self, stream: &Stream, revision: u64, key: &[u8]) -> Option<&[u8]> {
        let versions = self.versions(stream, key)?;
        versions.range(..=revision).next_back()?.1.as_deref()
    }

    /// Whether `key` held `observed` after some revision from `from` through `through`: what an answer that names no
    /// revision of its own, at least `from` and served before any write past `through` could commit, is checked against.
    pub fn held_between(
        &self,
        stream: &Stream,
        from: u64,
        through: u64,
        key: &[u8],
        observed: Option<&[u8]>,
    ) -> bool {
        if self.blind(stream, from) {
            return true;
        }
        let last = self.known_through(stream).min(through);
        let later = last > from
            && self.versions(stream, key).is_some_and(|versions| {
                versions
                    .range(from + 1..=last)
                    .any(|(_, value)| value.as_deref() == observed)
            });
        self.value_at(stream, from, key) == observed || later
    }

    /// One page of a listing served from a single snapshot at `revision`: the keys after `after` that start with
    /// `prefix`, at most `limit` of them in order, and `complete` exactly when no key follows the page.
    #[allow(clippy::too_many_arguments)]
    pub fn check_page(
        &self,
        stream: &Stream,
        min_revision: u64,
        revision: u64,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
        listed: &[Key],
        complete: bool,
    ) -> Result<(), Violation> {
        if revision < min_revision {
            return violation(
                "MinRevisionReads",
                format!("{stream:?} listed at {revision}, below the minimum {min_revision}"),
            );
        }
        self.kept(stream, revision)?;
        if self.blind(stream, revision) {
            return Ok(());
        }
        let state = self.state_at(stream, revision, |key| {
            key.starts_with(prefix) && after.is_none_or(|after| key > after)
        });
        let expected: Vec<&Key> = state.keys().take(limit).collect();
        let shown: Vec<&Key> = listed.iter().collect();
        if shown != expected || complete != (state.len() <= limit) {
            let names = |keys: &[&Key]| keys.iter().map(|k| text(k)).collect::<Vec<_>>();
            return violation(
                "MinRevisionReads",
                format!(
                    "{stream:?} listed {:?} (complete {complete}) at {revision}, expected {:?} of {}",
                    names(&shown),
                    names(&expected),
                    state.len()
                ),
            );
        }
        Ok(())
    }

    /// Forgets `stream` whole, once nothing can read it again: a deleted customer-KV namespace (#77 / B-58).
    pub fn retire(&mut self, stream: &Stream) {
        self.streams.remove(stream);
        self.sequences.retain(|(s, _), _| s != stream);
        self.versions.remove(stream);
        self.known.remove(stream);
        self.forgotten.remove(stream);
        self.written.remove(stream);
        self.gaps.remove(stream);
    }

    /// A CDN path row served at `revision` (#85 / B-59): its artifact's ref key `reference` exists there too. Ref keys
    /// commit before rows and are deleted after them, so a visible row's artifact is always retained.
    pub fn check_row_retained(
        &self,
        stream: &Stream,
        revision: u64,
        path: &[u8],
        reference: &[u8],
    ) -> Result<(), Violation> {
        self.kept(stream, revision)?;
        if self.blind(stream, revision) {
            return Ok(());
        }
        if self.value_at(stream, revision, path).is_some()
            && self.value_at(stream, revision, reference).is_none()
        {
            return violation(
                "RetainedWhileVisible",
                format!(
                    "{stream:?} row {} at {revision} has no ref key {}",
                    text(path),
                    text(reference)
                ),
            );
        }
        Ok(())
    }

    fn check_key(
        &self,
        stream: &Stream,
        revision: u64,
        key: &[u8],
        expected: Option<&Value>,
        held: Option<&Value>,
    ) -> Result<(), Violation> {
        let at = || format!("{stream:?} key {} at revision {revision}", text(key));
        let from_later = |value: &Value| {
            self.versions(stream, key).is_some_and(|versions| {
                versions
                    .range(revision + 1..)
                    .any(|(_, later)| later.as_ref() == Some(value))
            })
        };
        match (expected, held) {
            (Some(expected), Some(held)) if expected == held => Ok(()),
            (None, None) => Ok(()),
            (Some(expected), None) => violation(
                "GapFreeApply",
                format!("{} is missing {}", at(), text(expected)),
            ),
            // Newer data than its progress covers: the two did not commit together.
            (_, Some(held)) if from_later(held) => violation(
                "GapFreeApply",
                format!("{} holds {} from a later revision", at(), text(held)),
            ),
            (None, Some(held)) => violation(
                "NoResurrection",
                format!("{} holds {} but should be absent", at(), text(held)),
            ),
            (Some(expected), Some(held)) => violation(
                "NoStaleOverwrite",
                format!("{} holds {}, not {}", at(), text(held), text(expected)),
            ),
        }
    }
}

/// An artifact retrieved by SHA-256, or held by an owner of its range once faults stop, while a live deployment references
/// it (#85 / B-59): exactly the bytes published under `name`, never missing.
pub fn check_artifact(
    name: &str,
    published: &[u8],
    observed: Option<&[u8]>,
) -> Result<(), Violation> {
    match observed {
        None => violation("Retained", format!("referenced artifact {name} is missing")),
        Some(observed) if observed != published => violation(
            "ArtifactIntact",
            format!(
                "artifact {name} came back as {} bytes, not the {} published",
                observed.len(),
                published.len()
            ),
        ),
        Some(_) => Ok(()),
    }
}

/// A CDN path row read at or after its deployment's publish (`expected` its row) or release (`None`) (#85 / B-59).
pub fn check_served(
    key: &[u8],
    expected: Option<&[u8]>,
    observed: Option<&[u8]>,
) -> Result<(), Violation> {
    if expected == observed {
        return Ok(());
    }
    let invariant = if expected.is_some() {
        "Published"
    } else {
        "Released"
    };
    violation(
        invariant,
        format!(
            "row {} read {:?}, expected {:?}",
            text(key),
            observed.map(text),
            expected.map(text)
        ),
    )
}

/// An answer about a deployment (#101 / B-60): a public response or a control step's result, which must be exactly one of
/// `expected`, the `(status, body)` each deployment that could be answering gives.
pub fn check_deployment(
    invariant: &'static str,
    what: &str,
    expected: &[(u16, Vec<u8>)],
    observed: (u16, &[u8]),
) -> Result<(), Violation> {
    if expected
        .iter()
        .any(|(status, body)| *status == observed.0 && body == observed.1)
    {
        return Ok(());
    }
    let shown = |body: &[u8]| text(&body[..body.len().min(64)]);
    let latest: Vec<_> = expected
        .iter()
        .rev()
        .take(4)
        .map(|(status, body)| (status, shown(body)))
        .collect();
    violation(
        invariant,
        format!(
            "{what} answered {} {:?} ({} bytes), none of {} expected such as {latest:?}",
            observed.0,
            shown(observed.1),
            observed.1.len(),
            expected.len()
        ),
    )
}

/// `(start, end)`, `end` 0 meaning 2⁶⁴.
pub type Range = (u64, u64);

pub fn within((start, end): Range, hash: u64) -> bool {
    hash >= start && (end == 0 || hash < end)
}

/// A range owner's state, mirroring the placement directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerState {
    Populating,
    Ready,
    Leaving,
}

/// One dataset's placement directory at one moment: each range with its owners.
pub type Placement = Vec<(Range, Vec<(String, OwnerState)>)>;

/// Ranges must tile the whole hash space without gaps or overlaps.
pub fn check_coverage(placement: &Placement) -> Result<(), Violation> {
    let mut next = Some(0);
    for ((start, end), _) in placement {
        if next != Some(*start) {
            return violation(
                "DirectoryCoverage",
                format!("a range starts at {start:x}, expected {next:x?}"),
            );
        }
        next = (*end != 0).then_some(*end);
    }
    if !placement.is_empty() && next.is_some() {
        return violation(
            "DirectoryCoverage",
            format!("ranges stop at {next:x?} before the end of the hash space"),
        );
    }
    Ok(())
}

/// The owners of the range holding `hash`, found by binary search: `placement` is sorted by start, as the harnesses build
/// it from the directory. A scan made every directory write cost the square of the range count (#66 / B-61).
fn owners_at(placement: &Placement, hash: u64) -> impl Iterator<Item = &(String, OwnerState)> {
    let after = placement.partition_point(|(range, _)| range.0 <= hash);
    placement[..after]
        .last()
        .filter(|(range, _)| within(*range, hash))
        .into_iter()
        .flat_map(|(_, owners)| owners)
}

/// A range that had a healthy ready owner keeps a serving one: a `Ready` owner, or a `Leaving` one still holding the
/// data until its replacements are ready. `healthy` lists the members still able to hold it, because losing the only
/// copy to a crash is not a handoff.
pub fn check_handoff(
    before: &Placement,
    after: &Placement,
    healthy: &BTreeSet<String>,
) -> Result<(), Violation> {
    check_handoff_by(before, after, |owner| {
        if healthy.contains(owner) {
            Vec::new()
        } else {
            vec![(0, 0)]
        }
    })
}

/// The exclusive end of `range` as a number, 2⁶⁴ for 0.
fn end(range: Range) -> u128 {
    if range.1 == 0 {
        1 << 64
    } else {
        u128::from(range.1)
    }
}

/// [`check_handoff`] where `quarantined(owner)` lists the ranges where the owner's copy is unhealthy, `(0, 0)` for all of
/// it: an owner quarantined in part still holds the rest of its ranges (#103 / B-62), so each range is checked piece by
/// piece between quarantine boundaries.
pub fn check_handoff_by(
    before: &Placement,
    after: &Placement,
    quarantined: impl Fn(&str) -> Vec<Range>,
) -> Result<(), Violation> {
    for (range, owners) in before {
        let sick: Vec<(&String, Vec<Range>)> = owners
            .iter()
            .filter(|(_, state)| *state == OwnerState::Ready)
            .map(|(owner, _)| (owner, quarantined(owner)))
            .collect();
        let (start, stop) = (u128::from(range.0), end(*range));
        let mut cuts: Vec<u128> = sick
            .iter()
            .flat_map(|(_, spans)| spans.iter().flat_map(|s| [u128::from(s.0), end(*s)]))
            .filter(|cut| start < *cut && *cut < stop)
            .chain([start, stop])
            .collect();
        cuts.sort_unstable();
        cuts.dedup();
        for piece in cuts.windows(2) {
            let (from, to) = (piece[0], piece[1]);
            let healthy = sick
                .iter()
                .any(|(_, spans)| !spans.iter().any(|s| u128::from(s.0) < to && from < end(*s)));
            if healthy && !serving(after, (from as u64, to as u64)) {
                return violation(
                    "NoDropBeforeReady",
                    format!("range {range:x?} went from {owners:?} to {after:?}"),
                );
            }
        }
    }
    Ok(())
}

/// Every hash of `range` has an owner in `placement` that is not `Populating`.
fn serving(placement: &Placement, range: Range) -> bool {
    owners_at(placement, range.0).any(|(_, state)| *state != OwnerState::Populating)
        && placement[placement.partition_point(|(later, _)| later.0 < range.0)..]
            .iter()
            .take_while(|(later, _)| range.1 == 0 || later.0 < range.1)
            .all(|(_, owners)| {
                owners
                    .iter()
                    .any(|(_, state)| *state != OwnerState::Populating)
            })
}

/// `node` stores data only in ranges it owns or is leaving.
pub fn check_held(
    placement: &Placement,
    node: &str,
    hashes: impl IntoIterator<Item = u64>,
) -> Result<(), Violation> {
    for hash in hashes {
        if !owners_at(placement, hash).any(|(owner, _)| owner == node) {
            return violation(
                "OwnedOrLeaving",
                format!("{node} holds hash {hash:x} outside its ranges"),
            );
        }
    }
    Ok(())
}

/// A member already unhealthy at `before` must not gain ranges by `after`.
pub fn check_routing(
    before: &Placement,
    after: &Placement,
    unhealthy: &BTreeSet<String>,
) -> Result<(), Violation> {
    for (range, owners) in after {
        for (owner, _) in owners {
            let held = owners_at(before, range.0).any(|(earlier, _)| earlier == owner)
                && before[before.partition_point(|(earlier, _)| earlier.0 < range.0)..]
                    .iter()
                    .take_while(|(earlier, _)| range.1 == 0 || earlier.0 < range.1)
                    .all(|(_, owners)| owners.iter().any(|(earlier, _)| earlier == owner));
            if unhealthy.contains(owner) && !held {
                return violation(
                    "NoUnhealthyRouting",
                    format!("unhealthy {owner} gained range {range:x?}"),
                );
            }
        }
    }
    Ok(())
}
