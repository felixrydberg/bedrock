# Appointed writer per namespace group (#105 / B-64)

`appointed_writer.tla` checks one writer group whose log has no election of its own: a small root log appoints its
sequencer. The root is the B-09b Raft group ([`raft_writer.tla`](raft_writer.md)); the model abstracts it into one
linearizable record with compare-and-swap, as `raft_writer.tla` abstracts raft-rs into one chosen log. Groups are
independent once the root has appointed them, so one group is enough.

The design is the same shape as the volume's appointed actor writer ([`volume.md`](volume.md), S-02 / S-02b): a
fence term on every replica, a recovery round over a majority, then a no-op in the new term. The difference is who
hands out terms. A volume claimant reserves its own epoch at a slot quorum; here the root appoints, because the root
must also own the namespace-to-group assignment and any move between groups.

## Protocol

- **Controller.** The root records, per group, its replicas, its sequencer and its term, and the
  namespace-to-group assignment. Only root log entries change them.
- **Seal.** To fail over, the controller seals the group's replicas at term `T = root term + 1`. A seal raises the
  replica's fence to `T` and reports where its log ends. Two failover attempts may seal for the same `T` at once.
- **Appoint.** Once a majority answered for `T`, the controller appoints one of the most up-to-date answers (last
  entry term first, then length) with a compare-and-swap on the root: it succeeds only while the root is still at
  `T - 1`. The new sequencer starts from the log it reported. A seal majority meets every commit majority, so that log
  holds every committed entry.
- **Append.** Only an appointed sequencer appends. A replica accepts an append only at or above its fence and raises
  its fence to it. An append that is a prefix of the replica's log changes nothing (a late message never truncates);
  any other append replaces the log from the first difference, as Raft does. The answer is the matched length.
- **Commit.** The commit point moves to the highest position a majority matched, only when that position holds an
  entry of the sequencer's own term. A new term's first entry is a no-op (Raft's rule against its Figure 8).
- **Reads** of the latest state wait until the sequencer committed an entry of its own term, take the commit point,
  then check with a majority that its fence still equals the sequencer's term.
- **Fencing.** The B-11 publisher fence is the appointed term: opening a namespace database is refused below the
  highest term that opened it, opening fences earlier handles, a fenced handle cannot flush, and the represented
  position never moves backwards.
- **Failure detection** is per node, from real traffic (B-13), not per group. A group has no timers, heartbeats or
  elections. No membership epoch is added; writer fencing stays separate from membership.

### Replica-set changes

The root holds each group's configuration as an old and a new replica set, equal when stable. A change goes through
the root like a failover:

- **Start.** From a stable set C, the controller seals a majority of C and appoints at the next term with the new set
  C'. The root is now joint (C, C'). No second change starts while it is joint.
- **Failover while joint** seals a majority of both C and C'. Entries committed before the change are on a C majority
  and entries committed since are on a C' majority, so the new sequencer finds both.
- **Commits and reads** count a majority of the sequencer's new set. Every later appointment seals a majority of it,
  so the read check still holds.
- **Complete.** The sequencer drops C on the root (a compare-and-swap at its term) only once it committed an entry of
  its own term on a C' majority; that entry's prefix puts every earlier commit on C'.
- New replicas start empty and catch up through ordinary appends.

This is joint consensus with the controller holding the configuration; Raft's single-server shortcut is not needed.

A deposed sequencer is never told: it keeps appending, counting answers and publishing until its own replicas and the
publisher fence refuse it.

## Invariants

| Invariant | Checks |
|---|---|
| `OneSequencer` | The root's compare-and-swap appoints one sequencer per term |
| `Agreement` | Two committed entries at one position are the same entry |
| `CommittedKept` | Every committed entry stays on a majority of the root's old or new replica set |
| `SequencerComplete` | The root's current sequencer holds every committed entry |
| `FreshRead` | A completed read reflects everything committed before it began |
| `NoRegression` | No sequencer, stale or current, publishes an older state, and the publisher term never falls (action property) |
| `NoLaterRead` | Reachability only: a read completes in a later term after a commit there, so the checks above are not vacuous |

## Deliberate bugs

| Bug | What it breaks | Caught by |
|---|---|---|
| `minority` | appoints without a seal majority | `SequencerComplete` |
| `any` | appoints a replica that is not among the most up to date | `SequencerComplete` |
| `old-term` | counts a previous-term entry as committed by majority | `CommittedKept` |
| `unfenced-append` | a replica accepts an append below its fence (a stale sequencer) | `CommittedKept` |
| `truncate` | a late, shorter append truncates the log | `CommittedKept` |
| `unconfirmed` | serves a latest read without the majority term check | `FreshRead` |
| `unfenced` | a fenced publisher handle still flushes | `NoRegression` |
| `reach` | none: `NoLaterRead` must be violated | `NoLaterRead` |
| `old-only` (members config) | while joint, a failover seals only the old set's majority | `SequencerComplete` |
| `new-only` (members config) | while joint, a failover seals only the new set's majority | `SequencerComplete` |
| `early-complete` (members config) | drops the old set before an own-term commit on the new set | `CommittedKept` |

## Configs

All use logs of up to two entries.

| Config | Replicas | Terms | Use |
|---|---|---|---|
| `appointed_writer.cfg` | 3, fixed | 4 | the first eight bugs; `old-term` needs four terms (the Figure 8 trace). Full pass is nightly only |
| `appointed_writer-small.cfg` | 3, fixed | 3 | the pass `scripts/tlc.sh` runs by default |
| `appointed_writer-members.cfg` | {n1, n2, n3} changing to {n2, n3, n4} | 3 | replica-set changes and their three bugs. Full pass is nightly only |

## Checks run

Run on 2026-12-13 with TLC 2026.11.06 on Java 24, 2 workers, `-Xmx4g`. The cap was lowered from 4 to 2 workers
after two TLC runs died.

| Check | Result |
| --- | --- |
| `appointed_writer-small` | pass: 19,717,236 distinct states (177,398,241 generated), depth 36, 17 minutes |
| the eight bugs on `appointed_writer` | each breaks its invariant; `old-term` needs the most, 6,024,217 distinct states, in a 21-state Figure 8 trace |
| the three bugs on `appointed_writer-members` | each breaks its invariant, within 353,014 distinct states |
| `appointed_writer-members` | no violation in 2 hours: 177,734,924 distinct states, depth 23, 69.7M still queued. Did not finish |
| `appointed_writer` | not run to completion locally |

`scripts/tlc.sh` therefore skips the full passes of `appointed_writer` and `appointed_writer-members` by default.
Their bugs still run. `scripts/tlc.sh appointed_writer` and `scripts/tlc.sh appointed_writer-members` run them for
nightly checks.

## Limits

The model does not check the root itself (`raft_writer.tla` and `raft_members.tla` do), moving a namespace between groups (the separate handoff design in `future-development.md`), liveness or failure
detection, fsync of replica logs (accepted appends are durable; `raft_writer.tla` checks the buffered-versus-fsynced
boundary and B-65 owns the shared log store), retries and revisions (`raft_writer.tla`), or truncation. Entries carry
only their term: with one sequencer per term, position and term name one entry.

## Decision: appointed sequencers or N Raft groups

Status: decided 2026-12-13. Appointed sequencers are the design for more than one writer group; none of it is built
now.

The issue compares against N openraft groups. Bedrock's Raft is raft-rs 0.7 (`raft = "=0.7.0"`, B-09b), so the
comparison below is against N raft-rs groups; openraft would change the library column, not the conclusion.

What the write API orders has also changed since the draft: customer-KV namespace writers are now kv actors on
`bedrock-volume` (S-18 / #126, closed), and those already use appointed writers. The B-09b group is left with the
system datasets (Quicksilver, CDN retention), which have a far lower write rate.

| | Appointed sequencers (this model) | N raft-rs groups |
|---|---|---|
| Idle cost | None per group: no timers or messages; liveness is per node, from real traffic | Every group ticks (100 ms) and its leader sends a heartbeat each 2 ticks to each follower: 10 heartbeats a second, plus their answers, per idle three-replica group. raft-rs has no hibernation; TiKV builds it in its own raftstore |
| Failover | Node detection, one seal round, one root commit, then the no-op commit. One root entry can reappoint every group of a failed node | Election timeout (about 1–1.1 s here), a vote round and the no-op, per group, each group on its own; N groups of a failed node elect N times |
| Root outage | Running groups keep writing; no failover or move until the root has a quorum again | Groups fail over without the root; namespace moves still need a single authority |
| Library gives | raft-rs for the root only. Seal, appoint, append, commit and reads are Bedrock code, the same shape as volume's claim and append | Election, log matching, read index, joint-consensus membership and snapshots per group. Not message batching across groups, per-group storage (B-65), tick scheduling, hibernation, or namespace assignment |
| Risk | A Bedrock-owned replication protocol in the write path; this model and the volume model check it; replica-set changes still need a model | Multi-raft plumbing around a single-group library, plus a root for assignment anyway, so two authorities in the write path |

Decision: record appointed sequencers as the design for more than one writer group, and build none of it now.
One group serves the remaining system datasets; measure before adding a second. B-65 proceeds with the single group
and keys its log store by group id, which is all it needs to support more groups later. Building it needs its own
issue; `future-development.md` points here.
