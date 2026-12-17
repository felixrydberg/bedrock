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
  namespace-to-group assignment. Only root log entries change them, and nodes act only on committed root entries.
- **Seal.** To fail over, the controller seals the group's replicas at term `T = root term + 1`. A seal raises the
  replica's fence to `T` and reports where its log ends. A replica answers a repeated seal for `T` again, so a new
  controller can finish what a dead one started. That is safe: until `T` is appointed nobody can append to a replica
  sealed at `T`, so its answers are equal, and once `T` is appointed the compare-and-swap refuses the attempt.
- **Appoint.** Once a majority answered for `T`, the controller appoints one of the most up-to-date answers (last
  entry term first, then length) with a compare-and-swap on the root: it succeeds only while the root is still at
  `T - 1`. A seal majority meets every commit majority, so that log holds every committed entry. The new sequencer
  starts from the log it reported; it checks that its own fence is still `T`, and otherwise does not start and reports
  that to the root, as a refused sequencer does.
- **Restart.** A restarted sequencer never resumes its role, even while the root still names it. It tells the root,
  which fails the group over to a new term (possibly back to the same node). Resuming could reuse a position: a replica
  may hold an entry that the sequencer sent but had not stored itself, and a second entry at that position and term
  would look the same to Raft's append rule.
- **Append.** Only an appointed sequencer appends. A replica accepts an append only at or above its fence and raises
  its fence to it. An append that is a prefix of the replica's log changes nothing (a late message never truncates);
  any other append replaces the log from the first difference, as Raft does. The answer is the matched length and the
  term it answers; a sequencer ignores answers from any other term, including its own earlier ones.
- **Commit.** The commit point moves to the highest position a majority matched, only when that position holds an
  entry of the sequencer's own term. A new term's first entry is a no-op (Raft's rule against its Figure 8).
- **Reads** of the latest state wait until the sequencer committed an entry of its own term, take the commit point,
  then check with a majority that its fence still equals the sequencer's term. A confirmation names the read it
  answers; one sent before the read began does not count.
- **Publishing** keeps B-11's rules (`raft_writer.tla`): the last opener of a namespace database fences earlier
  handles, a fenced handle cannot flush, and the represented position never moves backwards. Storage does not compare
  terms when it opens a database, so a fenced handle does not prove that its sequencer was replaced. Before opening or
  reopening a database, a sequencer confirms its term with a majority, as a read does: refused, it stops and reports to
  the root; confirmed, it opens, even if it was fenced before. A deposed sequencer that was confirmed just before it was
  sealed can still fence the current one once. The current one then confirms and reopens, which costs time, not data.
- **Failure detection** is per node, from real traffic (B-13), not per group. A group has no timers, heartbeats or
  elections. No membership epoch is added; writer fencing stays separate from membership.
- **Interrupted failover.** A sequencer whose append, read check or start is refused by a higher fence reports that to
  the root, which starts the failover again. So a controller that dies between Seal and Appoint does not leave a healthy
  group stopped. A report names the sequencer's term, and the root ignores it unless that is still the group's current
  term, so a deposed sequencer refused by its replacement's replicas cannot fail the replacement over. A group with no traffic stays sealed until its next request, which then waits for one failover.

### Replica-set changes

New replicas catch up first; then one root step replaces the set:

- **Catch up.** The sequencer sends its log to the new replicas, which do not count towards commits or reads.
- **Switch.** When they are level, the sequencer pauses new writes and asks for the change. The controller seals a
  majority of the old set and a majority of the new one, and appoints at the next term with the new set only if a
  majority of the new set holds exactly the appointed log. That log holds every committed entry, so the new set needs
  nothing more from the old one, and no joint configuration or later clean-up step exists.
- **Otherwise the old set stays.** If the new replicas are unreachable or behind, the controller appoints with the old
  set and the change can be tried again. So a replica leaving with the longest log is appointed in the old set first,
  and unreachable new replicas cannot stop a group whose old replicas are healthy.

B-67 promotes a Raft learner on the same condition (`CaughtUp` in [`raft_members.md`](raft_members.md)). Minimum sizes
and failure domains are placement policy and are not decided here.

A deposed sequencer is never told: it keeps appending, counting answers and publishing until its own replicas refuse
it.

### Two writers on one bucket

With the B-09b writer, two single-voter groups on one bucket share no log (#85 / B-59, `raft_writer.md`). An old writer
that reopens a database before it notices its replacement displaces it, and in quorum mode both can acknowledge the same
revision. For an appointed group:

- **Two acknowledgements are ruled out by the replica fence, not by the publisher fence.** A replacement is appointed
  only after a majority of the old set was sealed, and those replicas refuse the old sequencer's appends, so it commits
  and acknowledges nothing more. This also holds for sets of one: the old writer's own replica is the one sealed. If it
  cannot be reached there is no replacement, rather than an unsafe one. `appointed_writer-single` checks this, and its
  `new-only` bug is the B-59 case: the replacement starts without sealing the old writer, and both commit position 1.
- **Displacing the replacement** is what the check before opening is for. It is not needed for safety. The model has no
  such check and lets a deposed sequencer open at any time.
- **The root needs at least three voters** before any appointed group is created (`min_voters`, 3 by default, B-67). Two
  single-voter roots on one bucket could each appoint their own sequencers, which is the same case one level up. A
  deployment with a smaller root keeps the one B-09b group and its documented limit. Bootstrapping a whole second root
  over the same bucket stays an operator error, as `raft_writer.md` says of `raft.bootstrap`.

## Invariants

| Invariant | Checks |
|---|---|
| `OneSequencer` | The root's compare-and-swap appoints one sequencer per term |
| `Agreement` | Two committed entries at one position are the same entry |
| `CommittedKept` | Every committed entry stays on a majority of the root's replica set, also right after a change |
| `SequencerComplete` | The root's current sequencer holds every committed entry |
| `CanFailOver` | Every replica has answered for the next term or still can, so an interrupted failover can be retried |
| `FreshRead` | A completed read reflects everything committed before it began (action property) |
| `NoRegression` | No sequencer, stale or current, publishes an older state (action property) |

Three reachability checks must be violated, so that the checks above are not vacuous. Each needs an earlier term's
commit: `NoLaterRead` (a later term confirms a read), `NoLaterPublish` (a later term publishes over an earlier publish)
and `NoMovedCommit` (a later term commits after a replica-set change).

## Deliberate bugs

| Bug | What it breaks | Caught by |
|---|---|---|
| `minority` | appoints without a seal majority | `SequencerComplete` |
| `any` | appoints a replica that is not among the most up to date | `SequencerComplete` |
| `no-cas` | appoints without comparing the root's term | `OneSequencer` |
| `seal-once` | a replica does not answer a repeated seal | `CanFailOver` |
| `resume` | a restarted sequencer resumes its term | `CommittedKept` |
| `old-term` | counts a previous-term entry as committed by majority | `CommittedKept` |
| `late-answer` | counts append answers from the sequencer's earlier term | `CommittedKept` |
| `unfenced-append` | a replica accepts an append below its fence (a stale sequencer) | `CommittedKept` |
| `truncate` | a late, shorter append truncates the log | `CommittedKept` |
| `empty` | switches to a replica set that has not caught up | `CommittedKept` |
| `new-only` | switches to a new set without sealing a majority of the old set (only on a switch) | `SequencerComplete`; `Agreement` with sets of one |
| `unconfirmed` | serves a latest read without the majority term check | `FreshRead` |
| `unfenced` | a fenced publisher handle still flushes | `NoRegression` |
| `regress` | publishes a position below the represented one | `NoRegression` |

`reach` is not a bug: it runs the protocol against the three reachability checks.

## Configs

All use logs of up to two entries. "Clients" are reads and publishing; no log action reads their state, so a config
without them still checks the log's rules fully.

| Config | Replicas | Terms | Clients | Bugs |
|---|---|---|---|---|
| `appointed_writer-log` | 3, fixed | 4 | no | the nine on failover, restart and appends; `old-term` needs four terms |
| `appointed_writer-members-log` | {n1, n2, n3} to {n2, n3, n4} and back | 3 | no | `empty`, `new-only` |
| `appointed_writer-single` | {n1} to {n2} and back | 4 | yes | `new-only` |
| `appointed_writer-small` | 3, fixed | 3 | yes | none |
| `appointed_writer` | 3, fixed | 4 | yes | `unconfirmed`, `unfenced`, `regress` |
| `appointed_writer-members` | as `-members-log` | 3 | yes | none |

## Checks run

On 2026-12-16 and 2026-12-17 with TLC 2026.11.06 and Java 24, through `scripts/tlc.sh`, one run at a time with 2 workers
and a 4 GB heap (two earlier runs at 4 workers died). No nightly TLC job exists, so nothing here runs on its own.

| Config | Result | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|
| `appointed_writer-log` | Passed completely | 55,510,826 | 6,203,990 | 31 | 4 min |
| `appointed_writer-members-log` | Passed completely | 584,775,615 | 54,541,468 | 31 | 67 min |
| `appointed_writer-single` | Passed completely | 19,154,590 | 2,521,181 | 34 | 1.5 min |
| `appointed_writer-small` | Passed completely | 683,350,911 | 59,555,084 | 39 | 64 min |
| `appointed_writer` | **Full pass not run**; its bugs were | | | | |
| `appointed_writer-members` | **Not run** | | | | |

All 14 deliberate bugs break the invariant named for them, `new-only` in both configs, and the three reachability checks
are violated as they should be: 18 runs. The two passes not run leave these combinations unchecked: reads and publishing
over four terms with three replicas, and reads and publishing across a three-replica set change. Until they are run,
`scripts/tlc.sh` skips them by default; `scripts/tlc.sh appointed_writer` and `scripts/tlc.sh appointed_writer-members`
run them.

## Limits

- **Not modelled:** the root itself (`raft_writer.tla` and `raft_members.tla` do that), failure detection, fsync of
  replica logs (accepted appends are durable here; `raft_writer.tla` checks the buffered-versus-fsynced boundary and
  B-65 owns the shared log store), retries and revisions (`raft_writer.tla`), and log truncation.
- **No liveness.** `CanFailOver` shows that a retry is possible, not that the refused sequencer's report starts one.
- **Two-entry logs.** Every term needs its own entry before it can commit or read, so once two terms have committed, a
  third can be appointed but do neither. Three successive terms that each commit are not covered.
- **Moving a namespace between groups** is the separate handoff design in `future-development.md`. Terms and log
  positions are per group, and the storage layer refuses a lower represented term or position. A namespace moved to a
  group with lower ones would be refused, so that design must map or replace them. Creating a second group is already
  such a move, because existing namespaces were written by the first.

## Decision: appointed sequencers or N Raft groups

Status: decided 2026-12-13, with the restart, retry and replica-set rules settled on 2026-12-16. Appointed sequencers
are the design for more than one writer group; none of it is built now. "Checks run" says how far the design has been
checked; complete the unfinished passes before building it.

The issue compares against N openraft groups. Bedrock's Raft is raft-rs 0.7 (`raft = "=0.7.0"`, B-09b), so the
comparison below is against N raft-rs groups; openraft would change the library column, not the conclusion.

What the write API orders has also changed since the draft: customer-KV namespace writers are now kv actors on
`bedrock-volume` (S-18 / #126, closed), and those already use appointed writers. The B-09b group is left with the
system datasets (Quicksilver, CDN retention), which have a far lower write rate.

| | Appointed sequencers (this model) | N raft-rs groups |
|---|---|---|
| Idle cost | None per group: no timers or messages; liveness is per node, from real traffic | Every group ticks (100 ms) and its leader sends a heartbeat each 2 ticks to each follower: 10 heartbeats a second, plus their answers, per idle three-replica group. raft-rs has no hibernation; TiKV builds it in its own raftstore |
| Failover | Node detection, one seal round, one root commit, then the no-op commit. One root entry can reappoint every group of a failed node | Election timeout (1.3 to 3.4 s here, depending on the member ID), a vote round and the no-op, per group, each group on its own; N groups of a failed node elect N times |
| Root outage | Running groups keep writing; no failover or move until the root has a quorum again | Groups fail over without the root; namespace moves still need a single authority |
| Library gives | raft-rs for the root only. Seal, appoint, append, commit and reads are Bedrock code, the same shape as volume's claim and append | Election, log matching, read index, joint-consensus membership and snapshots per group. Not message batching across groups, per-group storage (B-65), tick scheduling, hibernation, or namespace assignment |
| Risk | A Bedrock-owned replication protocol in the write path; this model checks it only within the bounds above | Multi-raft plumbing around a single-group library, plus a root for assignment anyway, so two authorities in the write path |

Decision: record appointed sequencers as the design for more than one writer group, and build none of it now.
One group serves the remaining system datasets; measure before adding a second. B-65 proceeds with the single group
and keys its log store by group id, which is all it needs to support more groups later. Building it needs its own
issue; `future-development.md` points here.
