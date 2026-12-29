# Storage recovery model (#11 / B-11)

Relay protocol and recovery: [#14 / B-17 and #16 / B-18](relays.md). The cells below a relay, for upper-tier Gateways: [#89 / B-57](relays.md#cells-below-a-relay-89--b-57), `cells.tla`. The freshness request behind a Gateway's fail-closed bound: [#140 / B-57b](relays.md#freshness-request-140--b-57b), `freshness.tla`.
Which discovery inputs may be stale or unreachable, and the fence, quorum, term or freshness proof that keeps each one safe: [#107 / B-66](discovery.md).
Cell membership from relay streams, the L2 placement directory and range handoff: [#15 / B-12, #19 / B-16 and #22 / B-21](membership.md).
The cell's relays now own this control authority through embedded Raft; `cell.tla` models its durable commit/apply boundary.
A writer group whose sequencer a root log appoints (seal, appoint, commit, reads and publisher fencing), with the
decision against N Raft groups: [#105 / B-64](appointed_writer.md), `appointed_writer.tla`.
`service_isolation.tla` checks that an unreadable service freezes independently, including recovery clocks and conditional writes.
Actor storage on `bedrock-volume` (claims, quorum appends, lease, release, slot repair, range handoff and topology
changes): [S-02 / #110](volume.md).
Built-in customer-KV namespace semantics on that quorum protocol: [S-18 / #126](kv_actor.md), `kv_actor.tla`.
The full `kv_actor.cfg` and separate `kv_actor-local.cfg` check atomic bulk/revision/retry/quota and cached reads.
Namespace deletion, its authorization and observed directory revision floors: [S-18 admission](kv_admission.md).
Alarm timers, released and expired-holder scans, and stale wake validation: [S-09 / #117](alarms.md).
Restarting an awake Durable Object on a newly active deployment: S-22 / #189, `restart.tla`. The host reads the active
deployment before each event, at the highest revision this wake has seen or later, and swaps the instance under the
same claim, so the lease, the alarm, the output gate and held WebSockets stay as they are. `NoOldBundle` holds from the
moment the answering replica has the activation. A new wake may start behind the one before it, until its replica
catches up; `NeverBack` therefore covers one wake.
A workflow instance's calls beside its input gate: #281, `workflow.tla`. Events, pause, resume, terminate and
restart commit at any moment while the engine runs steps and waits; an accepted event reaches one wait, a stopped run
records nothing in the next one, and no unfinished instance is left without an alarm. Listing and retention (#294):
a restart either beats retention or is refused, an instance never loses its entry before that, and a deleted one gets
none, also from a late or unanswered add. Bounds: three events, two restarts.
Which volume-range moves `assign` starts from published load and flush lag (move cap, failure-domain spread, no
range moved back while reports are steady): S-19 / #127, `placement.tla`.
Its cold tier (range databases split and merged by clone, first-slot moves): [S-05 / #113](volume.md#cold-tier-range-databases-s-05-113), `volume_cold.tla`.
The analytics pipeline (quorum ingest, flush, catalog registration, truncation, compaction, queries and delayed S3
deletion): [A-02 / #232](analytics.md), `analytics.tla`.
Moving an actor to another DC (a committed MOVE entry fences the old DC, every new-DC slot is imported from S3 at the
log's first MOVE, and only imported slots take claims): S-17 / #125, `volume_dc.tla`. `volume_dc.cfg` (two old-DC
hosts) is the full config for larger machines and nightly runs; `volume_dc-small.cfg` (one old-DC host that moves,
restarts and claims again) finishes locally in about 45 minutes with 2 workers. Both carry the same bugs, including `any-move`: importing all of
S3 once it holds a MOVE lets slots imported at different times start at different points, which loses an acknowledged
write (found by TLC on 2026-11-19). The model's new-DC slots start blank and read the first MOVE from S3; the code
matches by refusing a handover into a DC whose slots held the actor before, and by carrying the first MOVE in each
actor's S3 meta, so a slot that skips to S3 keeps it.

The standalone writer persists directly to SlateDB in S3. See
[the atomic namespace protocol model](materialized.md) for its bounded checks and
explicit limits. There is no separate raw S3 journal, published-object boundary,
pruned-object watermark or legacy archive compatibility path.

## Atomic writer integration

`[s3]` in `deploy/config/api.toml` supplies the namespace engine's object-store configuration.
`event_retention_ms` and `retry_retention_ms` are independently configurable under
`[retention]` and each default to `86400000` (24 hours).

The real engine is pinned to SlateDB **0.17.0**, published source revision
`c1e36fc07fb9b759d31484dda18c1c1aad8a2853`, with default features disabled.
Bedrock-owned database rows use a versioned protobuf format. Engine manifests,
WAL and SSTs live under `{dataset}/{namespace}/state/`; no Bedrock `log/`,
`published/` or `pruned/` objects accompany them.
The alpha row format is now version 2 and deliberately rejects the previous
layout. Existing alpha databases need a reset or an external migration before
use; startup does not silently reset data.

`Materialized::persist(entries, represented_raft_position)` writes one atomic
engine batch containing original retained events, resolved values/deletes,
namespace revision and original `committed_at`, retry key/result/fixed expiry,
and the optional represented Raft index/term. It then explicitly awaits remote
durable flush and returns durable `Progress`. `Materialized::apply` remains a
buffered helper for adapter tests; buffered apply alone cannot authorize an
acknowledgement. Engine sequence IDs are not Bedrock revisions. Progress,
including event `pruned_through`, is database metadata, not a native checkpoint.

`Writer::open(clock, Persistence { factory, retention, metrics })` uses that
persistence path as the standalone commit authority. It returns a successful
write only after remote durability. A failure after durable flush can have an
ambiguous client outcome; the fixed retry result prevents duplicate application.
SlateDB 0.17 closes a database for good when a background task fails, which a
single failed object-store request causes. So the writer drops any handle whose
call failed, and the next use reopens it from durable state, as a restart would.
A handle closed by fencing is never reopened. A reopen can fence a
newer writer, as restarting an old one can, but cannot undo its commits: the
writer takes its head from the reopened store, never from memory. Unacknowledged
buffered writes may be absent after a reopen, while a lost durable response may
already be present. Retrying the original identity resolves that ambiguity.
Startup opens and validates durable database state and recent retained events;
it never reconstructs current values by replaying a separate raw S3 journal.

The writer retains fenced engine handles for its lifetime. The native
`lib/s3::object_store` factory supplies the upstream `object_store::ObjectStore`
interface with strict create, CAS, ranges and multipart I/O. The former custom
trait and AWS/memory implementations are removed. Whole-object `put_checked`
and `get_checked` helpers preserve SHA-256 artifact validation without wrapping
SlateDB's ranged reads. Native Create rejects identical existing bodies too;
request idempotency belongs to the atomic namespace retry records.
Missing referenced objects, corruption and unsupported operations are errors;
only an absent application key is `Ok(None)`.

## Retention and maintenance

Event history and retry protection have separate logical expiry. Lookups reject
expired rows immediately, even if physical cleanup has not run. Cleanup preserves
original timestamps and fixed expiry, runs asynchronously in response to namespace
activity, and meters failures without changing already successful write results.
Bedrock never polls idle namespaces for cleanup. Physical reclamation may wait
for another event or an explicit operation, and failure can retain old rows beyond
their nominal age. Current resolved state survives event-history deletion.

Preserve native engine compaction, checkpoint/reference protection and GC; native
LSM tombstones are implementation details. The Bedrock no-idle-polling rule does
not remove SlateDB's internal timers while a handle is open. B-39 readers
protect their views with SlateDB managed checkpoints rather than inferring
protection from a namespace progress record. Upstream attribution remains in the dependency; these
contracts do not claim a custom timer-free fork.

## Raft integration (#75 / B-09b)

The writer is a Raft group: [the write API Raft model](raft_writer.md), `raft_writer.tla`. A write commits
once a majority fsynced it; the leader applies, retains the committed not-yet-durable tail for retry lookup and
recovery, and calls the same persistence operation with its represented Raft position. Raft truncation requires a
verified native checkpoint covering every namespace in the truncated prefix, with Raft index, term and the members. A
standalone writer is a group of one in durable mode. Its voters change only by operator command, one change at a time,
past the safety checks of [the membership model](raft_members.md), `raft_members.tla` (#108 / B-67).

## Model checks (#25 / B-23 Layer 1)

`scripts/tlc.sh` runs TLC on each model's config, then checks every deliberate bug. Each model has a `Bug`
constant, `"none"` in its config. Every other value is a bug that must break the invariant the script names beside
it, checked with that invariant alone so no other one fires first. `scripts/tlc.sh bugs` runs only the bugs, in
about 2 minutes, and `scripts/tlc.sh relays` runs one model. It needs Java 11 or later and the
[TLA+ tools jar](https://github.com/tlaplus/tlaplus/releases), checked in at `scripts/tla2tools.jar`.
TLC uses 2 workers and a 4 GB heap unless `TLC_WORKERS` and `TLC_HEAP` (for example `10g`) say otherwise, and writes
each run's output to `target/tlc/{run}.log` while it runs. Every invariant and property has a bug except `TypeOK`, which only catches mistakes in a model.

On 2026-11-09, the new `cell` integration model passed 1,975,881 generated states / 247,328 distinct states and its four
negative controls. It abstracts Raft consensus and checks Bedrock's persistence, publication and conditional-apply boundary;
this result does not establish the full hardening gate.

A model with several configs names each `model-variant.cfg`. `volume` has five, which all passed on 2026-11-18:
`volume-base`, `volume-handoff`, `volume-wipe`, `volume-topology`, and `volume-truncate`, which also checks `Skip`
([volume.md](volume.md)).
`volume-close-handoff` and `volume-close-wipe` check deleting an actor's whole namespace while a range moves or a disk is
lost (#245, [volume.md](volume.md#what-is-modeled)).
`handoff-ranges-restart` checks quarantine narrowed to damaged ranges (#103 / B-62) with two points and one node;
`handoff-ranges`, with two nodes, has not finished and is left out of the default run.
`handoff` has three more configs for readiness of `volume` ranges, which the node reports and its relay checks (#114 /
S-06, [membership.md](membership.md#node-reported-readiness-volume-114--s-06)): `handoff-volume`, `handoff-volume-split`
with two points, which has not finished and is left out of the default run, and `handoff-volume-faulty` with partitions
and faulty revokes.
`handoff-cdn` checks `cdn` ranges, whose streams carry ref keys and whose node also reports holding the artifacts' bytes
(#91 / B-43, [membership.md](membership.md#streamed-data-and-reported-bytes-cdn-91--b-43)).
`cdn_gc` checks S3 garbage collection of one artifact (#92 / B-44), which is two S3 objects, its bytes and its chunk
manifest (#96 / B-49). Deployments put the manifest, then the bytes, and then retain or give up, and release. The
designated cell's collector follows the ref keys with lag and takes each object on its own: it records the version
current when it sees none and deletes that version alone after the grace, with its copy proven fresh, readable and its
own. A publish may outlast the grace; it is then late, and puts both objects again once its ref key is written. `Kept`
holds that S3 has a version of an artifact that a finished publish retains, or one that is not late has uploaded;
`ManifestKept` says the same of its manifest. Its bugs put the bytes (`create`) or the manifest (`create-manifest`)
without a new version, delete every version (`unversioned`), end the grace before the publisher's own bound
(`no-grace`), never put a late artifact again (`no-refresh`), or skip the freshness proof (`stale`), the quarantine of a
rebuilding copy (`ungated`) or the ownership check (`unowned`). Four reachability checks show the model is not vacuous:
`Reclaims` both objects of a released artifact, with no failed publish so the orphan sweep cannot satisfy it, `Sweeps`
both of an orphan nothing ever retained, `Strands` the manifest of a publish that died before its bytes, and `Outlasts`
a late publish finishing after its first upload was collected. The deployments are interchangeable, so TLC checks them up to symmetry. It passed
on 2026-12-16 with 18,007,133 distinct states in 5 minutes 27 seconds.
`cdn_gc-split` takes the checks before a delete one at a time, as the collector does (the proof, two gated reads of the
ref keys, ownership), and adds a second holder that takes any version no publish needs. `Own` holds that no delete takes a
version a publish still needs. The collector discards checks that took over 100 ms, so a copy cannot be lost and whole
again during them; the bug `slow` allows it, `one-read` reads the ref keys once, and `Deletes` shows every check can
pass. It has two deployments and collects the bytes only, and passed on 2026-12-17 with 324,305 distinct states.
`cdn_idle` checks when the holders of a retained artifact drop it as idle and when they fetch it again (#92 / B-44).
`InUse` holds that none drops an artifact another holder used within the window, even when a restart lost that use, and
`StaysOut` that one found idle is not fetched again before a use or a restart of that holder. Its bugs drop without asking (`no-ask`), take an
unreachable holder (`silent`) or one that just restarted (`forget`) for agreement, or fetch again because of either
(`refetch`); `Settles` shows the artifact idle everywhere again after a restart. It passed on
2026-12-16 with 6,272 distinct states in a second.

On 2026-11-09, `service_isolation` passed 2,640,649 generated states / 182,408 distinct states; its six deliberate
fault checks also detected their intended violations. The model checks independent enabling, not eventual progress.

On 2026-11-08, TLC 1.8.0 passed every config and caught all 38 bugs. Per-point health (#103 / B-62) has since grown
`membership` to 10,868,256 and `handoff` to 124,264,914 distinct states; [membership.md](membership.md#checks) has the
record, including `handoff-volume-faulty`, which did not finish locally:

| Model | Generated states | Distinct states | Time |
|---|---:|---:|---:|
| `relays` (2026-12-24, GitHub runner) | 973,164,337 | 70,887,904 | 1,071 s |
| `follows` | 11,894 | 3,294 | 1 s |
| `merge` | 262 | 112 | 1 s |
| `materialized` | 2,207 | 888 | 1 s |
| `publisher` | 2,965 | 436 | 1 s |
| `deploy` (2026-12-26) | 102,598 | 23,822 | 2 s |
| `cron` (2026-12-22) | 75,553 | 19,198 | 2 s |
| `workflow` (2026-12-25, GitHub runner) | 921,154 | 176,562 | 8 s |
| `restart` (2026-12-23) | 34,509,260 | 13,650,378 | 66 s |
| `membership` | 17,874,929 | 1,437,600 | 37 s |
| `handoff` | 396,310,318 | 34,143,510 | 8 min |

The models and the simulation (`tests/sim`) use the same names for the shared invariants:

| Invariant | Models | Simulation |
|---|---|---|
| `NoLostAck`, `RetryProtection` | `materialized` | yes |
| `GapFreeApply` | `relays`, `merge` | yes |
| `NoResurrection`, `NoStaleOverwrite` | within `relays` `GapFreeApply` and `materialized` `AtomicDurable` | yes |
| `DirectoryCoverage`, `NoDropBeforeReady` | `membership`, `handoff` | yes |
| `NoUnhealthyRouting` | `membership` | yes |
| `OwnedOrLeaving` | `handoff` | yes |
| `DamageRefused` | `handoff` | no |
| `MinRevisionReads` | none: no model has a read path | yes |
| `Converged`, `RedundancyRestored` | none: liveness, and the models have no fairness | yes |

The models track payload as the set of revisions applied, so a resurrected or stale value shows as a wrong set,
which `GapFreeApply` catches. The other invariants are each model's own. On 2026-11-07, `Covered` became
`DirectoryCoverage`, `NoEarlyDrop` became `NoDropBeforeReady` and `FilteredCoverage` became `GapFreeApply`; older
check records in the model reports use the old names. `membership`'s `NoUnhealthyRouting` was split out of `NewOwnersPublished`,
and `handoff` gained `OwnedOrLeaving`.

## Validation boundaries

The [model report](materialized.md) records checks actually run for this protocol.
Normal adapter, writer and `cfg(madsim)` tests are separate evidence; run the
current focused simulation test with the repository's documented simulation flags.
Neither the model nor focused tests establish the full B-23 multi-layer and
seven-night gate or real-S3 crash/fault acceptance.
