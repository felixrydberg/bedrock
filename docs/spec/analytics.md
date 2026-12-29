# Bedrock Analytics protocol model (A-02 / #232)

`analytics.tla` models the end-to-end ingest, flush, catalog, compaction, query, and delayed GC
protocol for Track P ([analytics/v1.md](../implementation-prototype/analytics/v1.md)).

## State machine

Per-slot `Reserve`/`Claim` reservation interleavings are verified in `volume.tla`. `analytics.tla`
keeps `AcquireLeader` as one atomic 2-slot quorum acquisition while leaving older leaders active at
their stale epochs, so stale `AckCommit` fencing and stale `UploadFlush` races remain checked.
Every committed batch is uniquely identified by its WAL sequence `seq \in 1..MaxSeq`, and file IDs
are canonical records (`RawFid(start, end, epoch)` and `CompactFid(mergedRows)`).

- **WAL slots (`Peers` + `WipeSlotId`, 3 slots):** Each slot stores `promised` (`[e, l]`), `log`
  (sequence of `[seq, epoch]` above `flushed[s]`), `committed`, and `flushed`. `WipeSlot` takes
  `WipeSlotId` offline at most once (`wiped = "down"`); `RepairSlot` restores it from `Peers`
  (`wiped = "repaired"`), keeping `Peers` symmetric.
- **Leaders (`Leaders`, `NoLeader`):** `AcquireLeader` advances the epoch, claims 2 live slots,
  recovers the most advanced log above `catalogWatermark`, and reconciles `leaderWatermark`.
  `IngestAndAppend` appends the next sequence; `AckCommit` fsyncs to 2-of-3 live slots.
- **S3 object store (`bedrock-analytics-{home_region}`):** `UploadFlush` writes raw Parquet objects
  (`RawFid`), including stale leaders flushing from an older `leaderWatermark[l]`.
  `PrepareCompaction` reserves a plan over non-empty subsets of `ACTIVE` raw files and writes the
  merged `"compacted"` object (`CompactFid`).
- **Catalog Actor (SQLite):** `RegisterFile` atomically enforces `start = catalogWatermark` and
  treats `end <= catalogWatermark` as idempotent `AlreadyRegistered`. Partial overlaps are
  rejected. `CommitCompaction` atomically swaps `inputs` to `REPLACED` (recording
  `replacedAt = now`) and activates `outputId` only while every input remains `ACTIVE`.
- **WAL truncation:** `TruncateSlot` drops entries through `through` only when `through <= committed[s]`
  and `through <= catalogWatermark`.
- **Queries, clock, and delayed GC:** `StartQuery` snapshots `ACTIVE` files with
  `deadline = now + QueryBound` (`QueryBound < GraceTicks`). `FinishQuery` closes the query.
  `NoReadDeletedFile` checks every file in the active snapshot in every state, which is stronger
  than modeling per-file read steps. `TickClock` advances `now` only when a query or uncollected
  `REPLACED` file exists and never passes an active query's deadline. `GcS3Object` deletes a
  `REPLACED` object only when `now >= replacedAt + GraceTicks`.

## Invariants

| Invariant | Formula summary |
| --- | --- |
| `TypeOK` | Structural type bounds across slots, leaders, S3 objects, Catalog manifest, plans, clock, and queries. |
| `NoLostAck` | Every acked sequence above `catalogWatermark` remains on at least one live slot and in every later active leader's recovered WAL. |
| `NoDuplicateFlush` | Distinct `ACTIVE` manifest files have disjoint `rows`. |
| `NoEarlyTruncate` | `flushed[s] <= catalogWatermark` for every slot `s`. |
| `NoLostCompactedRows` | Every acked sequence at or below `catalogWatermark` appears in some `ACTIVE` manifest file. |
| `NoReadDeletedFile` | No active query snapshot references an S3 object with `deleted = TRUE`. |

## Reachability checks

Both checks run in `scripts/tlc.sh` with `Bug = "none"` and must be violated:

- `NeverCompacted`: reaches an `ACTIVE` `"compacted"` file containing at least 2 merged rows.
- `NeverGcDeleted`: reaches an S3 object with `deleted = TRUE`.

## Deliberate bug controls

| `Bug` value | Fault injected | Must break |
| --- | --- | --- |
| `ack_single_slot` | `AckCommit` accepts 1 slot instead of a 2-of-3 quorum | `NoLostAck` |
| `register_no_watermark_cas` | `RegisterFile` skips `start = catalogWatermark` and idempotency | `NoDuplicateFlush` |
| `truncate_before_register` | `TruncateSlot` drops committed entries past `catalogWatermark` | `NoEarlyTruncate` |
| `compact_clobbers_late` | `CommitCompaction` replaces all `ACTIVE` files instead of `plan.inputs` | `NoLostCompactedRows` |
| `gc_no_grace` | `GcS3Object` skips `now >= replacedAt + GraceTicks` | `NoReadDeletedFile` |

## Configs

Feature toggles (`Wipes`, `Truncates`, `Compaction`, `Queries`, `MaxCompactions`) slice
`analytics.tla` into orthogonal fast local checks and a full combined check:

- `analytics-wal.cfg`: two leaders, single-slot wipe/repair, flush, register, and truncate
  (`Wipes = TRUE`, `Truncates = TRUE`, `Compaction = FALSE`, `Queries = FALSE`, `MaxEpoch = 2`,
  `MaxSeq = 2`).
- `analytics-catalog.cfg`: single leader, two sequences, racing compactions, late arrivals,
  queries, and delayed GC (`Wipes = FALSE`, `Truncates = FALSE`, `Compaction = TRUE`,
  `Queries = TRUE`, `MaxCompactions = 2`, `MaxSeq = 2`, `MaxTime = 3`).
- `analytics-catalog-deep.cfg`: single leader, three sequences, multi-stage racing compactions,
  late arrivals, queries, and delayed GC (`Wipes = FALSE`, `Truncates = FALSE`, `Compaction = TRUE`,
  `Queries = TRUE`, `MaxCompactions = 2`, `MaxSeq = 3`, `MaxTime = 4`). Listed under `slow` in
  `scripts/tlc.sh`; run explicitly with `scripts/tlc.sh analytics-catalog-deep`.
- `analytics.cfg`: combined two-leader failover, flush, register, truncate, compaction, queries,
  and GC (`Wipes = FALSE`, `Truncates = TRUE`, `Compaction = TRUE`, `Queries = TRUE`,
  `MaxCompactions = 1`, `MaxEpoch = 2`, `MaxSeq = 2`, `MaxTime = 3`). Listed under `slow` in
  `scripts/tlc.sh`; run explicitly with `scripts/tlc.sh analytics`.

## Implementation mapping

| Spec concept | Crate / module |
| --- | --- |
| Ingest WAL slots, `AcquireLeader`, `IngestAndAppend`, `AckCommit`, `TruncateSlot`, `WipeSlot`/`RepairSlot` | `bedrock-analytics` (`crates/analytics`, slice A-04) |
| `UploadFlush`, `RegisterFile` RPC client, stale-leader fencing | `bedrock-analytics` flusher (`analytics/flusher`, slice A-05) |
| `catalogWatermark`, `manifest`, `RegisterFile`, `CommitCompaction`, delayed GC Alarm | Built-in `analytics_catalog` actor (`compute/builtin`, slice A-03) |
| `PrepareCompaction` upload, `StartQuery`, `FinishQuery` | `bedrock-compute` stateless query & compaction handlers (`compute/analytics`, slices A-06 & A-07) |
