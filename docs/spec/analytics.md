# Bedrock Analytics protocol model (A-02 / #232)

`analytics.tla` models one dataset's pipeline for Track P ([#232](https://github.com/felixrydberg/bedrock/issues/232)):
quorum ingest, flush to S3, catalog registration, WAL truncation, compaction, queries and delayed S3 deletion.

## Rules the code must keep

Each rule names the deliberate bug that TLC catches without it.

1. **Two fsyncs commit, and only through an entry of the leader's own epoch** (`ack_single_slot`, `commit_old_epoch`).
   Two slots holding a recovered entry do not commit it (Raft's Figure 8). As in [volume.md](volume.md), a new leader
   writes a no-op, or its recovered tail waits for the next batch.
2. **A new leader does not take its recovered log as committed** (`recover_committed`). It knows the commit point its
   slots learned, and flushes nothing above it.
3. **A new leader starts at the highest of the watermark it read and what its slots truncated through**
   (`stale_watermark`). The catalog is a remote S3 CAS manifest, so its watermark can move between the read and the
   claim. A leader that starts too low gives new batches sequences the catalog already counts as registered, and those
   batches are lost.
4. **A repaired slot votes again only once a later claim has committed an entry of its own** (`repaired_votes`), as in
   [volume.md](volume.md). Until then it takes claims and appends without counting towards a quorum.
5. **Only committed entries are flushed** (`flush_uncommitted`). Two leaders can give one sequence to different batches,
   and the catalog keeps the first one registered.
6. **One `RegisterFile` transaction takes every file of a flush** (`register_per_file`). A flush writes one file per
   hour partition. The first file registered alone would move the watermark past the rows of the others.
7. **`RegisterFile` takes only a flush that starts at the watermark** (`register_no_watermark_cas`, `register_gap`).
   It answers `AlreadyRegistered` for a flush that ends at or below the watermark and rejects one that overlaps it. A
   flush above the watermark waits for the one before it.
8. **A repeated `RegisterFile` changes nothing** (`register_reactivates`), also after a compaction replaced its files.
9. **The catalog keeps one watermark per source WAL** (`register_one_watermark`). Multiple DCs or shards inside
   `home_region` can flush the same dataset, and each source WAL (`{region}:{dc}:{shard_index}`) numbers its own
   batches.
10. **A slot truncates only through the watermark** (`truncate_before_register`).
11. **A compaction replaces its inputs only, and only while all of them are `ACTIVE`** (`compact_clobbers_late`).
12. **A replaced file is deleted after `GraceTicks`, longer than any query runs** (`gc_no_grace`).

## State machine

- **WAL slots.** `Peers` and `WipeSlotId`. Each holds its promise, its log above `flushed`, and the commit point it
  learned. `WipeSlotId` can lose its disk once and is repaired from both peers.
- **Leaders.** `AcquireLeader` claims two voting slots in one step and recovers the more advanced log. `JoinSlot` is the
  third slot's later promise. Older leaders keep running. `Replicate` is one slot's fsync, so a leader can stop with an
  entry on one slot. The leader acknowledges in the step that completes a quorum, and counts an earlier fsync also after
  that slot was wiped or promised a newer leader.
- **Direct sources.** A WAL in `DirectSources` commits a batch in one step. The second source WAL (e.g. a second DC in
  `home_region`) is always one. The catalog configs use it for the home source too, since the WAL configs check that part.
- **Flushes.** `UploadFlush` uploads one to `MaxHours` files for a range of sequences. At most `MaxPending` flushes wait
  for registration. A leader may upload its next flush before the last one is registered.
- **Catalog.** `RegisterFile`, `PrepareCompaction` and `CommitCompaction`. A compaction's inputs may be compacted files,
  as in the daily merge of hourly files.
- **Queries and deletion.** `StartQuery` takes the `ACTIVE` files as its snapshot. The clock stops at an active query's
  deadline. `GcS3Object` deletes a replaced file after the grace period.

## Invariants

| Invariant | Meaning |
| --- | --- |
| `TypeOK` | Every variable stays within its type. |
| `NoLostAck` | Every acknowledged entry above the watermark is on a live slot and in every later leader's log. |
| `NoDuplicateFlush` | No two `ACTIVE` files hold the same sequence of one source. |
| `NoEarlyTruncate` | No slot truncated past the watermark. |
| `NoLostCompactedRows` | Every acknowledged entry at or below its source's watermark is in an `ACTIVE` file. |
| `NoReadDeletedFile` | No active query's snapshot holds a deleted file. |

`NoLostAck` and `NoLostCompactedRows` compare entries with their epoch, so a different batch at the same sequence does
not count.

TLC must also find these states with `Bug = "none"`: a merge of two rows (`NeverCompacted`), a compacted file that was
itself compacted (`NeverRecompacted`), a deleted file (`NeverGcDeleted`) and a repaired slot that votes again
(`NeverVotesAgain`).

## Configs

| Config | Checks | Leaders | Epochs | Sequences | Distinct states | Time |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `analytics-wal` | Failover, wipe and repair, flush, truncation | 2 | 2 | 2 | 1,987,310 | 147 s, GitHub |
| `analytics-wal-epochs` | Repeated failover with entries on one slot; no flush | 2 | 4 | 2 | 760,938 | 40 s |
| `analytics-wal-recover` | Flush after repeated failover | 1 | 3 | 2 | 336,229 | 15 s |
| `analytics-wal-deep` | `analytics-wal` with two pending flushes and hour partitions | 2 | 2 | 2 | 10,609,923 | 937 s, GitHub |
| `analytics-regions` | Two source WALs (e.g. two DCs in `home_region`) on one catalog | direct | 1 | 2 | 1,248 | 1 s |
| `analytics-catalog` | Flush, retries, racing compactions, queries, deletion | direct | 1 | 2 | 54,877 | 2 s |
| `analytics-catalog-deep` | Three batches and a longer clock, one pending flush, no hour partitions | direct | 1 | 3 | 7,118,246 | 279 s, GitHub |
| `analytics` | Everything together for one region, without the wipe | 2 | 2 | 2 | not finished | over 1 h, GitHub |

Runs are from 2026-12-29 with 4 workers. `scripts/tlc.sh` without arguments skips the pass of
`analytics`, because it has not finished; `scripts/tlc.sh analytics` runs it.

## What the model leaves out

- Epoch reservation and claims at single slots, and appends of the current leader to a repaired slot. `volume.tla`
  checks both.
- Progress. A lost flush is uploaded again only if the code retries it.
- S3 objects that no catalog row names, left by a rejected flush or an aborted compaction. Rejected flushes clean up
  uncommitted child manifests best-effort; abandoned objects are removed on dataset purge or offline sweep.
- Dataset purge, which replaces the root with a tombstone that refuses every later read and commit. Deletion is not
  modelled, and no acknowledged row is involved.
- The `RegisterFile` with no files, which only advances a source's watermark past entries that hold no rows. No
  acknowledged row is involved.

## Implementation mapping

| Spec | Code |
| --- | --- |
| Slots, `AcquireLeader`, `JoinSlot`, `Replicate`, `TruncateSlot`, `WipeSlot`, `RepairSlot` | `bedrock-analytics` (A-04) |
| `UploadFlush` and the `RegisterFile` caller | `bedrock-analytics` flusher (A-05) |
| `RegisterFile`, `CommitCompaction`, `GcS3Object` | `S3Catalog` in `bedrock-lib` (A-01) + maintainer loop in `bedrock-analytics` (A-05) |
| `PrepareCompaction`, `StartQuery`, `FinishQuery` | `bedrock-compute` handlers (A-06, A-07) |
