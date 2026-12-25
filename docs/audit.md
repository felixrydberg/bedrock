# Bedrock Architecture & Over-Engineering Audit

- **Target:** `origin/main` at `b714f6fa199e930ec76d0dd57d21f129ffef0ebd`
- **Date:** 2026-12-23
- **Method:** Read-only audit across 9 parallel subagent slices using `git ls-tree`, `git show`, and `git grep` pinned to `b714f6fa199e930ec76d0dd57d21f129ffef0ebd`. Local working tree was untouched (9 commits behind `origin/main`).
- **Confidence labels:** `confirmed` (code read and callers traced), `likely` (strong signal with one edge unchecked).

This audit separates **over-engineered logic** (extra phases, indirection, retries, and decoupling that solve non-issues or duplicate existing guarantees) from **structural refactors** (large multi-concern files, boundary leaks, and duplication) and **legitimate complexity** that must be kept.

---

## Summary Table

| Audit Slice | Status | High | Medium | Low |
|---|---|---:|---:|---:|
| Deletion, GC, Purge & Eviction | `ISSUES` | 1 | 2 | 2 |
| `crates/lib` Abstractions & Single-Impl Traits | `ISSUES` | 1 | 2 | 2 |
| Binary Services Decoupling & Indirection | `ISSUES` | 0 | 3 | 5 |
| Stacked Retries, Fallbacks & Coordination | `ISSUES` | 2 | 3 | 1 |
| Reinvented Plumbing & Redundant Work | `ISSUES` | 1 | 1 | 4 |
| Structural Architecture (`lib`, `compute`, `volume`, `relay`, `cdn`, `gateway`, `kv`, `api`, `quicksilver`) | `ISSUES` | 1 | 14 | 7 |

Gaps or dropouts: none.

---

## Part 1: Over-Engineered Logic & Unnecessary Decoupling

### 1.1 Deletion, GC, Purge & Eviction

1. **[high] [confirmed] Extra `purge_grant_hash` CAS round-trip in KV namespace purge**
   - Locations: `crates/kv/src/namespaces.rs:483-520`, `crates/compute/src/actors/serve.rs:75-115`, `crates/lib/src/kv.rs:298-300,638`
   - Extra machinery: `try_purge` generates a UUID `grant`, SHA-256 hashes it, performs a separate `If-Match` `PUT` (`purge-grant:{id}:{revision}:...`) to `infrastructure` storing `record.purge_grant_hash`, passes the plaintext `grant` through Gateway `Actors.Invoke`, and `admit_purge` checks the hash before deleting the actor and removing the record.
   - Why unnecessary: `Lifecycle::Deleting` is final ("There is no undelete", `namespaces.rs:11`). `admit_purge` already verifies `tenant`, `Deleting`, `deleting_at + PURGE_GRACE <= wall_ms()`, and `verify_kv_actor` (`serve.rs:90-115`). `Actors.invoke` already enforces `GATEWAY` caller auth (`serve.rs:182-184`). Neither D1 (`crates/lib/src/d1.rs:303-330`) nor Cron (`crates/compute/src/actors/serve.rs:43-73`) writes a one-time capability token to delete an already-`Deleting` actor. Concurrent purges also overwrite each other's `purge_grant_hash`.
   - Simpler replacement: Delete `purge_grant_hash`, `purge_grant`, `kv::purge_grant_hash`, and the `purge-grant` `PUT`. Call `kv::purge` directly with the `Deleting` revision, then `api.delete`.

2. **[medium] [confirmed] Cross-holder idle-agreement polling protocol for L2 cache eviction**
   - Locations: `crates/cdn/src/retention.rs:473-595`
   - Extra machinery: `Prewarm::idle` polls every other range holder via `used_of` (bounded `tokio::spawn` fan-out with `MAX_IDLE_ASKS = 16`, `ASK_EVERY` throttle, post-restart `uptime < self.window` linear scan of `inventory_sorted()`, `sources.holders.is_empty()` branch, `waits()` heuristic, and a shared `idle: Absent` map mirroring `Holding::excused`) before evicting an idle artifact.
   - Why unnecessary: L2 is a cache backed by authoritative S3. Under storage pressure (`retention.rs:612+`), each holder already evicts in-use artifacts locally without consulting peers. A cache miss simply refetches from S3. The cross-holder protocol only avoids refetching a cold artifact once during handoff or asymmetric eviction.
   - Simpler replacement: Make idle eviction local per holder using only local `Usage` and window (matching pressure eviction). Remove `used_of` RPCs, `ASK_EVERY`, `out`/`waits` restart heuristics, and the `idle: Absent` map. (Requires updating `docs/spec/cdn_idle.tla`.)

3. **[medium] [confirmed] Duplicate `RETAINED` mirror table and redundant non-collector `HEAD`s in CDN GC**
   - Locations: `crates/cdn/src/gc.rs:106,129-175,270-345,363-390`
   - Extra machinery: Every owner (collector and non-collector) maintains a separate local `StorageEngine` (`store`) mirroring every retained hash (`RETAINED` = `b'r'`), scans every key in every owned range every 1s (`PASS`), diffs `state.retained` vs `retained`, writes added/removed `RETAINED` keys to `store`, and calls `origin.head()` on release and again in `settle()` so non-collectors notice when the collector deleted the version and drop their copy.
   - Why unnecessary: `self.engine` already holds the authoritative ref keys, and `sweep()` (`gc.rs:415`) already catches missed releases and orphans. The non-collector's `settle()` `origin.head()` only cleans up a duplicate record for an object it will not delete.
   - Simpler replacement: Keep `state.retained` in memory only (dropping `RETAINED` writes from `store`; `sweep()` covers restarts) and record/head/settle `RELEASE` entries only on the collector (`self.collects()`).

4. **[low] [confirmed] Brittle double-scan + 100ms wall-clock check in `Collector::releasable`**
   - Locations: `crates/cdn/src/gc.rs:219-240`
   - Extra machinery: `releasable()` scans the hash prefix twice in a row and checks `began.elapsed() < CHECKS` (100ms), assuming membership change + bootstrap + two commits + rebuild takes >100ms.
   - Why unnecessary: This works around `StorageEngine` not exposing a quarantine/health generation or read guard. A 100ms wall-clock check is a scheduling-pause heuristic, not a safety invariant.
   - Simpler replacement: Expose a monotonic health/quarantine epoch (or hold the engine's read gate across `scan`), replacing the double-scan and `CHECKS` timeout with a single scan + epoch check.

5. **[low] [confirmed] Open-coded Cron delete reply duplicating `Actors::purge`**
   - Locations: `crates/compute/src/actors/serve.rs:212-239` vs `serve.rs:127-156`
   - Extra machinery: Cron's delete arm manually repeats the same `admitted -> host.delete -> Redirect / failed` reply mapping that `Actors::purge` already provides for D1 and KV.
   - Simpler replacement: Call `self.purge(&actor, admitted, Vec::new()).await`.

---

### 1.2 Single-Impl Traits, Dead Seams & Decoupling for Its Own Sake

1. **[high] [confirmed] Single-impl `Hook` trait in `reconciliation/drain.rs`**
   - Locations: `crates/lib/src/reconciliation/drain.rs:135,160,175,276,290,330,345`
   - Extra machinery: `pub trait Hook: Send + Sync` has exactly one impl (`Ranged`) in all of `crates/` (not even tests add another). `left`, `validate`, `completed`, and `ranged_with` all pass `&[Arc<dyn Hook>]`, and `ranged_with` boxes an `Fn` closure per dataset into `Ranged::directory`.
   - Why unnecessary: `validate_ranged_selection` (`drain.rs:220`) already hardcodes ranged-dataset rules via `datasets::capabilities::ranged_datasets(service)`.
   - Simpler replacement: Delete `Hook` and `Arc<dyn Hook>`. Use `Ranged` directly until a non-ranged dataset needs custom drain logic.

2. **[medium] [confirmed] Zero-production-caller `CacheTier<K>` and `Limited<K>` in `health/fallback.rs`**
   - Locations: `crates/lib/src/health/fallback.rs:210,238,258`
   - Extra machinery: `CacheTier` is only referenced in `crates/lib/tests/unit/health/fallback.rs:174,177,187`. `Limited` is only referenced in `crates/lib/tests/unit/health/protection.rs:150` (and its doc comment). `CacheTier` also introduces `pub type Locate<K> = Box<dyn Fn(&K) -> (String, Vec<u8>) + Send + Sync>`.
   - Simpler replacement: Move test-only helpers out of `crates/lib/src` or delete until a second product adopts them.

3. **[medium] [confirmed] Generic `SourceChain<K>` / `Tier<K>` framework with 1 production consumer**
   - Locations: `crates/lib/src/health/fallback.rs:52,63,104`
   - Extra machinery: Generalizes over `?Sized + ReadKey`, `Arc<dyn Tier<K>>`, and `Coalescer<(String, Vec<u8>), Landed>`, but only `crates/cdn/src/artifact_transfer.rs:921,940,984,1119-1249` uses it.
   - Simpler replacement: Keep coalescing/metrics/limiter primitives in `health::protection` and keep the concrete tier walk in `cdn/artifact_transfer.rs` until a second product (such as KV/B-27) actually needs it.

4. **[medium] [confirmed] Dead-seam `ControlSaved` trait in `relay`**
   - Locations: `crates/relay/src/membership/control/disk.rs:141,149` (imported in `control.rs:65`, `actor.rs:15`, `server.rs:21`)
   - Extra machinery: `pub(super) trait ControlSaved` with 1 impl in the entire repo (`Saved`). Not used for `cfg(madsim)`, not a pluggable backend, not even mocked in tests.
   - Simpler replacement: Move `state`, `open`, and `validate` to inherent methods on `Saved` and delete `ControlSaved`.

5. **[medium] [confirmed] Unbounded zero-payload `()` channel in `volume`**
   - Locations: `crates/volume/src/lib.rs:192,202,318`
   - Extra machinery: `tokio::sync::mpsc::unbounded_channel::<()>()` connects `repairs()` back to the main `select!` loop solely to call `session.report()`.
   - Simpler replacement: Pass a `Clone` handle calling `session.report()` directly into `repairs()`, or use `Arc<tokio::sync::Notify>`.

6. **[medium] [confirmed] `Services` fat trait in `compute/sandbox.rs` (1 prod impl)**
   - Locations: `crates/compute/src/sandbox.rs:363,455` (constructed once at `compute/src/lib.rs:212`, 7 unit-test stubs)
   - Extra machinery: Multi-method `async_trait` platform façade used purely to mock unit tests.
   - Simpler replacement: Use `ClientServices` directly (or narrow per-op seams in tests) and drop `Arc<dyn Services>` dispatch in production code.

7. **[low] Single-impl test-stub traits across `compute` and `volume`**
   - `crates/volume/src/cold/mod.rs:106` — `cold::Placement` (1 prod impl `Cells`, 4 test stubs).
   - `crates/volume/src/repair.rs:59` — `repair::Peers` (same prod impl `Cells` split into a second `async_trait`, 4 test stubs).
   - `crates/volume/src/alarms.rs:27,31-34` — `Wake` trait + `Gateway(Arc<Client>)` newtype wrapping `Client::invoke_actor` (1 prod impl, 2 test stubs).
   - `crates/compute/src/actors/host.rs:40` — `Placement` trait with no-op default `fn failed(...) {}` (1 prod impl `Cells`, 2 test stubs).
   - `crates/compute/src/sandbox.rs:356` — `HostChannel` single-method trait (1 prod impl `Gate`, 1 test stub `Memory`).
   - Simpler replacement: Prefer concrete types in production code; inject narrow closures or local test harnesses where unit tests truly need stubs.

8. **[low] [likely] Borderline single-impl traits in `crates/lib`**
   - `crates/lib/src/relays.rs:108` — `LocalControlSource` (`OnceLock<Arc<dyn LocalControlSource>>` on `Hub`; 1 prod impl `Control` in `relay`). Exists only to break the `lib`↔`relay` crate cycle.
   - `crates/lib/src/cdn.rs:248` — `Origin` (`Arc<dyn Origin>` wrapping `Arc<dyn ObjectStore>`; 1 prod impl `cdn::s3::S3`, 7 test fakes).

---

### 1.3 Stacked Retries, Fallbacks & Coordination

1. **[high] [confirmed] Stacked S3 retries masking permanent errors**
   - Locations: `crates/lib/src/cdn.rs:556-572,954,1054,1134`, `crates/lib/src/s3/object.rs:30-37`, `crates/lib/src/s3.rs:41-46`
   - Extra machinery: `Publisher::upload` wraps `self.origin.put(...)` in `cdn::retry` (`ATTEMPTS = 4`). Underneath, `S3::put` uses `object_store::AmazonS3` configured with `RetryConfig { max_retries: max_attempts - 1, retry_timeout: attempt_timeout_ms * max_attempts }` (default 3 × 30s = 90s). `S3::put` collapses every `put_checked` failure (including auth/permission/invalid bucket) to `StorageError::Unavailable`, which `upload` maps to retryable `Error::Unavailable`.
   - Impact: Up to 4 × 3 = 12 S3 attempts (~6 min per object), including permanent errors.
   - Simpler replacement: Let `object_store` own S3 retries (single layer) and preserve `PermissionDenied`/`Unauthenticated`/`NotSupported` as non-retryable `Error::Invalid`.

2. **[high] [confirmed] Multiplicative nested retry + CAS loops in `deploy` and `d1`**
   - Locations: `crates/lib/src/deploy.rs:506,973-1029`, `crates/lib/src/d1.rs:37,195-236`
   - Extra machinery: `deploy::transact` loops `0..PLANS` (16), calling `snapshot` and `cdn::retry(|| bulks.commit(...))` (4 attempts). `snapshot` itself loops `0..PLANS` (16) calling `cdn::retry(|| read(...))` (4 attempts) per key. Worst case is 16 × 16 × 4 = 1,024 reads per key + 16 × 4 = 64 commits. `d1` repeats the outer `0..PLANS` × `cdn::retry` pattern on `list` and `commit`.
   - Simpler replacement: Keep one outer retry/timeout budget or separate transient transport retries from CAS-conflict replanning so attempts add instead of multiply.

3. **[medium] [confirmed] Double exponential backoff loop around `Reconciler` in `Artifacts::rebuild`**
   - Locations: `crates/cdn/src/artifact_storage.rs:188-235`
   - Extra machinery: Constructs a `Reconciler` (`burst: 1`, `refill: 60s`, `base_backoff: 1s`, `max_backoff: 60s`), then wraps `reconciler.pass()` in a second hand-rolled backoff state machine (`wait`, `not_before`, `healthy_since`, `HEALTHY_FOR = 3600s`, `REBUILD_AT_MOST = 3600s`) because `Reconciler` resets backoff after a successful rebuild.
   - Simpler replacement: Move post-success stability/flapping backoff into `Reconciler` (or drop `Reconciler` here and keep one loop).

4. **[medium] [confirmed] Sequential voter fan-out wrapped by `cdn::retry`, ignoring `bedrock-leader`**
   - Locations: `crates/lib/src/cdn.rs:854-888,1099`, `crates/lib/src/http.rs:183-199`, `crates/api/src/lib.rs:30`
   - Extra machinery: `WriteApi::commit` calls `http::send_first`, which probes each address sequentially with `API_TIMEOUT = 10s` on unreachable/503 responses and ignores the `bedrock-leader` header returned by `bedrock-api`. Callers wrap `bulks.commit` in `cdn::retry` (4 attempts), multiplying per-voter timeouts (3 × 10s × 4 = 120s).
   - Simpler replacement: Jump directly to the `bedrock-leader` hint on 503 and cap total wall-clock timeout across the retry loop.

5. **[medium] [likely] In-engine quarantine-narrowing record persisted on failing storage**
   - Locations: `crates/lib/src/health/storage.rs:46-52,400-445,590-592`, `crates/lib/src/storage/rocksdb.rs:606`
   - Extra machinery: Writes `health:quarined` + `health:quarined:{start}-{end}` revision records best-effort into the quarantined engine itself, even though RocksDB cannot identify which keys a damaged block held and `Rebuild` already falls back to full `Reinitialise` when spans are missing, outside L2, > `MAX_SPANS` (8), or > `MAX_WIDTH` (50%).
   - Simpler replacement: Keep only if non-RocksDB adapters routinely produce bounded L2 spans worth saving across restarts. Otherwise whole-instance quarantine + full rebuild eliminates a fragile partial-state protocol.

6. **[low] [confirmed] Synthetic dummy key read in `Intake::due` to infer narrowed quarantine**
   - Locations: `crates/lib/src/relays/client/intake.rs:41-54`
   - Extra machinery: After checking `target.engine.health().is_ok()`, issues `target.engine.get(&l2_span(start, end).start)` solely to probe whether a narrowed quarantine covers that scope.
   - Simpler replacement: Query `StorageHealth::ranges(...)` directly in memory.

---

### 1.4 Reinvented Plumbing & Redundant Internal Work

1. **[high] [confirmed] Hand-rolled arena doubly-linked lists while `lru` sits unused in `kv/Cargo.toml`**
   - Locations: `crates/kv/src/storage.rs:82-308`, `crates/kv/Cargo.toml:14`
   - Extra machinery: ~120 lines of pointer/index bookkeeping (`List`, `Links`, `nodes: Vec<Option<Entry>>`, `free`, `ns_slots`, `ns_free`, `plan_gen`, `mark`, plus duplicated `*_global` and `*_ns` ops). Meanwhile `lru.workspace = true` is in `[dependencies]` but only used in `crates/kv/tests/unit/storage.rs:208`.
   - Simpler replacement: Either use two `lru::LruCache` instances, or if the custom arena is kept intentionally for zero-alloc reverse scans with victim skipping, move `lru` to `[dev-dependencies]` and collapse the duplicated `global`/`ns` helpers into one trio.

2. **[medium] [confirmed] Redundant encode/clone/validate/probe on relay replication hot path**
   - Locations: `crates/lib/src/relays/cache.rs:212-265,297`, `crates/lib/src/relays/replay.rs:116-130`
   - Extra machinery: `Hub::publish()` clones `Event` for `persist_replay` while encoding `pb::Event` for `recent`, then `append_batch` re-validates, re-encodes, and hashes it. `Replay::append_batch()` calls `self.engine.get(&record_key)` for every incoming event even when `!state.records.contains_key(&id)`. `Hub::read()` decodes/verifies/validates `Event` from replay and immediately re-encodes it into `EncodedEvent`.
   - Simpler replacement: Skip `engine.get` when `!state.records.contains_key(&id)` (unless per-write disk verification is intentional) and pass already-encoded protobuf bytes / `EncodedEvent` across `publish()`/`persist_replay`/`read()`.

3. **[low] [confirmed] Hand-rolled text/binary codecs where `prost` or `serde_json` are already deps**
   - `crates/volume/src/cold/db.rs:86-116,503-519` — space-delimited hex `Catalog` codec and `\n`-delimited `encode_version`/`decode_version` (splits wrongly if an ETag/version contains `\n`).
   - `crates/volume/src/cold/meta.rs:18-44` & `crates/volume/src/store/spans.rs:113-141` — manual big-endian length-dispatch packing.
   - `crates/lib/src/auth.rs:154-169` — bit-by-bit IEEE CRC-32 loop (`0xEDB8_8320`) and custom base62 encoder (minor, off hot path, avoids `crc32fast` dep).

4. **[low] [likely] Repeated full-file SHA-256 re-hashing in `ArtifactStorage::held_verified`**
   - Locations: `crates/cdn/src/artifact_storage.rs:473-487,505-545`
   - Extra machinery: `held_verified()` re-reads and re-hashes every listed artifact from disk on each readiness call (already noted by `// ponytail:` at line 471).
   - Simpler replacement: Track per-artifact verification timestamps/generations in `Held` if readiness polls hit disk heavily.

---

## Part 2: Architecture & Structural Refactors (First Pass)

These are boundary, reader-load, and duplication cleanups separate from over-engineering:

### Top Multi-Concern Files to Split
- `crates/compute/src/sandbox.rs` (1,493 lines) — split into `sandbox/{host,compiled,sql}.rs` and move `Workers` gRPC shell out.
- `crates/lib/src/cdn.rs` (1,504 lines) — extract `Bulks`/`Changes`/`Error`/`retry` to a neutral module (currently `d1.rs:19` and `deploy.rs:36` import from `crate::cdn`, so non-CDN errors format as `"invalid cdn publish"`), then split into `cdn/{chunk,origin,s3,schema,client}.rs`.
- `crates/lib/src/replication/quorum.rs` (1,489 lines) — split into `quorum/{membership,log,actor,service}.rs`.
- `crates/cdn/src/artifact_transfer.rs` (1,192 lines) — split into `feed.rs` and `retrieval.rs`; move `Retrieval::retrieve` orchestration out of the tonic handler.
- `crates/cdn/src/retention.rs` (983 lines) — extract `usage.rs` and `readiness.rs`.
- `crates/compute/src/actors/storage.rs` (930 lines) — extract `storage/guard.rs` and `storage/vfs.rs`.
- `crates/gateway/src/lib.rs` (917 lines) — extract gRPC handlers (`service.rs`) and auth/freshness state (`auth.rs`).
- `crates/volume/src/cold/db.rs` (899 lines) — split `cfg(not(madsim))` SlateDB and `cfg(madsim)` in-memory backends into `slate.rs` and `mem.rs`.
- `crates/kv/src/namespaces.rs` (776 lines) — separate Axum routes/DTOs from Quicksilver directory CAS logic.
- `crates/volume/src/serve.rs` (768 lines) — move gap-skip append retry and bounded heartbeat-ending batching out of gRPC handlers.

### Domain Modeling & Paired Booleans
- `crates/gateway/src/sockets.rs:37-38` — replace `closing: bool` + `draining: bool` with `ConnPhase { Open, Draining, Closing }`.
- `crates/compute/src/actors/host.rs:501` (`Awake`) & `crates/compute/src/sandbox.rs:829,926` (`Gate`) — unify split live/stopped flags into single transitions.
- `crates/relay/src/membership/control/disk.rs:76-86` — replace raw `u32` magic values (`0`, `8`, `10`) for `Retry.failure` with an explicit enum rejecting unknown codes.

### Duplication & Boundary Leaks
- `crates/lib/src/transport/tls.rs:566` (`unix_now`) and `crates/lib/src/admin.rs:151` (`RuntimeTimer::now`) duplicate `crate::wall_ms()` and `crate::monotonic_now()`.
- `crates/lib/src/s3/object.rs:104` and `crates/lib/src/cdn.rs:26-27` leak `axum::body::Bytes` and `axum::http::StatusCode` into non-HTTP APIs.
- `crates/gateway/src/d1.rs:306-330` and `crates/kv/src/namespaces.rs:740-757` duplicate Cloudflare v4 JSON response envelopes with minor drift.
- `crates/kv/src/operations.rs:376-435` duplicates lookup/read/decode between `get_value` and `get_metadata`.
- `crates/compute/src/sandbox.rs:1401` and `crates/compute/src/builtin/d1.rs:494` duplicate JSON↔SQL conversion with subtle blob-encoding divergence.
- `crates/volume/src/serve.rs:52-54` and `crates/volume/src/cold/flush.rs:25-27` duplicate the `16`/`1` `cfg(madsim)` concurrency knob.
- `crates/lib/src/d1.rs:245-247` and `crates/lib/src/deploy.rs:1052-1054` duplicate private `unavailable(status)`.
- `crates/relay/src/membership/control/disk.rs:343-361` vs `:412-430` repeats live-byte budget checking.
- `crates/cdn/src/artifact_transfer.rs:230-350` repeats control-channel client setup three times.
- `crates/lib/src/admin.rs:146-178` vs `http.rs:106-114` separates madsim-safe `RuntimeTimer`/`RuntimeSleep` from `http.rs`'s `http1::Builder`.
- `crates/kv/src/operations.rs:759-775` defines a local `node_score`/`preferred_node` instead of using `bedrock_lib::placement`.
- `crates/gateway/src/lib.rs:494-556` mixes forwarded and entry branches in `Actors::invoke`.
- `crates/compute/src/actors/host.rs:421` duplicates `Notify` wait blocks in `alarms()`.

---

## Part 3: Legitimate Complexity (Do NOT Simplify)

- **Volume actor tombstones & `DELETE_GRACE`** (`crates/volume/src/store/claims.rs:37-91`, `crates/volume/src/cold/flush.rs:308-348`): Prevents ID reuse and rejects stale claims from lagging holders.
- **CDN GC versioned `delete_version` + `grace_s > RETAIN_WITHIN`** (`crates/cdn/src/gc.rs:76-85,363-390`): Prevents deleting bytes uploaded by a concurrent publish.
- **`Deleting` → actor tombstone → record removal ordering** (`crates/kv/src/namespaces.rs`, `crates/lib/src/d1.rs:274-335`): Prevents lagging replicas from resurrecting deleted namespaces or databases.
- **Writer `cleanup` recovery-lease boundary** (`crates/lib/src/replication/writer/recovery.rs:124-179`): Prevents pruning records needed by an in-flight recovery or retry replay.
- **Gateway `Dispatch` guard** (`crates/gateway/src/actors.rs:47-88`): Prevents retrying an actor event after a send that may already have dispatched.
- **Relay upward freshness asks** (`crates/lib/src/relays/fresh.rs`): Age-accumulating asks without clock comparison prevent partitioned relays from claiming freshness.
- **Real architectural seams:** `StorageEngine`, `NamespaceFactory`/`NamespaceDatabase`, `CacheStorage`, `Executor`/`Instance`, `Sandbox`/`Loaded`, `Bulks`, `Holdings`, `Restore`, `Reconcile`, `Policy`/`Machine`, `ValidatedWrite`, and `EncodedEvent`.
- **Workspace hygiene cleared:** Zero binary-to-binary deps, zero `HashMap`/`HashSet` in `src/`, low-cardinality Prometheus labels, single execution layer in `compute`, generic `relay` and `api`, and clean `cfg(madsim)` determinism boundaries.

---

## Suggested First Slices (Deletion-First, Highest ROI)

1. **Remove `purge_grant_hash` round-trip** in KV purge (`kv/namespaces.rs`, `compute/actors/serve.rs`, `lib/kv.rs`).
2. **Fix stacked S3 retries & permanent error classification** in `lib/cdn.rs` and `lib/s3/object.rs` (plus `bedrock-leader` handling in `WriteApi::commit`).
3. **Break nested retry × CAS loops** in `lib/deploy.rs` and `lib/d1.rs`.
4. **Delete dead-seam traits & test-only prod exports**: `reconciliation::drain::Hook`, `health::fallback::{CacheTier, Limited}`, `relay::ControlSaved`, and `volume::lib::held_tx/held_rx`.
5. **Simplify `cdn` retention/GC**: drop the `RETAINED` mirror table + non-collector `HEAD`s in `gc.rs`, and evaluate dropping cross-holder idle-agreement polling in `retention.rs` (with `docs/spec/cdn_idle.tla`).

---

## Part 4: Deep Deletion Pass (Question the Requirements)

Second read-only pass against `b714f6fa199e930ec76d0dd57d21f129ffef0ebd` with zero overlap against Parts 1–2. Every item below asks: **what happens if we straight-up delete this part, step, RPC, wire field, or knob?**

### 4.1 Protocol Steps & Extra Round-Trips

| Severity | Confidence | Part to delete / simplify | Exact cost of deleting it | Simpler replacement |
|---|---|---|---|---|
| `high` | `confirmed` | **CDN `AsPeers` tier** (`crates/cdn/src/artifact_transfer.rs:979,1221`) — re-asks the exact same `placement::owners` list with `held_only=false` after `Holders` (`held_only=true`) just missed. | On a simultaneous cold miss from N non-holder nodes, each node fetches S3 once (still coalesced per node and bounded by `S3_FETCHES`) instead of serializing behind two extra 10s owner RPCs. | Delete `AsPeers`. Go straight from `Holders` to `FromS3`. |
| `medium` | `confirmed` | **Relay sibling interest-sharing & lingering** (`crates/lib/src/relays/siblings.rs:39`, `MAX_INTERESTS = 4096`) — shares every subscriber's `Follow` interests, computes `lowest()`, and holds dead siblings' interests until `until`. | After a sibling relay crashes, failing-over subscribers do one cold follow/bootstrap from upstream. Membership and readiness are unchanged. | Siblings share only `Members` and `Ready`. Delete `Shared`, `lingering`, `lowest()`, `interests()`, and `MAX_INTERESTS`. |
| `medium` | `confirmed` | **Separate `Fresh` ask/answer/age protocol** (`crates/lib/src/relays/fresh.rs:120`) — polls every 5s over the *same* control stream that already sends `PROGRESS` ticks and `IDLE = 30s`. | Zero safety loss if the `(dataset, namespace, head)` + age signal moves onto existing `PROGRESS` ticks. (Do not drop the signal entirely.) | Piggyback head/age on `PROGRESS` / upstream `Range` push. Delete `fresh::Asks`, `waiting`, `REUSE`, and ask/id correlation. |
| `medium` | `confirmed` | **Recursive multi-tier `Cells::walk` / `Relay.Cells`** (`crates/gateway/src/cells.rs:92`, `docs/spec/cells.tla`) — upper-tier Gateways recursively walk `1..tier` relays to discover cell relays. | Adding/replacing a cell updates the region topology record/config instead of walking live session edges. | Read `cell -> relay addresses` from the existing region topology/config record and call `Routes` directly. |
| `medium` | `confirmed` | **Optional CDN in-memory `L1` cache tier** (`crates/cdn/src/artifact_storage/l1.rs:1`, `artifact_transfer.rs:1116`) — third `CacheStorage` ahead of L2, when Gateways already cache `ASSET_CACHE_MB = 256` in memory and L2 uses foyer/OS page cache. | Hot reads that miss Gateway pay one L2 hit + SHA-256 check on the CDN node. No correctness or availability impact. | Delete `l1.rs` and the `L1` `Tier<Get>`. |
| `medium` | `confirmed` | **Volume `Cold::holding` 100ms `BEHIND_WAIT` polling loop** (`crates/volume/src/cold/read.rs:90`) — pre-reads `seq_in` from S3 and polls every 100ms while lagging. | **Keep the `seq >= flushed` check** (required for minimum-revision reads). Deleting only the polling loop returns retryable `Unavailable` or falls back immediately instead of holding RPCs open polling S3. | Check meta once; on lag, refresh catalog once and fall back / return `Unavailable`. |
| `low` | `confirmed` | **Volume `handover` 60s `moved()` polling loop** (`crates/compute/src/actors/volume/handover.rs:92`) — polls all 3 old slots every `HEARTBEAT` waiting for S3 flush. | None on correctness (keep `importable()` and wait for flush before `import()`). | Wait on a single flush/notify RPC to the old DC's first-slot maintainer instead of polling all 3 slots. |

*(Cross-holder idle-agreement polling / `cdn_idle.tla` / `Used` RPC is already captured in Part 1.1 #2; deleting it also removes `Used` from `artifact.proto`, `Ages`, and `PrewarmState.asked`/`out`/`refs`.)*

### 4.2 Protos, RPCs, Wire Fields & Whole Modules

1. **[medium] [confirmed] Delete `Event.stream` + `replication::stream()`** — `crates/lib/proto/replication.proto:10`, `crates/lib/src/replication.rs:25,74`. Set only at `writer/leader.rs:353` and `control/disk.rs:463`. Zero logic/filter readers across `crates/*/src/` (only byte-size accounting at `relays/cache.rs:269`, `writer/leader.rs:446`). Reserve tag 3.
2. **[medium] [confirmed] Delete `Event.epoch`** — `crates/lib/proto/replication.proto:12`, `crates/lib/src/replication.rs:29`. Set only at `writer/leader.rs:357` and `control/disk.rs:465`. Zero readers across `crates/*/src/` except byte-size accounting at `writer/leader.rs:448`. Reserve tag 5.
3. **[medium] [confirmed] Delete `Volume.Release` RPC** — `crates/lib/proto/volume.proto:17`, `crates/volume/src/serve.rs:458-471`. Identical request/response to `Append`, checks `entries.last().kind == RELEASE`, then calls `self.append(request).await`. Exactly 1 caller (`crates/compute/src/actors/volume/state.rs:279`). Send `RELEASE` via `Volume.Append`.
4. **[medium] [likely] Collapse `ArtifactTransfer.Fetch` and `Retrieval.Retrieve`** — `crates/lib/proto/artifact.proto:12,27,44-57`, `crates/cdn/src/artifact_transfer.rs:765,1013`. Nearly identical messages both streaming `Chunk` through the same `feed().chunks()` + `cut()` pipeline; differ only in `held_only`, `read`, and caller allow-list. Careful: keep fan-out disabled for `cdn` callers to prevent loops.
5. **[low] [confirmed] Delete duplicate `bedrock.volume.HashSpan` and `bedrock.volume.Change`** — `crates/lib/proto/volume.proto:33,51,164,166`. Byte-identical to `bedrock.replication.Span` and `bedrock.replication.Change`, which `volume.proto:2` already imports.
6. **[low] [confirmed] `deployments::held()` fetches artifact bytes on `HEAD`** — `crates/gateway/src/deployments.rs:310-317`. Single caller (`:283`) calls `get_artifact_range(..., 0..1)` just to turn `Option<Bytes>` into `bool`. Use a lightweight existence check instead.
7. **[low] [confirmed] `crates/compute/src/sandbox/test.rs` compiled into production** — `crates/compute/src/sandbox.rs:84` (`pub mod test;`). Zero references in `crates/compute/src/`. Gate behind `#[cfg(any(test, feature = "..."))]` or move under `tests/support/`.

### 4.3 Speculative Config Knobs & Unnecessary Polling Loops

1. **[medium] [confirmed] `RocksDbOptions.{block_cache_mb, write_buffer_mb, max_background_jobs}`** — `crates/lib/src/storage/rocksdb.rs:44-50,87-96`. Zero callers outside `crates/lib/tests/unit/storage/rocksdb.rs:99-101`. Replace struct with `strict: bool`.
2. **[medium] [confirmed] `MembershipSettings.max_moving` per-service map** — `crates/lib/src/node.rs:189,212-213,256-260`. Always default `16`, yet validated and plumbed through `cell.rs`, `membership.rs`, and `placement.rs`. Replace with `const MAX_MOVING: usize = 16;`.
3. **[medium] [confirmed] `ReplaySettings.priorities` dataset map** — `crates/lib/src/node.rs:228`, `crates/relay/src/lib.rs:54`, `crates/lib/src/relays/replay.rs:27,371,425,438`. Zero uses outside its unit test; always empty (`0` for all datasets). Delete it.
4. **[medium] [confirmed] `replication::writer::Settings.{max_tail_bytes, batch_bytes, flush_entries}`** — `crates/lib/src/replication/writer/types.rs:92-121`. Never overridden even in unit or sim tests. Turn into internal `const`s.
5. **[medium] [confirmed] `ApiConfig.bulk_max_bytes`** — `crates/lib/src/node.rs:319-320,406`, `crates/api/src/lib.rs:69-71,139,222,229`. Unnegotiated knob: `compute` and every crash/sim test hardcode `1 MiB`, so changing it breaks publishers. Make it a shared `const`.
6. **[medium] [confirmed] `volume` unconditional 10 Hz `flush()` and `alarm_loop()` polls** — `crates/volume/src/lib.rs:279-311`. Both wake every 100ms even when idle. Use `sleep_until` + `Notify` for `flush()`, and next-due-alarm / assignment-change wakeup for `alarm_loop()`.
7. **[low] [confirmed] `S3Config.{max_attempts, attempt_timeout_ms}`** — `crates/lib/src/s3.rs:33-36,42-47`. Only varied in 2 unit tests; every crash/sim harness repeats literal `3` and `30_000`. Hardcode constants in `s3/object.rs`.
8. **[low] [likely] `websockets::Limits` 12-field duplicated config surface** — `crates/lib/src/websockets.rs:17-48`. Duplicated on both `ComputeConfig` and `GatewayConfig`. Make wire/protocol bounds shared `const`s and keep only operator-tuned capacity knobs if needed.

---

## Part 5: Volume Deletion Deep-Dive & Generalized Deletion Assessment

Read-only trace of every deletion path inside `crates/volume` and every caller above it on `origin/main` (`b714f6fa199e930ec76d0dd57d21f129ffef0ebd`).

### 5.1 Real Edge Cases & Bugs Found in `crates/volume`

1. **[medium] [confirmed] Orphaned cold-tier data after first-slot move + `DELETE`**
   - Locations: `crates/volume/src/cold/flush.rs:322-328,335-347`, `crates/volume/src/cold/restore.rs:8-9`
   - Non-first-slot cells call `store.unindex()` without deleting the actor's keys from their range DB. If a deleted actor's first slot moves from cell A to cell B before A purges it, A unindexes its `gone/` entry, B scans its empty prefix, sees 0 keys, and unindexes its `gone/` entry. Cell A's data and meta keys are orphaned forever. Retired split/merge DBs also have no deletion path.

2. **[medium] [confirmed] Non-atomic `save_and_commit` + `bury` in `Store::install`**
   - Locations: `crates/volume/src/store/recovery.rs:252-262,349-378`, `crates/volume/src/store/reads.rs:31,85,134`
   - `install()` commits the merged claim (with `deleting.is_some()` and `committed >= deleting.seq`) and only *then* calls `bury()`. A crash between lines 252 and 261 leaves a non-tombstone claim with a committed `DELETE` on disk. `recover()` does not bury it, and `reads.rs` only checks `claim.deleted.is_some()` (via `buried()`), not `deletes(&claim)`.

3. **[medium] [likely] Crash window in #2 can leak a `DELETE` entry into cold flush / truncate**
   - Locations: `crates/volume/src/store/log.rs:188-249,508,564-625`
   - After the crash above, `recover()` marks the unburied actor dirty. Neither `pending()` nor `truncate_and()` guards against `deleting`. A flush before the next `append` would flush the `DELETE` into S3 and truncate it from the slot log, causing a later `bury()` to fail with `missing(delete.seq)`.

4. **[low] [confirmed] Stale `alarm/` index keys retained forever for `MOVE`d actors**
   - Locations: `crates/volume/src/store/alarms.rs:112-126,164,195,212`
   - `alarm_key()` checks `!claim.released` but not `claim.moved.is_some()`. After `MOVE` commits, the `alarm/` row stays in RocksDB until a range `clear()`, so every `due_alarms()` scan reads the row and loads the claim just to skip it.

5. **[low] [confirmed] Global scans on `gone/` and `alarm/` indexes**
   - Locations: `crates/volume/src/store/claims.rs:43-58`, `crates/volume/src/store/recovery.rs:33-43`
   - `expired()` and `clear()` both scan the entire `gone/` or `alarm/` prefix across all ranges and slice fixed byte offsets (`13` for `gone/`, `14` for `alarm/`) to filter by hash in Rust.

6. **[low] [confirmed] Zero `deleted_at_ms` bypasses `DELETE_GRACE`**
   - Location: `crates/volume/src/cold/flush.rs:310`
   - A `DELETE` with `committed_at == 0` expires on the very next flush tick instead of waiting `DELETE_GRACE`.

7. **[low] [confirmed] `bury()` transiently adds a deleted actor to `self.alarms` if `repaired`**
   - Locations: `crates/volume/src/store/recovery.rs:285`, `crates/volume/src/store.rs:287-289`
   - `install_tombstone()` keeps `tomb.repaired |= repair`, and `save_and_commit()` calls `self.heal(actor)` unconditionally even when `new.deleted.is_some()`.

8. **[info] [confirmed] Disk wipe / repair cannot resurrect a deleted actor unless all 3 slots are wiped**
   - Locations: `docs/spec/volume.tla:235-245,268-286`, `crates/volume/src/store/recovery.rs:163`, `crates/volume/src/repair.rs:270-276`
   - Tombstones copy even from `repaired` peers, and `repair.rs` clears local data before refetching without serving.

### 5.2 Caller Divergence Above Volume (`compute`, `kv`, `d1`, `cron`, DOs)

| Product | State / Record | Grace | Wire encoding on `Actors::invoke` | Record removal |
|---|---|---|---|---|
| **KV** | `kv/namespaces/{id}` (`Active`/`Deleting`, `deleting_at`, `purge_grant_hash`) | 20 min, checked on *both* `kv` and `compute` (`wall_ms()` skew risk) | `kv::Request { Operation::Purge(true), purge_grant, directory_min_revision }` | CAS delete at grant revision (retries regenerate grant hash and re-invoke `Actors`) |
| **D1** | `d1/{id}` (`Active`/`Deleting`) | None | `pb::HttpRequest { method="DELETE", body=revision }` | Unconditional delete (`expected: None`) |
| **Cron** | `worker/{id}/cron` (`arming/`/`{id}`/`deleting/{id}`) | None | `cron::Request { worker, revision, delete: true }` | Conditional `transact` delete if still `deleting/{id}` |
| **Durable Objects** | None (`storage.deleteAll()` only clears `_cf_KV`) | N/A | None | No actor-level tombstone or reclamation path exists |

Additional caller issues:
- **[confirmed]** Three completely different delete formats are multiplexed onto `Actors::invoke` (`crates/compute/src/actors/serve.rs:189-243`), decoded by trial-and-error `prost::Message::decode`, with Cron copy-pasting `Actors::purge` (`serve.rs:220-241` vs `127-155`).
- **[confirmed]** `Error::Deleted` on normal invoke is D1-only (`serve.rs:269-275`). KV and Cron fall through to `Status::unavailable("volume: the actor is deleted")`.
- **[confirmed]** `ActorHost::delete` swallows `release(storage)` errors (`crates/compute/src/actors/host.rs:222`).

### 5.3 Can One Generalized Deletion System Replace This?

**Above Volume: Yes.** Replace the three ad-hoc `Actors::invoke` delete branches and copy-pasted `purge` logic with one `Actors.DeleteActor` RPC:

```protobuf
message DeleteActorRequest {
  Actor actor = 1;
  uint64 min_revision = 2;
  bytes token = 3; // optional product-specific token (only if KV keeps a grant)
}
message DeleteActorReply {
  Holder holder = 1;
  bool redirect = 2;
  int32 code = 3; // 0 = deleted (idempotent on >=2 tombstones)
  string message = 4;
}
```

Single flow on `compute` (`actors/serve.rs`): require `GATEWAY` caller -> dispatch `admit_delete(actor, min_revision, token)` by `Kind` -> call `self.host.delete(actor)` once -> handle `Error::Deleted` uniformly by `Kind` on normal `invoke`. Only record location, admission policy (grace/owner), and final record removal stay product-specific.

**Inside Volume: Partially.**
- **Worth unifying:**
  - Fold `bury()` into `install()`'s single write batch (and check `deletes(&claim)` in `recover()`) to eliminate the non-atomic crash window.
  - Add a cold-DB prefix-purge / retirement GC queue so moved non-first-slot copies and retired split/merge DBs are actually deleted.
  - Share range-sharded key layout / hash filtering for `alarm/` and `gone/`, and reject `claim.moved.is_some()` in `alarm_key()`.
  - Share log+overlay prefix drop between `truncate_and` and `skip`.
- **Do NOT unify:**
  - Key-level `OverlayRecord { value: None }` (reversible value masking on `truncate_tail`) vs. permanent actor `DELETE` tombstones.
  - `truncate` / `owed` / `RELEASE` / `MOVE` (log compaction and ownership transfer, not erasure).
  - Permanent `claim.deleted` tombstones (required for ID fencing even after cold bytes are gone).
