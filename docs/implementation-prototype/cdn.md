# CDN Implementation Plan

Build CDN on top of the existing Bedrock KV infrastructure. Reuse distributed functionality rather than implementing it again.

## 1. KV Prerequisites

The following KV implementation phases must be completed before the corresponding CDN functionality:

- **KV Phase 1:** Dataset model, replication sequences, S3 integration, and service infrastructure.
- **KV Phase 2:** Storage health, failure detection, and recovery infrastructure.
- **KV Phase 4:** Regional relays, replication streams, subscriptions, and replay.
- **KV Phase 5:** Relay-assigned L2 hash ranges, node discovery, placement, and redistribution.

KV Phase 3 (SurrealKV) and Phase 6 (advanced optimization) are not prerequisites.

The CDN will reuse KV's distributed functionality under `bedrock/lib/distributed/`, including membership, health, hash ranges, placement, replication, relays, and reconciliation.

## 2. Code Structure

```text
bedrock/
├── lib/distributed/     # Shared with KV
├── kv/                  # Existing KV
└── cdn/
    ├── artifact_storage
    ├── artifact_transfer
    ├── paths
    └── retention
```

## 3. CDN-Specific Implementation

### Artifact Storage

- Store immutable artifacts in S3 using SHA-256 hashes.
- Implement a pluggable `CacheStorage` abstraction.
- Implement Foyer as the initial cache backend.
- Support filesystem storage as an alternative.
- Maintain local artifact inventories and verify checksums.
- Support L2 storage that evicts idle artifacts, and optional unreplicated L1 caching.

### Artifact Transfer

- Implement streaming artifact transfers between storage nodes.
- Retrieve missing artifacts from S3.
- Coalesce concurrent requests for identical artifacts.
- Support retries, timeouts, and transfer backpressure.
- Keep bulk transfers separate from relay traffic.

### Regional L2

Reuse the shared L2 range placement (`kv.md` §9–10, `feature-drafts.md` §4 decisions 13 and 14).

- CDN nodes follow the `cdn` ranges their relay pushes, like Quicksilver. An artifact's content hash places its `ref/` keys in
  one range; that range's two owners in the relay-published placement directory hold the artifact, and relays deliver its
  ref keys only to them. Path rows are placed by their own key.
- L2 owners keep path rows and ref keys on disk and never evict them.
- Maintain two verified replicas per retained artifact while it is in use. Artifacts no owner of their range used (served
  or newly retained) within a configurable idle window are evicted from L2 and fetched from S3 again on the next miss; a
  holder asks the other holders before it evicts, so both agree. One that cannot answer, or that restarted within the
  window and lost its record, keeps the artifact where it is held and brings it back nowhere: an idle artifact stays out
  until a use. A restarted holder asks before it fetches what it misses, and fetches it at once when another cannot
  answer, as it may have lost its cache (`docs/spec/cdn_idle.tla`). Under storage pressure the least popular go first:
  those with the fewest reads on this node, older reads counting less (#94 / B-46). They count as idle for range
  readiness too, by choice (user decision 2026-12-17): a full new owner still becomes ready, so handoffs and drains
  finish, at the cost that the last cached copy can go while S3 is down.
  Released artifacts, and those of ranges a node no longer owns, are evicted by each holder from its own copy (#92 / B-44).
- Health reaches the relays' range assignment, so unhealthy nodes get no new ranges.
- An artifact cache that fails repeatedly is quarantined and bypassed to S3. The node then empties it and returns it to
  service without a restart, and prewarming and reads fill it again. Path rows, ref keys and their relay streams are not
  touched. The first rebuild runs at once. If the cache is quarantined again before it was in service for an hour, or the
  rebuild failed, the next one waits a minute, and each repeat doubles that, up to an hour. The node stays unhealthy while
  it waits, so a bad disk rarely gets new ranges. Emptying also drops good copies: S3 has every retained artifact, but
  while S3 is down one that no other holder has cannot be read (#222).
- Track local artifact availability independently of range ownership.
- Implement CDN-specific replica repair and range migration on top of the relay-driven handoff. A repair asks the
  range's other holders for their verified copies before S3, and a new owner counts as ready only once each artifact the
  range retains is cached, proved absent from S3, or idle (#92 / B-44) with the ref keys it had when found so. A handoff
  therefore never drops the last holder of an artifact S3 still has and that is in use; an idle one may have no holder,
  and its next read comes from S3 (#91 / B-43, [membership.md](../spec/membership.md)).
- An optional L1 (`l1_mb`, off by default) keeps artifact bytes by sha256 in memory, least recently used evicted first,
  apart from L2: retrieval reads it first and fills it, nothing else sees it, and its evictions never touch L2
  (#94 / B-46). Artifacts over the 8 MiB transfer budget (#96 / B-49) are read in chunks and never enter it. It knows no ref
  keys, so it may serve a released artifact by hash, even one collected from S3, until it evicts it or the node restarts;
  it never refills L2 or S3 from its copy. Path rows are cached by the Gateway (B-51), not here.

### Declarative Retention

Reuse KV's replication and sequencing system (§8).

- Introduce a `cdn` dataset with global retention namespaces, replicated to every region. The deploy control plane uses
  one, `deployments` (`feature-drafts.md` §4 decision 17); the CDN treats namespace names and deployment IDs as opaque. Its records are never evicted.
- There are no manifests. A deployment is two kinds of keys, written in bulk (B-09c) and split into several bulks when it
  exceeds the size cap. Callers reference the deployment only after the last bulk succeeds (`feature-drafts.md` §4
  decision 14, B-33):
  - `path/{deployment_id}/{path}` → `{sha256, content type, size}`: which artifact a URL path serves.
  - `ref/{sha256}/{deployment_id}`: keeps the artifact. Two deployments sharing a file write two ref keys and share one copy.
- An artifact is retained while any `ref/` key for it exists. Release deletes the same keys in bulks under the cap, after
  callers removed their references to the deployment.
- Reconcile desired replica counts against local inventories.
- Recover rows and ref keys through range bootstrap; there is no derived state.
- Garbage-collect S3 from one designated cell (#92 / B-44, `docs/spec/cdn_gc.tla`). The bucket is versioned and every
  upload makes a version, of the artifact and of its chunk manifest. When an artifact's last ref key leaves, the first
  ready owner of its range records the version of each current then, and after the grace deletes those versions alone,
  while its copy is proven fresh and names no ref key. The two objects are collected independently, so one left without
  the other still goes. A publish may outlast the grace: artifacts whose ref keys took more than 10 minutes to commit
  are uploaded again once they have, before the path rows, so the grace must be longer than that. A sweep records uploads nothing
  retained as released after a much longer orphan grace, and they then wait out the grace too. The collector keeps the artifacts it saw retained
  and its pending releases in a local store, so a restart, or a release while it was down, still collects within the
  grace of its restart.
- The artifact bucket must have versioning enabled and a lifecycle rule that expires noncurrent versions, for example after
  a day. Every publish writes a new version of every file, so without the rule a file that many deployments share keeps
  one copy per publish while it is retained, and after its release goes one version per grace. Bedrock checks neither.
  While versioning is suspended S3 gives uploads no version of their own, and the collector leaves those alone.
- The bucket also needs a lifecycle rule that aborts incomplete multipart uploads, for example after a day. A publish
  aborts its own upload when it fails or is cancelled; the parts a crashed publisher leaves are invisible but stored
  until the rule removes them. Bedrock does not check it.
- Enable `[gc]` only once every publisher runs a version that writes a new version of every file and uploads late ones
  again (#92 / B-44), and publishes started by older ones have ended. An older publisher reuses the version already
  stored, which the collector may have recorded as released and then deletes under the new deployment.
- Avoid globally tracking individual artifact locations.

### Deployment Integration

The CDN is a backing service and knows nothing about deployments. It provides:

- A publish client that writes a deployment's path rows and ref keys and returns only once its artifacts are stored and retained.
- Retrieval of a path row by key and of an artifact by hash.
- Prewarming on publish, readiness for a set of artifacts, and artifact garbage collection.

Workers, their static assets, deployments, activation and rollbacks belong to the Compute and deploy control plane, a client of the CDN and of
Quicksilver. It publishes before it activates. Its Gateway resolves a host or project name to a deployment UUID in Quicksilver,
then reads the path row and the artifact from the CDN.

## 4. Implementation Phases

### Phase 1 — Artifact Foundation

*Requires KV Phase 1.*

- S3 content-addressed artifact storage.
- `CacheStorage` abstraction and Foyer adapter.
- Artifact transfer and checksum verification.
- Path rows, ref keys and the publish client.
- Hash-addressed artifact retrieval (Worker and asset front ends are part of the deploy control plane).

### Phase 2 — Distributed CDN

*Requires KV Phases 2, 4, and 5.*

- Register CDN with shared relays.
- Implement global retention streams.
- Reuse range placement for artifact distribution.
- Implement two-replica L2 storage.
- Implement peer-to-peer transfers and fallback.
- Track replica availability.

### Phase 3 — Retention and Recovery

*Reuses KV replication, fault tolerance, and reconciliation infrastructure.*

- Ref-key retention.
- Automatic replica repair.
- Range migration and rebalancing.
- Coordinated eviction.
- Recovery after node and relay failures.
- Reconciliation without per-artifact global metadata.

### Phase 4 — Optimization

- Optional unreplicated L1 caching.
- Prewarming and artifact-set readiness.
- Popularity-based retention.
- Compiled Worker artifact caching moves to Compute; it uses the CDN as ordinary artifacts (#99 / B-48: one path row
  per bundle, runtime and compatibility date, under a reserved retention ID `c{key}` in `deployments`). Unlike a
  deployment's, this path row can be replaced, so a row cache must not keep it.
- Large-object and range transfers (#96 / B-49). Every artifact is stored with a chunk manifest,
  `artifacts/{sha256}.chunks`, holding one SHA-256 per 1 MiB chunk. A transfer holds at most an 8 MiB budget of one
  artifact. A larger artifact is never read whole. It is fetched, cached, served and prewarmed chunk by chunk, and each
  chunk is checked against the manifest. A fill also checks the whole SHA-256 before the artifact is listed. Retrieval
  and peer fetches take an offset and a length. A range of an artifact the node does not hold reads only the chunks it
  covers, from holders' verified copies or S3. Only the filesystem cache holds large artifacts; Foyer keeps those within
  the budget. The filesystem cache builds each large artifact's manifest from the bytes it verifies, so a holder serves
  ranges without S3. When S3 cannot be read, a node asks the artifact's holders for the manifest (`Manifest` RPC), so
  ranges and repairs go on without S3. A fill still checks the whole SHA-256; a range is then checked only against that
  holder's manifest, which is never remembered. Artifacts stored before manifests are read whole, so over the budget
  they cannot be read.
- Streaming uploads (#200 / B-49b). The caller gives each file's SHA-256, size and a source that can be opened again.
  `Publisher` checks the bytes as they pass and stores nothing that differs. An artifact over the budget is uploaded to
  S3 in 8 MiB parts, one at a time, its manifest built from the same pass and stored before the upload completes. An
  artifact over 5 GiB (`LARGEST`, which also sizes the repair timeout) is refused before any upload.
- A deploy given a wrong hash or size fails at its first upload, and no path row or ref key is written. Its deployment
  ID stays taken by the pending record, which names the hashes claimed: a deploy with corrected hashes needs a new ID,
  and the pending record stays until its deployment is deleted.
- A source must yield the same bytes each time it is opened. When ref keys commit late, the publish uploads again, and a
  source that changed since then fails it after the ref keys were written. They retain the artifacts until the deploy
  is rerun with the original bytes, or deleted with the original paths and hashes.
- Additional storage adapters.

---

## Core Principles

1. **Reuse KV's distributed infrastructure** for membership, health, relays, placement, and replication.
2. **S3 remains authoritative** for artifact bytes.
3. **L2 maintains two regional replicas** of retained artifacts in use; idle ones are evicted and refetched from S3.
4. **L1 is optional and unreplicated.**
5. **Replication streams describe desired retention and path lookups**, not artifact bytes.
6. **Relays coordinate communication**, while storage nodes transfer artifacts directly.
7. **Cache storage is pluggable**, independently of KV's storage engines.
8. **Only CDN-specific behavior belongs under `bedrock/cdn/`.**
9. **Shared infrastructure, separate data.** The CDN subscribes only to its own `cdn` dataset, never to KV datasets such as
   Quicksilver, and KV never subscribes to `cdn`.