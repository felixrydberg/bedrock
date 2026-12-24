# Unified Distributed Metadata & KV Architecture

> Customer KV's writes, storage and reads are specified in
> [stateful actors §8 KV](statefull/v2.md#8-execution-workers-and-products-on-actors) (decision 16, #126 / S-18):
> one built-in Compute actor per namespace, acknowledged by its volume-slot SSD quorum. This document covers the
> pushed-data protocol (Quicksilver, CDN) and the shared storage and recovery contracts.

## 1. Overview

A globally distributed, S3-backed key-value platform inspired by Cloudflare Quicksilver v2.

The platform initially supports two datasets:

- **Quicksilver:** Critical infrastructure metadata, including deployment routing, D1 ownership, Durable Object placement, KV namespace ownership, and system configuration.
- **KV:** Customer key-value stores, one `kv` actor per namespace (`statefull/v2.md` §8).

They run as separate binaries: `bedrock-quicksilver` (Quicksilver, subscribed through regional relays into L1/L2
buckets) and `bedrock-kv` (customer KV's REST API and per-cell value caches, with no virtual buckets or dataset
subscriptions; it uses the cell's relays only for membership). Decision 15 moves Auth and API-key checks to
`bedrock-gateway`, and it wins where this document places them in `bedrock-quicksilver`. Auth serving is deferred until Gateway exists; Quicksilver no longer hosts or places it.

Storage engines are interchangeable through a common Rust abstraction.

### High-Level Architecture

```text
          Authoritative Home Writers
                     |
       Per-Namespace Materialized SlateDB State
            + Retained Events
                     |
          Global Replication Network
                     |
         +-----------+-----------+
         |           |           |
       EU DC       US DC       APAC DC
         |           |           |
      Relays      Relays       Relays
         |           |           |
      L1 + L2     L1 + L2      L1 + L2
      Cluster     Cluster      Cluster
         |           |           |
       StorageEngine Abstraction
                 |
              RocksDB

              L3: S3 Storage
       Materialized State + Events
```

Each cell independently manages its caches, shard assignments, and node health. A datacenter is one cell by default; large sites run several (see §9 Cells).

## 2. Logical Data Model

The logical hierarchy is:

**Dataset → Namespace**

```text
Dataset: quicksilver
  Namespace: infrastructure
  Namespace: deployments      (deploy control plane records, B-50)

Dataset: kv
  Namespace: customer-123/store-A
  Namespace: customer-123/store-B
  Namespace: customer-456/store-A
```

### Dataset

Defines default policies for:

- Replication
- Cache retention
- Durability
- Priority
- Resource budgets
- Storage engine selection

Each dataset uses its own storage-engine instance on each applicable node.

### Namespace

Represents an isolated KV store with:

- Unique identifier
- Home region
- Storage and API quotas
- Permissions
- Optional policy overrides

Namespaces share their dataset's local storage instance.

Application bindings reference existing namespace IDs.

There are no exposed application-level shards. Regional L2 hash-range partitioning remains an internal implementation detail.

## 3. Replication Policies

| Policy | Propagation | Regional L2 storage |
|---|---|---|
| `global` | All eligible datacenters | Working set + recent changes |
| `on_demand` | Active subscribers only | Requested data |
| `full_replica` | All eligible datacenters | Complete namespace |

These push policies apply to Quicksilver; Auth serving awaits Gateway. Customer KV has no push policy (`statefull/v2.md` §8).

**Global** means all eligible datacenters receive updates, but older, unpinned data may be evicted.

**On-demand** means only active subscribers receive updates, starting from their first read. Auth does not use it: Gateways follow the whole namespace (decision 15).

**Full-replica** requires every eligible datacenter to retain the entire namespace distributed across L2 nodes.

Global propagation and complete regional retention are different guarantees.

## 4. Dataset and Namespace Policies

Effective policies are resolved through:

1. Dataset defaults
2. Optional namespace overrides
3. Node safety and resource constraints

Both L1 and L2 respect these policies.

Example:

```json
{
  "dataset": "quicksilver",
  "namespace": "infrastructure",
  "replication": "full_replica",
  "cache": {
    "l1_recent_window_seconds": 60,
    "l2_eviction": false,
    "pinned_prefixes": [
      "critical/ownership/",
      "critical/routing/"
    ]
  }
}
```

Pinned records are protected against normal cache eviction. Under `full_replica` nothing is evicted from L2, so pins keep
critical records in each node's L1.

## 5. Docker Deployment

Each component is its own binary, all built on the shared `lib` crate.

| Binary / role | Responsibility |
|---|---|
| `bedrock-api` | Authoritative writes and sequence ordering |
| `bedrock-relay` | Replication fan-out, replay and cell membership |
| `bedrock-quicksilver`, role `l1` | Per-node local cache of Quicksilver |
| `bedrock-quicksilver`, role `l2` | Cell-wide Quicksilver spread over relay-assigned hash ranges |
| `bedrock-kv` | Customer KV: REST API, per-cell value caches and namespace management, no virtual buckets |

`l1` and `l2` can coexist in one `bedrock-quicksilver` process. Relays run as their own process on a few machines per cell.
Customer KV runs in its own `bedrock-kv` process so tenant load cannot take down Quicksilver
(`feature-drafts.md` §4 decision 12); the L1/L2 bucket model in this document applies to Quicksilver, not customer KV.

### Requirements

- Docker deployment by default.
- `network_mode: host` for low-latency networking.
- Host NVMe bind mounts for database storage.
- ext4 or XFS filesystems.
- Configurable CPU, memory, and disk budgets.
- Database files survive container restarts.
- Bare-metal deployment remains an option.

Example:

```yaml
services:
  platform:
    image: platform:latest
    network_mode: host
    volumes:
      - /mnt/nvme/platform:/data
    restart: unless-stopped
```

## 6. Pluggable Storage Engine

All local storage is accessed through a Rust `StorageEngine` abstraction.

The following components must remain independent of the chosen adapter:

- Replication protocol
- L1/L2 cache management
- Regional relays
- Recovery orchestration
- S3 persistence

### StorageEngine Interface

The interface provides:

- `get`, `put`, `delete`
- Atomic batches and transactions
- Prefix and range iteration
- Consistent snapshots and restoration
- Namespace eviction and range deletion
- Atomic replication revision tracking
- Storage statistics and disk usage
- Structured I/O and corruption errors
- Storage health and availability information

### Storage Adapters

| Adapter | Implementation | Advantages |
|---|---|---|
| `RocksDbAdapter` | Rust `rocksdb` crate | Mature LSM implementation, configurable compaction |

Adapter-specific operations may use different implementation strategies. Unsupported capabilities must be explicitly reported rather than silently approximated.

### Storage Error Contract

A missing key is a normal lookup outcome, not a storage failure.

A suitable Rust interface is:

```rust
enum StorageError {
    IoError,
    Corruption,
    Unavailable,
    Unsupported,
}

type StorageResult<T> = Result<T, StorageError>;

// Ok(Some(value)) = key found
// Ok(None)        = key not present locally
// Err(error)      = storage failure
```

Production errors should also carry sufficient diagnostic information to identify the affected engine, database, file, or partition when available.

This distinction is important because a cache miss should trigger normal fallback, while corruption should additionally trigger storage-health handling.

## 7. Storage Instance Layout

Each dataset has its own storage-engine instance per applicable node.

```text
Machine A (L1 + L2 + Relay)

StorageEngine: quicksilver
  l1/{namespace}/{key}
  l2/{hash}/{namespace}/{key}      # {hash}: big-endian 64-bit hash, so an owned range is one contiguous span
  meta/{namespace}/...

StorageEngine: kv
  l1/{namespace}/{key}
  l2/{hash}/{namespace}/{key}      # {hash}: big-endian 64-bit hash, so an owned range is one contiguous span
  meta/{namespace}/...

StorageEngine: relay
  replay/{dataset}/{namespace}/{revision}
  cursor/{stream}/...
```

L1 and L2 share their dataset's local engine instance but use different logical keyspaces.

Relay replay history uses a separate instance.

This provides:

- Independent dataset compaction.
- Separate memory and storage budgets.
- Easier monitoring and eviction.
- Isolation between customer KV and Quicksilver.
- Fewer instances than one database per customer.

L1 and L2 within one dataset still share that instance's compaction and I/O resources.

**Failure isolation:** A corrupted database instance must be isolated from other dataset instances where possible. Since L1 and L2 share an instance, a database-level failure may temporarily affect both layers on that machine.

Internal cache partitioning or additional engine instances can be introduced later to reduce this failure domain.

## 8. Shared Replication and Sequences

Both datasets use the same event format.

**Sequence:** the only replication counter. It orders authoritative changes within one namespace, starting at 1, and
reflects authoritative commit order. Other sections call it the namespace revision, or the revision.

There is no dataset-wide or stream-wide counter. Each dataset has separate logical stream pools, but streams are only
roads: a node merges every stream it receives, and ordering, gap detection and resume all use the per-namespace
sequence.

```text
quicksilver-0
  infrastructure seq 408 → SET placement/A
  infrastructure seq 409 → DELETE placement/B

kv-0
  store-A seq 550 → SET foo
  store-B seq 12  → SET bar
```

An event contains:

```json
{
  "dataset": "quicksilver",
  "namespace": "infrastructure",
  "stream": "quicksilver-0",
  "sequence": 408,
  "epoch": 7,
  "committed_at": 1761400000000,
  "operation": "SET",
  "key": "d1/123/owner",
  "value": "eu-node-7"
}
```

A bulk (#76 / B-09c) is one event that changes many keys of one namespace in one revision. It has no `key` or
`value`; `changes` lists each key with its new value, or none for a delete. A range stream carries only the changes
of its range, and a range with none of them receives coverage for that revision alone. A replica applies its share
and the revision in one batch, so every key of a bulk is visible or none is. `bedrock-api` takes bulks on
`POST /v1/{dataset}/{namespace}` up to the configured `bulk_max_bytes`; a caller splits a larger write.

Replicas must:

- Detect missing sequences.
- Ignore duplicates.
- Apply updates in order.
- Atomically persist applied sequences with data changes.
- Recover missing history from relays or authoritative storage.

A subscriber resumes by exchanging heads: on reconnect the relay sends the latest sequence per namespace in the
subscribed hash ranges, and the node requests what it has not applied. This also covers namespaces created while it was
disconnected.

A delete travels as an ordered `DELETE` event like any other change. The stream needs no separate tombstone records,
because events apply strictly in order. Deletes are recorded locally only where a node must answer "not found"
without a network round trip (the KV read path's negative caching).

Independent namespaces do not require shared total ordering.

## 9. Datacenter L1/L2 Architecture

Each datacenter operates an independent caching cluster.

### L1 — Per-Node Cache

Every leaf has a local cache containing:

- Recently requested records.
- Recent replication updates.
- Explicitly pinned records.

An optional memory layer sits above the local storage engine.

For globally replicated datasets, leaves maintain a recent-update window before ordinary eviction rules apply.

### L2 — Datacenter-Wide Cache

L2 is distributed across participating machines in contiguous ranges of a 64-bit hash of `(dataset, namespace, key)`
(`feature-drafts.md` §4 decision 13). The cell relays assign the ranges and publish them as the placement directory.

```text
US Datacenter

Cell Relays (assign ranges, publish the directory)
      |
      +-- [0x0000…, 0x4000…) → Nodes 1, 3
      +-- [0x4000…, 0x8000…) → Nodes 2, 4
      +-- [0x8000…, 0xc000…) → Nodes 3, 1
      +-- [0xc000…, end)     → Nodes 4, 2
```

Each node may serve its own L1 cache and assigned L2 ranges.

Range assignments differ independently between cells.

Each range has R owners, in distinct failure domains when possible, for regional redundancy.

- **Directory.** The relays' majority membership publisher writes `range/{start}` entries into the same
  `membership/{service}.{cell}` namespace as membership. Each entry lists the range's owners as `populating`, `ready` or
  `leaving`. Every node subscribes to it and routes locally; relays are never on the read path.
- **Assignment.** A joining member takes ranges, splitting the largest where needed, until its share matches its capacity.
  A member removed after the grace period has its ranges reassigned. Draining members get nothing new, and a bounded
  number of ranges move at once.
- **Handoff.** Relays push each range to its new owners, bootstrap it, and mark an owner `ready` once it has acknowledged
  the writer's head, so handoffs wait while the writer is unreachable, except one
  whose target head was already fixed. A `leaving` owner keeps serving until every new owner is `ready`; then its relay revokes the range, and the
  node confirms the revoke against its own directory view before deleting the range and compacting the span.
- **No majority.** Placement freezes: nothing moves or is revoked, and nodes keep serving what they hold.

For `global`, L2 holds the regional working set.

For `full_replica`, L2 must retain complete namespace coverage.

### Failure-Aware Placement

Regional L2 placement tracks:

- Node availability.
- Storage health.
- Range ownership and handoff state (the placement directory).
- Available replica copies.
- Applied namespace revisions.

An unhealthy node must not remain advertised as a valid source for unavailable data.

Membership comes from the streams nodes hold to their cell relays: relays merge their connected-node lists and publish them as a
replicated namespace, with a grace period so a relay failover is not seen as nodes leaving. A member is a node that is receiving
updates; one cut off from every relay is not advertised as a source. Each node also keeps a local per-peer circuit breaker
fed by the outcome of real requests, and routes around peers that are failing it. Views converge but can briefly disagree,
so there is no global placement epoch: a node rejects requests for ranges it neither owns nor is leaving, and the caller tries the next candidate.
When every candidate looks unhealthy, requests are still attempted (fail open).

### Cells

A cell is a self-contained cluster: its own membership, placement directory, L2 and relays. It is the unit of scaling and failure isolation.

- A datacenter is one cell by default. No fixed bucket count caps a cell; its size is chosen for blast radius, since a bad
  deploy or relay bug takes down one cell. Large sites split into several cells.
- Relays per cell grow with the node count (minimum 3, since membership publication needs a majority; B-12), so connections and egress never sit on one machine.
- Each cell has its own placement directory. Cells do not know each other's ranges.
- Reads stay inside the cell, except customer KV misses, which go to the namespace's actor.
- Cells apply revisions independently. A client moved between cells uses minimum-revision reads so it never sees an older value.
- Losing a cell moves its traffic to cold caches elsewhere. Misses are coalesced at each receiving node, and shared read capacity (S3, namespace opens, recent-state reads) has bounded concurrency and queues per cell to absorb it; there is no global deduplication across nodes.
- Moving client traffic between cells is out of scope for now.

The L1/L2 bucket model in this document applies to Quicksilver and CDN; Auth serving awaits Gateway. Customer KV has no
buckets (`statefull/v2.md` §8).

```text
            Home writer
                 |
           EU top relays
          /             \
   FRA DC relays      STO cell relays   (single-cell DC: no DC tier)
    /         \             |
cell-a relays  cell-b relays   L1/L2
    |              |
 L1 + L2        L1 + L2
 (own ranges)   (own ranges)
```

## 10. Regional Relays

Regional relays replicate the pushed datasets, Quicksilver and CDN. Customer KV uses them only for membership:
`bedrock-kv` subscribes to no dataset, so none of the replication, subscription or cache-miss duties below apply to it.

Responsibilities:

- Persistent upstream connections.
- Downstream replication fan-out.
- Namespace subscription tracking.
- L2 range assignment, handoffs and the placement directory.
- Node health and replica revisions.
- Recent event replay.
- Cache-miss coordination.
- Locality-aware source selection.
- Failed-node detection and cache redistribution.

Multiple relays run in each datacenter for redundancy.

### Relay Tiers

Relays form a tree: home writer → region top relays → optional DC relays → cell relays → nodes.
The writer sends each event once per region; each cell receives it over a short link.

- Tiers are static config. Each relay has a `tier` and an ordered list of upstreams; an upstream must be in a higher tier, so there are no loops.
  A DC tier is only needed when several cells share a building, so events cross the WAN once.
- The downstream dials and the upstream pushes. A subscriber sends its subscriptions and cursor, and live events are pushed over that
  connection. Gaps and reconnects pull the missing range from the replay log. Upstreams keep no list of who is below them.
- Every node and every CDN process holds one long-lived connection to a relay in its cell, with one logical stream per channel.
- Failover walks the upstream list and resumes from the cursor. Duplicates and gaps are handled by the ordered applier.
- Subscriptions propagate up the tree with counts, so a tier only receives namespaces that someone below it wants.
- Fan-out is routed by `(namespace, hash range)`: L2 events go to the range's owners, not to every node. Cell relays push each
  subscriber the interests the placement directory gives it. This includes `global` data and `full_replica` data such as
  Quicksilver, which is spread across each cell's L2 ranges (§3), never held whole on one node.
- Each event is encoded once and shared by all subscribers. A subscriber whose bounded queue fills is disconnected and catches up from replay.

### Two Independent Relay Channels

#### A. Replication Replay Log

A bounded event cache indexed by:

`dataset / namespace / revision`

Example:

```text
quicksilver/infrastructure
  rev 408 → SET d1/123/owner
  rev 409 → DELETE node/456

cdn/deployments
  rev 550 → SET path/d1/index.html
  rev 551 → DELETE ref/{sha256}/d0
```

Lagging nodes request missing revisions from nearby relays before falling back to authoritative history.

Retention depends on:

- Available disk space.
- Dataset priority.
- Event age.
- Preferred replay window.
- Configured storage budgets.

Old history may be evicted when durable recovery remains possible.

Relays must accurately advertise which contiguous revision ranges are available.

#### B. Cache Fills

There is no separate cache-fill broadcast channel. Fills never travel up the relay tree.

An older cache fill must never overwrite a newer value or an applied delete. A fill carries the sequence its source
had applied, which must be at least the receiver's own applied sequence for the namespace. The receiver inserts it
only when its current applied sequence exactly matches the fill's source sequence; until then it waits, or drops the
fill like any fill under load. If the receiver has advanced beyond that sequence, it discards the fill, even if it
accepted the fill earlier. Later events then apply on top in order.

### Relay Failure Handling

If a relay's local storage becomes unavailable:

- Continue forwarding live updates when safe.
- Disable unavailable local replay ranges.
- Redirect catch-up requests to other relays.
- Rebuild its replay cache from future updates or valid retained history.

A relay must not acknowledge durable ownership of data based solely on its disposable replay cache.

## 11. Quicksilver Global Update Sequence

Example: a D1 database changes ownership.

1. The authoritative writer commits the change.
2. A namespace revision is assigned in commit order.
3. The update enters the durable Quicksilver stream.
4. The replication network distributes it globally.
5. Regional relays cache recent events.
6. Relays fan out updates to eligible leaves.
7. Leaves apply changes through their storage adapter.
8. Applied revisions are committed atomically.
9. Leaves acknowledge progress.

Quicksilver is `full_replica`: every datacenter keeps the complete namespace across its L2 nodes, so a lookup that misses
L1 is one hop inside the cell while local L2 is healthy. If local L2 is unavailable, the lookup can fall through to healthy
peers, the home region, or L3.

Critical ownership transitions use fencing epochs.

## 12. Customer KV Write Sequence

See `statefull/v2.md` §8: writes go through the Gateway to the namespace's `kv` actor.

## 13. Customer KV Read Sequence

See `statefull/v2.md` §8: optional L1, the cell value cache, then the namespace's `kv` actor.

## 14. L3 — Atomic Materialized State and Retained Events

The generic API writer commits directly to a per-namespace SlateDB database in S3
(#11 / B-11; explicit protocol replacement, 2026-10-30). One atomic engine batch
stores the original retained events, resolved SET/DELETE state and metadata,
namespace revision and original committed_at, retry key/result/fixed expiry,
and an optional represented Raft index/term. Standalone writes await remote durable
flush before acknowledgement. Buffered engine apply alone is not durable commit.

Engine manifests, WAL and SSTs live under {dataset}/{namespace}/state/. There is
no separate raw S3 journal, published/ object, pruned/ object, archive migration
or compatibility path. Bedrock progress and event-trim metadata are rows inside
the database. Engine sequence numbers are not Bedrock namespace revisions; a
progress record is not a native SlateDB checkpoint.

Event history and retry protection have independently configurable time windows,
both defaulting to 24 hours. Preserve original event bodies, commit timestamps and
fixed retry expiry. Logical expiry is enforced immediately on reads, even when
physical rows remain. Event-triggered asynchronous cleanup removes expired rows
without losing resolved state and meters failures independently of completed
writes. There is no idle namespace polling; physical cleanup may wait for activity
or an explicit operation. Preserve native compaction, checkpoint/reference protection
and GC, including the engine's internal maintenance tasks while handles are open.

### Recovery Contract

1. Open the namespace's fenced engine handle and recover remote-durable database state.
2. Validate the coherent state/revision/time and retry records before readiness.
3. Read recent original events from retained database rows for stream resumption.
4. For an obsolete cursor, install a consistent live-key view and revision atomically
   through the pushed replica's adapter, then resume strictly after that boundary.

Startup never reconstructs current state by replaying a separate raw journal.
Missing referenced objects, corruption and unavailability are explicit errors;
only an absent application key is Ok(None). Native block checksums protect ranged
SST reads. Single-key reads use indexed storage rather than a whole namespace scan.
Local pushed `StorageEngine` and CDN artifact `CacheStorage` retain their existing contracts.

### Raft Integration (#75 / B-09b)

B-09b runs the writer as a fixed-voter Raft group (`docs/spec/raft_writer.md`). In
`quorum` mode it acknowledges after majority-fsynced commit before SlateDB
persistence; in `durable` mode, after persistence too. It batches committed entries
through the same atomic operation with represented index/term. Keep its committed not-yet-durable tail for
retry lookup and recovery; never renew retry expiry during replay. Fence stale
publishers as well as stale proposals.

A native recoverable checkpoint is separate from namespace progress. Truncate a
Raft prefix only when that checkpoint covers every namespace affected by the prefix,
including closed namespaces, and recovery metadata records cutoff index, term and
membership. Track committed, buffered, remote-durable and reader-visible positions
separately (`Writer::positions` in `lib/replication/writer.rs`).

## 15. Storage-Agnostic Fault Tolerance

The platform must recover from local storage failures independently of the storage adapter.

**Core principle:** A failed L1/L2 cache should reduce performance or local cache availability, not disable the entire node.

Routing, network replication, peer discovery, and recovery should continue operating whenever the process and network remain healthy.

### 15.1 Failure Detection

Storage adapters distinguish:

- Successful reads.
- Keys not present locally.
- I/O failures.
- Corruption.
- Storage unavailability.

Errors are reported to a shared storage-health manager.

The health manager tracks:

- Dataset and engine instance.
- Affected cache layer.
- Affected hash range or key, if identifiable.
- Error frequency.
- Current health state.
- Recovery attempts.

### 15.2 Failure Isolation

When a storage failure occurs:

1. Identify the affected storage instance or partition.
2. Mark the affected data source unhealthy.
3. Stop routing requests to the damaged cache.
4. Continue operating unaffected dataset instances.
5. Redirect affected requests to healthy sources.
6. Schedule cache rebuilding.

Prefer the smallest safe isolation boundary.

If the storage adapter cannot determine whether corruption is limited to an individual key, the system must conservatively quarantine the affected database instance or a larger verified failure domain.

Corruption must not be treated as an ordinary cache miss.

### 15.3 Automatic Read Fallback

Normal read hierarchy:

```text
Local L1
   ↓
Regional L2
   ↓
Healthy Regional Peers
   ↓
L3: Home Region / S3-Backed Storage
```

When a tier fails, bypass it and continue through the hierarchy.

The system must avoid repeated attempts against known-unhealthy sources until they are eligible for health rechecks.

Fallback sources must satisfy the request's revision and freshness requirements.

A healthy but outdated replica is not automatically a valid replacement.

### 15.4 Regional Relay Recovery

Regional relays maintain node health and cache-location information.

When a leaf or L2 holder becomes unavailable:

1. Mark its affected assignments unhealthy.
2. Identify healthy nodes containing the data.
3. Redirect requests to those nodes.
4. Update regional cache placement.
5. Schedule rebuilding or repopulation.

Directory entries use health information to avoid routing to failed holders. A request that still reaches an outdated owner is rejected by that owner and retried elsewhere.

### 15.5 L2 Range Redistribution

If an L2 node fails (removed from membership after the grace period), joins or drains:

1. The relays' assignment writes the affected ranges' new owners as `populating`.
2. Each new owner's relay pushes the range and bootstraps it from authoritative materialized state plus tail.
3. Verify integrity and required revisions.
4. The publisher marks the owner `ready` once it has acknowledged the head.
5. Any `leaving` owner keeps serving until every new owner is `ready`, then is revoked and deletes the range.

For ordinary caches, ranges without a ready owner may temporarily fall through to L3.

For `full_replica`, loss of required coverage must be reported as degraded until rebuilding restores the configured redundancy and completeness.
Each cell relay reports it per dataset (`full_replica_complete_ratio`, `full_replica_redundant_ratio`,
`full_replica_degraded`; B-40). An owner counts only when it holds the range as `ready` or `leaving`, the rule nodes
serve by, is connected to a cell relay, still carries the dataset and its storage for it is healthy, so a lost node is
degraded at once rather than after the grace period. `populating` owners never count. Redundancy expects as many holders
as placement can give a range: R, or the number of `ready` `l2` members carrying the dataset when fewer.
While a relay has no validated view of the directory, it reports the dataset degraded with nothing confirmed held.

### 15.6 Automatic Cache Rebuilding

Affected caches can be discarded and recreated.

Recovery may involve:

- Reinitializing a corrupted storage instance.
- Restoring individual keys.
- Rebuilding individual L2 hash ranges.
- Replaying recent namespace revisions.
- Restoring snapshots from S3.

The recovery coordinator operates above the storage engine, using the common storage abstraction.

Rebuilt entries are not made available until they pass integrity and freshness validation.

### 15.7 Granular Recovery

Prefer recovery at the smallest practical logical level.

| Failure | Preferred recovery |
|---|---|
| Missing cached key | Fetch key from healthy source |
| Corrupted cached entry | Quarantine and refetch if safely identifiable |
| Failed L2 range | Reassign and repopulate the range |
| Corrupted storage instance | Recreate instance and restore required cache state |
| Failed local disk | Bypass disk and reconstruct on replacement storage |

Physical storage-block recovery is optional and engine-specific.

The generic replication layer should not depend on the ability to repair engine-specific SST blocks or internal pages.

### 15.8 Data Integrity

Recovered records must be validated using:

- Checksums.
- Namespace revisions.
- Writer epochs.
- Ordered `DELETE` events, replayed strictly after the snapshot boundary.
- Verified snapshot boundaries.
- Authoritative freshness requirements.

A corrupted or stale value must never overwrite a newer, verified value.

Deleted records must not reappear because an outdated peer supplied an earlier snapshot.

Checksums detect many forms of corruption, but do not by themselves prove that a value is the latest authoritative version.

### 15.9 Durability Separation

L1 and L2 caches are disposable.

They can be recreated from healthy peers and authoritative history.

However, **authoritative writers and durable logs are not disposable caches**.

A home-writer storage failure must trigger protected recovery or failover using:

- Durable committed history.
- Writer epochs.
- Leadership fencing.
- Verified recovery state.

No replacement writer may acknowledge new writes until authoritative ownership and required committed history are established.

### 15.10 Service Availability

If the KV dataset's local storage fails, the Quicksilver dataset should continue operating when its own storage and dependencies remain healthy.

Similarly, a failed relay replay database should not unnecessarily stop the relay's network-forwarding functionality.

The system should isolate recoverable component failures without assuming that all engine failures can be contained inside a running process.

## 16. Cache Lifecycle and Eviction

Every datacenter independently manages cache retention.

| State | Meaning |
|---|---|
| HOT | Cached in memory and local storage |
| WARM | Retained locally, not in memory |
| COLD | Evicted locally; recoverable elsewhere |
| UNHEALTHY | Local data cannot currently be trusted |
| REBUILDING | Cache is being restored and validated |

Eviction considers:

- Access frequency.
- Record age.
- Storage pressure.
- Dataset priority.
- Namespace policy.
- Active subscriptions.

Unhealthy data is excluded from routing until verified recovery succeeds.

`global` permits ordinary eviction, while `full_replica` requires complete regional coverage.

### Customer-KV value cache (#86 / B-38)

The cell value cache is memory only (user decision 2026-12-06): values expire within the 60-second cache TTL, so a
disk tier would add an engine and health handling for little reuse. A value is HOT while cached; evicted or never
admitted, it is WARM while a count-min frequency sketch still remembers its reads, and COLD once decay forgets them.
Every lookup counts as a read. While the process budget and the namespace's share have room, every fill is admitted.
Under pressure a fill is admitted only if its key was read more often than every unexpired entry it must displace:
the least recently used entries for the budget, the namespace's own for its share. A newer revision replaces a cached
key only when it fits its namespace's share and passes the frequency check for any additional eviction victims;
otherwise, the resident revision remains. Older revisions never replace newer ones.
There is no recent-update window, because customer KV receives no push stream.

Metrics, with no namespace labels: `kv_value_cache_lookups{result}`, `kv_value_cache_admitted`,
`kv_value_cache_rejected{reason=frequency|share}`, `kv_value_cache_evicted{reason=expired|pressure|share}`,
`kv_value_cache_bytes` and the `kv_read_seconds` histogram.

### Hot-key spreading (#88 / B-41)

A key's preferred cache is the first ready, healthy member in rendezvous order. A hot key would overload that one
cache, so each caller also counts its own reads per key in a decaying count-min sketch (`Spread` in
`lib/relays/sources.rs`). Both read paths do this: the REST front in `bedrock-kv`, and the Worker binding's
`bedrock_lib::kv::get`, which no production code calls yet. A key whose reads return a value at least 50 times per
second at that caller is spread over its first `1 + rate / 50` ranked caches, at most 4. Each read goes to the cache
this caller has the fewest calls in flight to, and ties rotate. The rest of the ranked list stays behind it for
fallback. Load and heat come only from the caller's own traffic: there is no heartbeat and no extra reply field, so a
key that is hot only across many callers is not spread (user decision 2026-12-12). The threshold of 50 is a starting
value, not a measurement. The benchmark (`tests/sim/tests/kv_hot_keys.rs`) assumes a cache that serves about 143 reads
per second; real caches are still to be measured.

The sketch takes 512 KiB per process (four rows of 16,384 counters for this second and the last; user decision
2026-12-17). It only overestimates, by about the caller's reads per second divided by 16,384, so cold keys start to look
hot at about 800,000 reads per second at one caller.

Reads that find nothing earn no heat. Caches do not hold absences, so a missing, deleted or expired key stays on its
preferred cache, or returns there within two seconds, and that one cache coalesces its actor fetches.

Each spread cache fills from the namespace actor on its own miss, coalesced and bounded there. For a value the cache
admits, the actor sees at most one fetch per spread cache per cache window, plus one whenever a read asks for a newer
minimum revision than the cache holds. A value the cache refuses, because it exceeds the namespace's share or loses
frequency admission, is fetched again after each coalesced fetch ends. The caller cannot see a refusal, so such a key
still spreads, with at most four times one cache's fetches. The share is an eighth of the cache budget, 64 MiB by
default, so only a node with less than about 400 MB of `memory_mb` can refuse a 25 MiB value for its size.

Caches never copy values from each other, because a copy would restart the 60-second window. Reads without a minimum
revision may therefore return an older live value after a newer one, from two caches whose windows differ. This is
accepted (user decision 2026-12-12). After a hot key is deleted, such reads can also alternate between its old value and
"not found" until the last cached copy expires, up to about 60 seconds. This is accepted too (user decision
2026-12-16). `kv_actor-spread` checks that every other cache guarantee holds with two caches per key, and that no cache
serves a value longer than one window after its actor fetch. Spreading spreads reads; it adds no write capacity to the
namespace's one writer.

`GET /hot-keys` on a `kv` node's `admin_listen` lists the hot keys (#207), for operators only (user decision
2026-12-22): at most 100 keys, hottest first, each with its namespace, its base64 name, its reads per second and the
caches its next read is spread over, then those keys' namespaces with their summed rate. The sketch holds hashed
counters only, so each caller also keeps the names of its 100 hottest keys, at most about 60 KiB (user decision
2026-12-22). A namespace's rate sums its listed keys only, so it is a lower bound that can miss a namespace with many
lukewarm keys. The list is per caller, like the heat: it covers the reads this node's REST front served, so ask every
`kv` node, and Worker-binding reads from Compute do not appear. `admin_listen` has no authentication and this response
carries customer key names, so keep it on a trusted management network.

Metrics, none naming a namespace or key:

- `kv_spread_reads{cache=preferred|promoted}`: where callers send reads. `promoted` stops once no key is spread.
- `kv_spread_promotions`: how often a key's reads within one second earned it one more cache. A key that stays hot counts
  again every second, and one spread only by the previous second's heat does not count, so this is neither the caches in
  use nor the copies held.
- `kv_value_cache_extra_fills`: values a cache fetched from the actor without being the key's first-ranked cache, whether
  by spreading or failover. This measures duplication: a copy lives at most 60 seconds, so the extra copies held are at
  most the fills of the last 60 seconds. `kv_spread_reads{cache="promoted"}` divided by it is the reuse per extra copy.

Per-cache hit distribution is `kv_value_cache_lookups` per node, actor load is `read_limit_running` and `read_coalesced`
for source `kv_holder`, and latency is `kv_read_seconds`.

That `kv_holder` permit is per cell and covers holder GETs only. LISTs and writes are limited per namespace at the holder
(#223, `statefull/v2.md`), so one namespace's scans take no other tenant's places. A LIST or write over its limit is refused
at once, and `compute_kv_limit_refusals{op}` counts both.

The L1 recent-update window (`l1_recent_window_seconds`) is for pushed datasets and belongs in `quicksilver/storage`.
Nothing evicts pushed data yet (Quicksilver is `full_replica`), so the window takes effect when pushed-data eviction
exists.

## 17. Consistency and Failure Handling

The system provides:

- Ordered namespace revisions.
- Duplicate-safe replication.
- Missing-revision detection.
- Atomic data and cursor commits.
- Writer epochs and fencing.
- Deletes as ordered `DELETE` events; local not-found records only for negative caching on the KV read path.
- Cache fills only from sources at least as far along as the receiver.
- Durable snapshot and log recovery.
- Independent downstream progress.
- Minimum-revision read options.
- Automatic healthy-source fallback.
- L2 placement recovery.
- Storage-integrity validation.

### Freshness Guarantees

Global propagation remains asynchronous.

A node may temporarily observe older metadata.

Security-sensitive actions such as ownership changes and access revocations require fencing, authoritative validation, or fail-closed behavior.

Storage failure fallback must not weaken these guarantees.

---

## Core Architectural Principles

1. **Separate binaries** run Quicksilver (`bedrock-quicksilver`), customer KV (`bedrock-kv`), CDN (`bedrock-cdn`), Volume (`bedrock-volume`), Compute (`bedrock-compute`), and Gateway (`bedrock-gateway`).
2. **Dataset → Namespace** is the logical data hierarchy.
3. **RocksDB** implements the shared `StorageEngine` abstraction (`StorageEngine` stays adapter-agnostic for simulation and recovery).
4. **Each dataset has its own storage-engine instance** on applicable nodes.
5. **L1 and L2 share a dataset's local engine instance** but use separate logical keyspaces.
6. **Regional relays use separate storage** for bounded replay history.
7. **Docker with host networking and NVMe bind mounts** is the default deployment.
8. **Global, on-demand and full-replica policies** control replication and retention of pushed datasets.
9. **Every cell independently operates an L1/L2 cluster.** A datacenter is one or more cells.
10. **A tree of relays coordinates replication, cache discovery, and recent event replay.**
11. **Customer KV is one `kv` actor per namespace, read through per-cell value caches, with no virtual buckets.**
12. **S3 persists atomic namespace state and time-retained events in SlateDB.**
13. **Local cache failures trigger automatic fallback and rebuilding.**
14. **Unhealthy storage is isolated without unnecessarily disabling unrelated services.**
15. **Relays assign L2 hash ranges and hand them off when cache nodes join, fail or drain.**
16. **Recovered data is validated against revisions, checksums, epochs, and snapshot boundaries.**
17. **L1/L2 caches are disposable; authoritative durable history is not.**
18. **Replication correctness and recovery guarantees remain independent of the storage adapter.**

**Result:** A unified, globally distributed KV platform with interchangeable Rust storage engines, S3-backed durability, Quicksilver-style replication, regional caching, and automatic recovery from local storage failures.
