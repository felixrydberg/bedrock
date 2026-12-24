# Relay protocol (#14 / B-17, #16 / B-18)

The Relay.Session protocol multiplexes pushed datasets over one persistent
subscription. Hello negotiates version 1 and the downstream tier (leaf, cell, DC,
region); Welcome identifies the source (writer, region, DC, cell). Live edges must
strictly increase tier. A recovery request may take one hop to a sibling, from the relay it entered, and otherwise
only goes up. It never creates a live edge. This is the sole subscription transport; the
superseded B-10 Replication.Subscribe client, service and relay bridge were removed.
The writer's ordered log and change notifications remain shared primitives.

For product data, the cell treats external relays and gateways as transport paths to the logical Writer. Only
immediate upstream endpoints are configured at the cell boundary; local cluster decisions do not depend on the
intermediate topology. Switching paths preserves dataset/namespace revisions and the Writer's original commit
times, and resumes through the existing replay or validated bootstrap protocol. Tier checks constrain live edges
to prevent loops; they confer no authority over a cell's membership, placement or drain state. That authority is
the cell's own durable relay quorum ([membership.md](membership.md)). An external outage can stall product-data
catch-up and the handoffs that wait for it (#224), but cannot require a new cell identity, control bootstrap or placement directory.

Each follow selects a namespace or a dataset hash range ([range streams](#range-streams)).
Delivery covers an inclusive consecutive revision interval per namespace, including
revisions whose payload lies outside the range. Matching original events and the
covered cursors commit atomically. Selector identity is persisted with the cursors.
Coverage never renumbers events or changes committed_at. Tick proves
connection liveness only and cannot advance applied state. Customer kv is rejected.

Replay is a disposable checksummed cache, never commit authority. Advertised ranges
are contiguous validated committed records. Eviction or disk failure removes range
claims but cannot block live fan-out. Catch-up may read peers and upstream sources.
Beyond authoritative retention, a coherent writer view is staged and checksummed;
only successful validation permits atomic installation. A bounded lease acquired
with the view protects the subsequent tail from GC through catch-up. Expiry or
disconnection aborts recovery. No readiness follows a partial or corrupt transfer.

## Range streams

#22 / B-21 (§4 decision 13, refined 2026-11-02; [membership.md](membership.md#range-handoff)).

- **Selector.** A follow selects either a namespace (membership, whole) or a dataset hash range
  `[start, end)` (`end` 0 meaning 2⁶⁴), never both. A range follow is one stream carrying every namespace of the
  dataset. Events keep their namespace and per-namespace revision. Coverage is per namespace: a delivery notes how
  far each namespace it touches is covered, so namespaces without writes add nothing. The subscriber keeps one
  covered revision per namespace and resumes with that table. Each ranged dataset has a fixed namespace set in code
  (`placement::namespaces`): `quicksilver` has `infrastructure`, `auth` has `keys` and `cdn` has `deployments`
  (decision 17). Auth is not currently placed by Quicksilver; its namespace remains available to the generic writer and
  relay contracts for future Gateway work. The writer rejects any other namespace of these datasets. This is the
  model's constant `Namespaces`.
- **Pushed ranges.** A relay pushes each leaf subscriber its full owned range set per dataset, tagged with the
  directory revision it was derived from. The ranges and revision come from the same atomic applied snapshot. The subscriber follows the ranges added. A range dropped from the set is
  the revoke: the subscriber confirms it against its own directory view, then unfollows and deletes the range, or
  refuses and reports a mismatch. Narrowing a held range after a split keeps its coverage if that was validated.
  Otherwise the kept part recovers from a fresh baseline before it serves, whether or not it has data (#219).
- **New ranges.** A range without a stored position always starts with a recovery, in every namespace, and holds nothing
  until that is confirmed (#225). The subscriber cannot tell a range that is new to it from one the directory already lists
  it as ready for: its disk may have been replaced, wiped for a rebuild (#227) or left without a position by a split. In a
  new cluster the recovery installs an empty baseline at revision 0. Relays keep no baselines of these datasets and forward
  the recovery to the writer, so a new range waits while the writer is unreachable. The marker that a range is held only says which ranges
  have local data, so that a restart resumes them and a revoke deletes them.
- **Bootstrap.** Each namespace of the range bootstraps at its own boundary under its own lease and installs
  atomically. Readiness requires every namespace confirmed and caught up.
- **Relays.** A relay follows a dataset whole (`[0, 2⁶⁴)`) from its upstream as soon as one subscriber follows it
  by range, and never also by namespace. It starts each subscriber's range in every namespace of the dataset. A range
  follow's `from_namespaces` entry of 0 asks for a fresh baseline; a namespace without an entry starts at 1.
- **Follow ids.** A relay numbers each `Follow` it sends upstream, and the upstream stamps that number on the
  follow's deliveries, bootstraps and head announcements. Frames already sent for a follow the relay ended still arrive after its
  next follow began, so the relay drops deliveries and bootstraps of follows it ended rather than taking them as a coverage
  gap, and does not take the head they announced as known (follows.tla).
- **Readiness.** The relay reports a subscriber ready for a range only after it processed every pushed set and
  then acknowledged through the head, so an acknowledgement from before a pending revoke never counts.
- **Known heads.** That head must be the writer's (#224). A relay that restarted or lost its upstream has at most a
  lower bound, such as the end of its replay log, and an owner that reached only that may lack writes the old owners
  have. The writer announces each namespace's head at the start of a follow, 0 without writes, and each relay passes it on
  in `ReplayRange`. `floor` marks a head that is only a lower bound; the relay announces again when that changes. A relay
  forgets that it knows a head when the follow or the upstream session ends. Meanwhile it fixes no new target,
  so a new owner without one waits; `leaving` owners keep serving and ready owners stay ready. A target already fixed stays:
  it was the writer's head, so a handoff that reaches it may finish during the outage. A subscriber's own readiness
  (`Session::ready`) still accepts a lower bound, so a node that restarts during an upstream outage returns to service if its
  relay has one to announce. A relay that has none, such as one restarted with an empty replay cache, announces no head, and
  the node stays unready until the writer is back.
- **Relay side.** On every reconciliation pass each cell relay pushes its own leaf members their ranges per dataset
  from the published directory, only when a set changed. `Hub::ready` counts a member ready for a range once its
  `RangesAck` covers the latest pushed set and, in every namespace of the dataset, the range's stream finished any
  bootstrap (its recovered confirmation was sent) and was acknowledged through the head recorded when it first
  qualified. Relays share these ready bits with their siblings each second; the publisher writes `ready` from its own
  and its live siblings' bits (`placement::handoff`), then drops `leaving` owners. A namespace with no writes yet
  counts too, so a member cannot be ready while it still lacks a namespace.
- **Member side.** A member keeps only the latest pushed set per dataset and applies it once its own membership
  view has reached the set's revision (`relays::ranges`): it follows added ranges, carries a split range's validated
  coverage to the parts it keeps, recovers the kept parts of an unvalidated one from a fresh baseline, and drops a revoked range only when its view no longer lists it there and lists another
  `ready` owner. A drop deletes the range's span and its consumers' progress in one atomic batch, then compacts the
  span. It acknowledges every set it applied with `RangesAck`, listing the revokes it refused and why; the relay
  then forgets that set and pushes it again on its next publish pass. A range
  held before a restart resumes until the relays push the current set.
- **Merges.** The publisher also merges neighbouring ranges with the same ready owners (#66 / B-61,
  [membership.md](membership.md#placement-directory)), so a pushed set can move boundaries anywhere. The member first
  cuts each held range at the pushed boundaries, carrying coverage to every part still pushed, as for a split. A
  pushed range made of several such parts then merges them: the member keeps following the parts until, in every
  namespace, their consumers are at one revision, and then one atomic batch retires them and gives the merged range that
  coverage, and it follows the merged range from there (`merge.tla`). Joining at a lower revision would roll a part back,
  at a higher one skip some of its events. A pushed range with parts and gaps retires the parts' consumers and
  bootstraps whole over them, since the member is a populating owner there. A refused cut holds back any merge or new
  range over it until the next push.

## Model

relays.tla is a bounded safety abstraction: coverage is represented one revision at
a time per namespace. A revision is one event that may change many keys (a bulk, #76 / B-09c): odd revisions change
only keys outside the range, even ones keys on both sides. The relay sends the range exactly its own operations of
each revision, possibly none. One stream interleaves the namespaces' coverage. Its
projection invariant requires exactly the range's operations through covered progress,
while revisions with none of them still advance coverage. Bug `unfiltered` sends a bulk's foreign operations and
`first-key` routes a bulk by its first key; `GapFreeApply` catches both. `projected` is ghost history,
not a physical snapshot log or tombstone set. Cached events are disposable and the
writer history is abstracted as recoverable while pinned. It checks consecutive
coverage, queue bounds and protected bootstrap installation through disconnects.
`Assign` and `Revoke` push the range and its removal as ordered frames, which a
disconnect loses and a reconnect resends as the current set. `Receive` follows the
range or deletes it, restarting coverage from nothing. `Report` is the relay's
readiness, kept by the directory until a revoke: `ReportedHolds` checks that a
reported subscriber still follows the range. `known` is whether the relay heard each namespace's head from the writer
(`Hear`) since it last restarted or lost its upstream (`LoseSource`). `Fix` sets the subscriber's target for a namespace
(`goal`) from a known head, and a new session, baseline or follow clears it; losing the upstream does not. `ReportedCaughtUp`
checks that each target is the writer's head when it is fixed, and that a subscriber is reported only once it applied every
namespace through its target (#224). Bug `unheard` takes an unknown head for 0, `floor` takes the end of the relay's cache for
it, and `early` does not wait for the acknowledgements. That a known head comes from the current follow is checked in
follows.tla (`KnownFromFollow`, bug `unnumbered`).
A subscriber that loses its storage clears the target at once in the model, but in the code only when its recovery's follow
reaches the relay: nothing is acknowledged in between, so an unreached target stays unreached, and a reached one is the same
as a report just before the loss.
`Split` keeps one part of a followed range, still reported ready, with its coverage only if that was validated.
It does not prove payload routing, Rust correctness, disk checksums, fairness,
resource limits, or the complete B-23 gate. Implementation tests must cover those.
Run TLC with relays.cfg; record actual results separately.

The model has one subscriber stream and no relay subscription set, so [sibling interests](#sibling-interests) add no
state or action to it (checked against the model, 2026-11-03; TLC not rerun, the model is unchanged). A sibling
interest only makes a relay follow more, and a move to a warm sibling is `Disconnect` then `Reconnect` with a
non-empty `cached`.

## Deployment and recovery

`bedrock-relay` serves Relay.Session on `listen`. `upstreams` retains preference order;
the peer's negotiated tier must be higher. `replay_peers` names same-tier siblings:
recovery sources and the [sibling stream](membership.md), not live parents. Only the relay a recovery entered asks its
siblings; a relay that got the request forwarded asks only its `upstreams`. Either refuses an upstream that is not in a
higher tier (#278). `upstreams` should therefore list every relay of the tier above: an upper relay that lost the writer does not ask
its siblings for a relay below it, which then needs another entry in the list.
There is one persistent subscription per process; temporary recovery sessions are
bounded and may use other peers. Control traffic remains separate from artifact
bulk connections.

Deploy at least three relays per cell (membership publication needs a majority), adding approximately
one relay per 500–1,000 nodes. Rotate the configured relay preference across nodes to distribute load;
upper tiers need only a few relays. Provisioning is static configuration here.

No node configures subscriptions. `bedrock-quicksilver` and `bedrock-cdn` follow the ranges the
relays push of each dataset they carry (`cdn` for the CDN, whose `ref/{sha256}/…` keys are placed
by content hash, `feature-drafts.md` §4 decision 14); `Session::join` maps those datasets to their engines.
Which hash a key gets is not part of the protocol: writers, relays and holders all call
`placement::hash_of`, so they agree on every key's range whatever rule it applies, and `relays.tla`
keeps keys and hashes abstract. A new placement rule therefore needs no model change (#80 / B-32).
Every node also follows its own membership namespace whole. Customer
`kv` opens/reads do not create interests. Leaf sessions also carry [cell membership](membership.md)
(#15 / B-12). The leaf client stores a whole namespace under its namespace-NUL prefix and a
range in the hash-first L2 layout (`l2/{hash}/{namespace}\0{key}`, `storage::l2_key`), and
persists its selector identity and covered revision in the same local atomic batch. A range
consumer also marks its namespace, so a restart resumes every namespace it held. Changing a
selector restarts recovery from validated state rather than reusing coverage.
Call `Session::stop().await` before replacing or reusing its local storage; it
aborts and joins the applying task. Dropping the session requests cancellation.

Both directions send progress every 10 seconds on the existing session. A fixed
30-second incoming deadline detects one-way partitions even while outgoing progress
continues. Tick/progress alone never advances data or a revision. A receiver queue
is capped at 1,024 records and 4 MiB of serialized frames; control frames also have
a bounded channel. Outstanding revision coverage has a separate 1,024 window.
Full queues disconnect only that subscriber; exhausted acknowledgement windows
wait up to the idle deadline before disconnection. Encoded events and key hashes
are shared across recipients in a bounded 4 MiB/4,096-record recent cache.

Replay persistence has its own 1,024-record/4 MiB input queue and commits batches
of at most 256 records. A normal build runs blocking adapter writes on the runtime's
blocking pool; simulation uses the deterministic adapter directly. Overflow drops
disposable cache entries, leaving accurate gaps for upstream recovery, while live
forwarding continues. The worker holds at most one additional bounded batch.
Scoped recovery/storage errors gate only the affected namespace; healthy datasets
keep receiving updates and satisfying revision waits. Failed scopes retry recovery
on the existing progress interval rather than restarting healthy streams.
A storage rebuild (#23 / B-22) recreates a quarantined dataset's engine empty and asks
the session to recover that dataset's scopes at once (`Rebuilder`). Like a local failure,
the scope drains its old subscription; it is ready again only after a fresh validated
bootstrap and its recovered confirmation (`LoseLocal`, `ReadyNotLost`). The model's `lost` is stored: the wipe
commits the quarantine record with the empty state, and only a validated rebuild removes it, so an abandoned rebuild
or a restart cannot forget it (#227). The engine no longer
knows which ranges it held, but each one it opens again recovers, as every range without a stored position does.

### Sibling interests

#41 / B-12b. Every relay shares its subscribers' interests with its `replay_peers`, so a sibling keeps the same streams
live and in its replay log. When a relay dies, its subscribers arrive at a warm sibling: no new upstream follow and no
recovery request, as long as their cursors fall within the sibling's replay window.

- **Shape.** An interest is the `Follow` the relay would send upstream for its own subscribers alone, and its removal
  the matching `Unfollow`. Whatever hash ranges subscribers follow, a relay follows that dataset whole, so one
  interest (`[0, 2⁶⁴)`, every fixed namespace) stands for all of them. A cell authority shares only product-data interests;
  its three membership namespaces originate in local Raft storage and never become upstream interests.
- **Own only.** A relay shares what its own sessions need, never what a sibling shared. Upstream it follows the union
  of the two, as one more subscriber, so the tier above sees nothing new. When the last real subscriber leaves, the
  interest leaves with it.
- **Where a shared stream starts.** After the relay's own history, or at the cursor in the interest if that is later.
  An idle relay with no history therefore starts where its sibling's subscribers are, not at revision 1, which could
  ask the writer for a bootstrap nobody uses. Cursors are sent once and not updated as they advance.
- **Every tier.** Cell siblings share too, rather than deriving interests from the placement directory: DC and region
  need sharing anyway, relays without `[membership]` never read the directory, and it holds no membership namespaces.
  Above the cell tier the stream carries interests only, and the same-cell check on `Siblings.Watch` applies only at
  the cell tier, because only its relays share one cell. Cell-control siblings additionally validate region, DC, cell and
  the complete voter configuration in both directions before accepting any member or readiness snapshot. Raft packets
  use the same group identity checks. A different `failure_domain` is allowed for replicas in different racks.
- **Lost sibling.** Interests a sibling shared when its stream dropped stay for the grace period (`membership.grace_ms`,
  otherwise its 20-second default), even if it returns sooner without them, because its subscribers are still moving.
- **Cap.** A relay follows at most 4,096 sibling interests beyond its own, range follows first, then by selector. The
  rest stay cold and are reported; they fail over as before. Own subscribers are never capped.

A relay that cannot reach a sibling falls back to cold failover. Shared state changes within about a second.

`[replay]` overrides `max_bytes`, `window_ms`, and dataset `priorities` (higher values
retain data longer). Defaults are 1 GiB and 5/15/60 minutes at cell/DC/region tiers;
a smaller node disk budget caps the replay budget. The store validates checksummed
records before advertising contiguous ranges. After restart, validated persisted
history is available even while parents are unavailable. Live reconnects start
after the contiguous prefix covered by disk and recent memory, without skipping
gaps. Range head is the greatest observed source revision (initially a lower bound
from validated disk history), separate from cached first/last; a stale parent
cannot reduce it. Zero/zero advertises no local cached range. A range is a
point-in-time hint and reads revalidate it before serving. A recovery candidate
behind the requested cursor is skipped in favor of the next source. Age pruning is
triggered by append/read activity; idle physical cleanup may wait for activity.

Storage failures disable cache ranges while the in-memory live path continues.
After a successfully opened cache fails, future events retry rebuilding its
disposable prefix at most once per second. If initial open/validation fails, the
node runs without disk replay until the cache is repaired or cleared and restarted.
The logical byte budget is strict; physical RocksDB usage includes WAL/SST overhead
and is checked, where supported, against twice the logical budget. Exceeding that
disables caching. The storage contract
cannot guarantee filesystem compaction or prevent temporary physical overshoot;
deployment disk quotas remain an adapter/host responsibility.

Expired authoritative cursors use a writer-owned coherent view, never a relay's
replay records as a substitute for current state. The header and sorted live entries
are SHA-256 checksummed. A subscriber stages and validates all chunks before atomic
installation; deletes after the boundary are ordinary ordered events. Capture and
lease registration share the writer namespace gate; GC cannot prune the protected
tail. Bootstrap End permits atomic installation and acknowledgement, but readiness
also requires a recovered Range confirmation from the source after the installed
boundary and catch-up were acknowledged under a valid lease. Catch-up runs through the
target, the head when the baseline went out, which the confirmation names. Later revisions
are the live tail. Waiting for the live head never ended while writes arrived faster than
acknowledgements returned, and each such recovery kept its slot (#77 / B-58, VOPR seed 229;
`Confirm` and `ConfirmedThroughTarget` in `relays.tla`). A subscriber's known head only
grows, so a confirmation naming an older target does not lower it. A proxy preserves that
confirmation; it cannot invent one. Leases expire after 60 seconds without progress;
sent bootstrap chunks and advancing acknowledgements renew them, never beyond
10 minutes from acquisition. They are scoped
to dataset/namespace. There are at most four per namespace and four concurrent
generated/proxied recoveries per source Hub. Pending confirmation is persisted with
the installed state, so a restart cannot treat an unconfirmed baseline as ready.
Disconnect, expiry and corruption leave a partial view unready. The writer captures
the durable boundary and a pinned SlateDB snapshot scan under its namespace gate,
then releases the gate so commits continue. It scans live values in sorted pages of
at most 256 entries, stopping after 64 KiB of key/value data (or one larger entry),
and filters each page by the requested hash range before transmission. Empty filtered
pages report progress too. Oversized frames fail explicitly; no complete namespace
view or retained event history is collected for this export. Dropping the scan releases
its native version pin. Each page read has the session idle timeout, and all sends
and the final checksum still require a valid recovery lease.
Capture has a 60-second timeout. The requested scan lifetime includes capture and
the ten-minute recovery ceiling, and must stay below the native compactor's SST
protection window (15 minutes with the configured defaults).
The member still stages its selected snapshot in memory before atomic installation;
diagnostic full-view and startup history APIs also retain their existing materialization.
This is bounded source export, not an end-to-end constant-memory bootstrap.

## Cells below a relay (#89 / B-57)

Upper-tier Gateways learn the cells below them from the relay tree, decided 2026-11-19 (option B of the issue's open
question). A relay's `Hello` to its upstream carries its advertised `address` and, at the cell tier, its `cell`. With
TLS the upstream checks the address against the certificate's hosts and the cell against its cell, and rejects the
session otherwise. A certificate names no DC, so a DC relay is listed by address only. `Relay.Cells` returns the
relay's live child relay sessions: a DC relay lists its cell relays, a region relay its DC relays. Relays and Gateways
may call it. A child appears when its session opens and is gone when it closes. Leaves are never listed.

A DC Gateway asks every DC relay it is configured with and unions the answers, since each cell relay is connected to
only one of them. A region Gateway asks its region relays, then each DC relay they list. It then fetches the cell's
`gateway.{cell}` table with `Relay.Routes` at that cell's relays (Gateways of any cell may fetch `gateway` routes, and
nothing else of a foreign cell), and forwards to a member of the target cell. A cell Gateway serves forwarded reads only
for its own cell. A stale or wrong listing therefore only costs availability. The shared client finds the target DC's
and region's Gateways in operator-written Quicksilver records (`gateways/{region}/{dc}`, `gateways/{region}`), not
through relays.

`cells.tla` checks this with one parent tier, two addresses and two cells; an address may be reprovisioned for another
cell after its session ends. `ListedLive`: the parent lists exactly its live child sessions, each under its
certificate's cell (bugs `unchecked`, which accepts any announced cell, and `sticky`, which keeps a closed session).
`ServedInTarget`: every forwarded request was served in the cell it targeted, however stale the Gateway's listing (bug
`unscoped`, a cell Gateway that serves any cell). `TablesOfTarget`: a cell's cached gateway table is that cell's own:
`RoutesReply` names the answering relay's cell and the Gateway refuses a reply naming another, empty or not (bug
`unattributed`, which keeps any reply). `Relay.Cells` reads sessions only and, like `Tick`, never advances
applied state, so `relays.tla` is unchanged.

## Freshness request (#140 / B-57b)

Decision 15's fail-closed bound. A cell Gateway follows `auth/keys` and every 5 seconds sends `Fresh` on its relay
session, asking how current the writer's head of that namespace is. Only the fixed namespaces of a pushed dataset can
be asked about, which bounds what a relay keeps. The writer answers from its live head with age 0. A relay never
answers from its own head, which cannot reveal a stopped parent: it reuses an answer it got less than 5 seconds ago,
adding the time it held it, or else the newest ask of each subscriber waits and the relay sends one ask upward (another
only after 5 seconds, in case the first was lost). Every ask carries an id the answer echoes, and an asker adds the time
since it sent that ask to the answer's age, so each tier counts both what it held and its round trip, and no clocks are
compared. A new upstream session asks again for everything waiting; answers to the old session's asks are dropped.

A leaf keeps each answer as a proof: the writer's head, and the earliest time it can have been read. It is fresh while
some proof is younger than 30 seconds and it has applied that proof's head (`Proven::fresh`). A relay cut off from its
parent, or any lost or delayed message, can only let proofs age out, so the Gateway reports `gateway_fresh` 0 and
`Gateway::fresh` fails closed. Asks and answers never touch applied state, like `Tick`. The steady-state age is at most
the 5-second poll plus 5 seconds of reuse per tier plus round trips, well under the bound.

`freshness.tla` checks this with two relays between the writer and the Gateway, in relative time: every timestamp is an
age that `Tick` advances, capped at `Bound`, so behaviors run for ever in a finite state space. `FailClosed`: a
Gateway that accepts holds every write committed `Bound` ticks ago. Its bugs: `own-head` (a relay answers from its own
copy), `no-age` (reuse without the held time), `no-rtt` (no round trip added), `no-id` (the round trip measured from
the newest ask, not the one answered) and `head-only` (accepting without having applied the head). The reachability
check `NeverFreshAfterWrite` shows the Gateway can be fresh. `relays.tla` is unchanged: freshness advances no applied
state. Not built yet: decision 15's move to a sibling relay when the writer's head moves while the Gateway's stream does
not; until then a Gateway whose relay is cut off fails closed until the relay reconnects upward.

## Introspection and metrics (#17 / B-18b)

`bedrock-relay` serves read-only JSON on its admin listener at `/introspect/{view}`. Every list view is
paginated (`limit`, default 100, at most 1,000; `after` is the `next` cursor of the previous page) and filtered
by `dataset`, namespace `prefix` and `service`, so one namespace can be inspected without listing the rest:

| View | Contents |
|---|---|
| `upstream` | connected upstream; per namespace the sequence received through (`cursor`), the upstream's announced head, revisions `behind`, the latest `committed_at` and its lag on arrival |
| `namespaces` | per `(dataset, namespace)`: subscriber count, latest sequence received, head, replay ranges, events/s and bytes/s over 10-second windows, lag on arrival |
| `subscribers` | per session: service, node and address of its member, follows with acknowledged revision and lag (head minus acknowledged), queued events and bytes, the member's disconnect count |
| `membership` | the published members of each service with their status, the placement directory with every owner's state, and how long publication has been frozen |
| `siblings` | the interests siblings share beyond this relay's own, each `followed` or `cold`, and per sibling (`streams`) whether it is connected and how many interests it shares or left lingering |

The admin listener is unauthenticated and these views expose node IDs, addresses and namespace names, so
`admin_listen` belongs on a trusted management network. A page seeks through the sorted namespace map, so its cost
does not grow with namespaces the filter excludes. Sessions without a member (downstream relays, recovery
sessions, member-less clients) report service `none`.
Events carry one counter, so "revision" and "sequence" are the same number.

Metrics carry the process's `tier` and `cell` plus at most `dataset`, `service` or placement `state`:
events and bytes in (from upstream) and out (queued delivery frames), full-queue disconnects, the
`relay_lag_seconds` histogram, subscribers by service, upstream revision lag (max and p99 across
namespaces), replay coverage, placement ranges by state, directory writes and frozen seconds, live follows and
recovery requests received, sibling streams connected, sibling interests followed and left cold, and failover
catch-up time: from a session announcing `Hello.moved` to each of its streams reaching the head. The only
per-namespace series are the top 20 namespaces by event rate and by revision lag, so the series count does
not grow with namespaces. Gauges are computed from the hub at scrape time.

- **End-to-end lag** is `now - committed_at` on the hub's injected runtime clock, observed once per event as it
  enters a relay, at every tier. `committed_at` is never rewritten. Per-subscriber lag is in revisions.
- **Revision lag behind upstream** compares the relay's received sequence with the head the upstream announces in
  `Range` frames, which it sends at follow and recovery. It shows catch-up, not a parent that stops mid-stream;
  the arrival lag and `committed_at` in `upstream` show that staleness.
- **Replay coverage** counts a subscribed namespace as covered when the cache is healthy, holds one contiguous
  range, and lost nothing that arrived within the window to capacity eviction or a rebuild. Age pruning is not a
  loss. Losses are tracked in memory: after a restart, a namespace whose cache evicted window records before the
  restart can count as covered until those records would have aged out.
- **Placement:** a range is `leaving` if any owner is, else `populating` if any owner is, else `ready`.
  Pushed interests, handoff and revoke counts wait for #22 / B-21's relay-driven handoffs.

Unit tests cover a constant series count at 100 and 100,000 namespaces, a stalled subscriber's rising lag and
queue depth, paging and filters, and window coverage. `tests/relays.rs` reads `/introspect` and `/metrics` over
admin HTTP through a writer → region → cell chain in both builds: the cell's namespace view matches what the
leaf applied, and lag is reported at both tiers. On 2026-11-02 in WSL Ubuntu every check below passed: native
tests 235 passed in 28 suites, simulation tests 197 passed in 28 suites.

## Checks and load measurement

Workspace checks run in WSL Ubuntu (native RocksDB builds use
`LIBCLANG_PATH=/usr/lib/llvm-18/lib`):

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
RUSTFLAGS="--cfg madsim" RUSTDOCFLAGS="--cfg madsim" cargo test --workspace
RUSTFLAGS="--cfg madsim" RUSTDOCFLAGS="--cfg madsim" cargo clippy --workspace --all-targets -- -D warnings
```

Both builds keep the disallowed API checks, as CI does; madsim re-exports std's `Instant`, so simulation code reads
time through `monotonic_now`. Earlier simulation lint runs recorded here allowed those checks. All checks above passed on
2026-10-30, including 165 native / 118 simulation shared-core unit tests and the
ten relay protocol integration tests in both builds. Opt-in load and real-S3
tests remain ignored by the ordinary workspace test command. With range streams
(2026-11-02, #22 / B-21 phase 2), every check above passed again: 235 native and
195 simulation tests in 28 suites each, including the range-follow integration test
in both builds. With member-side pushed ranges and per-dataset directories (phase 3,
same day), they passed again: 239 native and 199 simulation tests. With relay-side pushes and readiness (phase 4,
same day): 240 native and 200 simulation tests.
With sibling interests (#41 / B-12b, 2026-11-04), every check above passed: 307 native and 260 simulation tests in
29 suites each. In a temporary copy, each of these breaks failed at least one test: dropping the union, re-sharing
learned interests, no grace period (the failover then reaches the upper tier), a grace period that never expires, no
cap, and ignoring shared cursors.
For cleanup validation, native lint reused a cached RocksDB archive through the
dependency's supported `ROCKSDB_LIB_DIR` / `ROCKSDB_STATIC` settings; native tests
built RocksDB normally. This avoids rebuilding C++ for the Rust-only lint step.

TLC 1.8.0 checked `MaxRevision=4`, `QueueLimit=2` on 2026-11-03, with local storage loss: 776,387
generated states, 95,010 distinct states, depth 24, no invariant violation. The model separates
validated installation from the source's recovered confirmation, keeps pending
confirmation across disconnects and lease expiry, and checks `ReadyAfterConfirmation`:
readiness requires confirmation and coverage through head, and a new commit clears it.
This is the bounded safety model above, not a proof of the Rust implementation or a
liveness proof. As negative checks in ignored temporary copies, replacing
selected-payload application with a no-op makes `FilteredCoverage` fail at covered
revision 2 (2026-10-30), and dropping `~pending` from `BecomeReady` makes
`ReadyAfterConfirmation` fail at depth 4 (2026-10-31), as does letting `Commit` keep
readiness, at depth 3 (2026-10-31). Dropping `~lost` from `Confirm`, so a lost receiver
could confirm without a fresh install, makes `ReadyNotLost` fail at depth 11 (2026-11-03).

With range streams, pushed ranges and revokes, TLC `2026.10.28.014557` (rev `56d37a9`)
checked on 2026-11-02 with `QueueLimit=2` and every invariant above plus `ReportedHolds`:

| Namespaces | `MaxRevision` | Generated states | Distinct states | Depth | Result |
|---|---:|---:|---:|---:|---|
| `{"a", "b"}` (`relays.cfg`) | 2 | 15,397,970 | 1,679,867 | 28 | no violation (11 s) |
| `{"a"}` | 4 | 3,218,130 | 368,329 | 28 | no violation (3 s) |

Negative checks in ignored temporary copies, 2026-11-02, with `relays.cfg`: letting
`Report` count acknowledgements while pushed frames are unprocessed violates
`ReportedHolds` at depth 7, as does letting `Revoke` keep the reported readiness. The
earlier checks still fail on the new model: a no-op selected-payload application
violates `FilteredCoverage` at depth 10, dropping `~pending` from `BecomeReady`
violates `ReadyAfterConfirmation` at depth 9, and letting `Commit` keep readiness
violates it at depth 8.

With local storage loss merged into the range model (#23 / B-22, 2026-11-03), TLC 1.8.0 checked `relays.cfg` with
every invariant above plus `ReadyNotLost`: 26,865,595 generated states, 2,705,822 distinct, depth 28, no violation
(31 s). A revoke deletes the range, so it also clears `lost`. Letting `LoseLocal` keep `pending` unchanged violates
`ReadyNotLost` (840 distinct states).

`Split` (#219, 2026-12-22) re-cuts a followed range and keeps coverage only if it was validated. TLC 1.8.0 checked
`relays.cfg` with unchanged bounds: 133,655,768 generated states, 12,370,838 distinct, depth 30, no violation (108 s,
4 workers). Bug `launder` takes an untrusted part without data for a new range at revision 0 and violates
`ConfirmedThroughTarget`. The model keeps one part: it does not check that the parts of a split fill the range.

`LoseSource`, `Hear` and `Fix` (#224, 2026-12-24) let the relay forget and learn the writer's heads and fix a subscriber's
targets from them. TLC 1.8.0 checked `relays.cfg` with unchanged bounds and `ReportedCaughtUp`: 887,882,633 generated
states, 69,706,976 distinct, depth 35, no violation (1,216 s, 4 workers, GitHub runner). Bugs `unheard`, `floor` and
`early` all violate `ReportedCaughtUp`, and every earlier bug still violates its own invariant.

`ReplaceDisk` (#225, 2026-12-24) restarts the subscriber on an empty disk while the directory still lists it, and `Receive`
starts every new range with a recovery. Bug `fresh` opens a range without a stored position as valid at revision 0 and
violates `ConfirmedThroughTarget`. The committed bounds are unchanged and give 973,164,337 generated and 70,887,904 distinct
states at depth 37, in 1,071 s on a GitHub runner; all 15 bugs are caught.

With the [official TLA+ release](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0)
jar saved as `scripts/tla2tools.jar` (checked in), run from `docs/spec`:

```sh
java -XX:+UseParallelGC -cp ../../scripts/tla2tools.jar tlc2.TLC -workers 1 -metadir ../../.codex-tmp/tlc-relays -config relays.cfg relays.tla
```

The focused suites cover selector changes, filtered coverage, corruption, restart,
eviction, storage failure/rebuild, subscription cancellation, two-tier forwarding,
pruned-cursor bootstrap, and GC protection. A range follow through a writer, a top
relay and a cell relay receives only its hashes and resumes after a restart
(`range_follow_streams_only_its_hashes_through_two_tiers_and_resumes`).
`tests/sim/tests/relays.rs` runs seeds
1, 2 and 42 twice and compares committed application traces through idle partitions,
node kills, all-open routing and a KV-only process-task abort on a relay machine.
Replay one seed with `BEDROCK_RELAY_SEED=42` and the documented simulation flags.
`tests/sim/tests/failover.rs` kills relays among three siblings at cell, DC and region tiers (seeds 1, 2 and 42, each
twice), checks the upper tier sees no new follow or recovery, and that a crashed sibling's interests last the grace
period. Replay one seed with `BEDROCK_FAILOVER_SEED=42`.
`relay_idle.rs` separately verifies healthy idle operation and one-way request
partition failover through the shared session client. The snapshot/concurrent-write
and HTTP write suites also use this client; they do not keep a second test transport.

Run the opt-in native benchmark with:

```sh
BEDROCK_RELAY_LOAD_SECONDS=60 cargo test --release -p bedrock-lib --test relay_load -- --ignored --nocapture
```

It uses 1,000 independent loopback subscribers, each following one of 1,000 equal hash ranges,
256-byte values, a committed-log fixture paced at 10,000 events/second, and a real
RocksDB replay store capped at 16 MiB. This isolates relay capacity from writer
persistence. `BEDROCK_RELAY_LOAD_WRITER=1` instead exercises the materialized memory
writer with at most 256 pending commits; `BEDROCK_RELAY_LOAD_MEMORY=1` substitutes
the memory replay adapter. `BEDROCK_RELAY_LOAD_RATE` changes the offered rate for
overload probes. It reports actual rates, lag, RSS, catch-up and errors.
Neither mode establishes real-S3 writer throughput or WAN capacity. Normal tests
leave this hardware measurement ignored.

Measured on 2026-10-30 in WSL Ubuntu, optimized build, eight runtime workers, with the earlier bucket selectors (#22 /
B-21 replaced them with hash ranges on 2026-11-02; the benchmark has not been rerun since):

| Source | Injection window | Source events/s | Delivered events/s, including final drain | p99 lag | Subscriber errors |
|---|---:|---:|---:|---:|---:|
| Committed-log fixture | 60 s | 9,999.6 | 9,925.4 | 580 ms | 0 |
| Materialized memory writer | 10 s | 6,540.6 | 6,517.2 | 115 ms | 0 |
| Committed log, 40k/s overload | 10 s | 39,989.1 | 10,689.4 | ≥5,000 ms (clipped) | 0 |

The 60-second relay run delivered all 599,979 events to their selected recipients;
all 1,000 cursors reached the same final revision. Final drain took 0.449 seconds,
p50/p95 lag was 126/510 ms, retained replay was 16,503,077 bytes, and peak process
RSS was 522,540 KiB. RSS includes the authoritative fixture's growing event history
and all 1,000 clients, so it is not an isolated relay RSS or a memory-plateau proof.
Relay queues/recent history/replay have the independent bounds above. These results
demonstrate approximately 10k relay events/s; the separate memory-writer path was
source-limited and does not establish a 10k write-API rate.
The overload probe delivered all 399,928 events but needed another 27.412 seconds
to drain after injection stopped. This shows saturation around 10.7k delivered
events/s in this fixture, rather than sustainable 40k/s capacity. Peak process RSS
was 419,420 KiB and replay remained below its 16 MiB limit. The five-second latency
histogram clipped all reported overload percentiles; they are lower bounds. A finer
search between the stable 10k/s run and the overloaded 40k/s run was not performed.

The full B-23 gate, nightly history and real deployed crash/fault acceptance remain
separate work.
