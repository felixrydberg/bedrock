# Cell membership (#15 / B-12), L2 placement directory (#19 / B-16), storage health (#13 / B-14) and range handoff (#22 / B-21)

A member is a `bedrock-quicksilver`, `bedrock-kv` or `bedrock-cdn` process that is receiving updates: it holds a leaf
`Relay.Session` to a relay of its own cell. There is no heartbeat or gossip protocol and no epoch.

The cell is an independent cluster for membership, placement and maintenance. External relays and gateways are
transport paths to the Writer, outside its control quorum. Changing those paths does not change the cell's identity,
directory or drain intent. An upstream outage may delay product data and prevent a read from meeting its revision
or freshness requirement, while local control continues with a healthy cell quorum. Product-data handoffs still
require verified data and readiness; local consensus cannot make an incomplete copy ready. So a relay-fed dataset's handoffs
wait while the writer is unreachable (#224, [relays.md](relays.md)): the cell assigns new owners, but its relays fix no new
target for them to reach, and the owners that serve keep serving. They finish once the relays hear the writer again. Only a
handoff whose targets were all fixed before may still finish meanwhile.

## Protocol

- **Handshake.** A leaf `Hello` carries a `Member`: node ID, service, region, DC, cell, roles, datasets,
  CPU/memory/disk budget, failure domain, advertised address, status (`ready`/`draining`), unhealthy
  datasets and their damaged ranges. Later `RelayRequest.member` messages may change only the status, unhealthy
  datasets, damaged ranges and range sizes (with each range's `healing` flag, `volume.md`) of the same `(service, node_id)`. Relay-to-relay and recovery sessions carry no member. Identities are ASCII letters,
  digits, `-`, `_` and `.`.
- **Storage health.** `Member.unhealthy` lists, in order, the member's own datasets whose local storage its
  process has quarantined or is rebuilding (`health::storage`). The session sends a member update when the list
  changes and the current list on every `Hello`. It is published like any other change to the entry. It is not a
  heartbeat: it is sent only on change, on the stream the node already holds. When a rebuild has verified the
  instance and narrowed its quarantine to the L2 ranges holding the damage (#103 / B-62), `Member.damaged` names those
  hash ranges for the dataset, which stays in `unhealthy`; an unhealthy dataset without them is quarantined whole.
- **Relay view.** Each relay lists the members on its leaf sessions, the newest session winning a duplicate
  identity, with each subscription's acknowledged revision for range readiness (#22 / B-21). When a
  draining member's stream closes, the relay keeps it as relay-local `LEFT` for 30 seconds.
- **Siblings.** A cell's relays are each relay plus its `replay_peers`, listed by advertised address. Every relay
  serves `Siblings.Watch` and watches each sibling: a snapshot completed by `synced`, then changes, with progress
  ticks every 10 seconds and the 30-second stream deadline. A relay shares only its own leaf members, never what it
  learned from a sibling. A sibling counts as live only while its synced stream is up. The stream also carries
  subscriber interests, at every tier ([relays.md](relays.md#sibling-interests)); above the cell tier it carries only
  those. Cell-control peers validate configured region, DC, cell and the complete voter list before accepting either
  Raft packets or a sibling snapshot. The receiver rejects mismatches before processing state; the sender verifies the
  returned group identity. Production `CellControl.Step` also requires a verified relay caller in this cell whose
  certificate host and unique URI node ID match the configured voter named by the Raft packet; a packet's voter ID
  or host SAN alone is not identity.
  `failure_domain` describes a replica's rack or power domain and may differ within a group.
- **Publication.** Dataset `membership`, namespace `{service}.{cell}`, key node ID, value the encoded `Member`.
  Cell relays subscribe locally to every service's membership namespace (`quicksilver`, `kv`, `cdn`). Once that view is
  current, the embedded Raft leader publishes, but only while its synced sibling observations form a strict majority
  of the configured relays. It commits the diff between the union of live lists and the published view through the
  cell's durable relay quorum. The API, S3, Quicksilver and upstream relays are absent from this control path. Every relay
  reads its own committed control store through a local relay subscription. The publisher waits until that subscription
  applies the returned revisions before planning again.
- **Grace.** Every relay keeps its own absence clock for each published member that no live list holds, and
  resets it when one does. The publisher deletes after `grace_ms` (default 20 s) of absence, or immediately
  for a live `LEFT` marker. Failover to another cell relay within the grace period therefore writes nothing:
  the entry is unchanged. A restarted node rejoins under the same node ID. A deleted `volume` member's ranges are not
  all reassigned at once: placement releases one lost owner at a time, once each of its ranges keeps two whole voters,
  and keeps the others listed ([volume.md](volume.md), #77 / B-58).
- **Freeze.** Without a durable Raft majority, no new control writes are acknowledged. Before its current-term committed
  prefix and local subscription are current, a leader cannot plan. Already committed changes may still apply or reach
  lagging subscribers after connectivity is lost. With every
  cell relay down, nodes keep their last view. A node cut off from all relays is removed even though its peers
  may still reach it.
- **Isolation.** Quicksilver, KV and CDN, and different cells, use separate namespaces. Relays ignore entries for another
  cell; such a node can still receive data through a DC-tier fallback relay but is not a member of that cell.
- **Nodes.** `bedrock-quicksilver`, `bedrock-kv` and `bedrock-cdn` subscribe to their own `{service}.{cell}` namespace in memory
  (`membership::View`). When the view advances, they drop the connections and circuit breakers of members
  that left. Shutdown drains the session: `draining`, half-close, then wait for the relay to end the stream.
  The node takes new connections until then, since callers may still hold a table that names it (#288).

A relay-to-relay split leaves at most one publishing side, and its view decides: nodes held only by the minority's
relays are removed after the grace period. Run at least three relays per cell; with two, one relay down freezes
all membership changes until it returns.

## Placement directory

§4 decision 13 of `feature-drafts.md`. Applies to the `quicksilver` and `cdn` services; customer KV ranks its readers instead
(#18 / B-15).

- **Entries.** Each dataset has its own ranges: key `range/{dataset}/{start}` (16 lowercase hex digits) in the same
  `{service}.{cell}` namespace, value an encoded `Range`: owners with state `populating`, `ready` or `leaving`. A
  range ends where the dataset's next starts, or at 2⁶⁴, so every single write leaves the hash space covered with no
  gaps or overlaps. Node IDs cannot contain `/`, so entries never collide with members. Membership and placement
  share the namespace's one revision order.
- **Assignment.** Only the membership publisher writes, and only once membership has nothing left to write, so it
  plans from applied membership. Each pass runs `placement::assign` (#18 / B-15) per dataset, over the members whose
  `datasets` include it, with the service's owners per range and ranges moving at once (the relay's `[membership]` `replicas` and `max_moving`
  per service; by default 2 owners for `cdn` (B-34), 3 for the rest, and 16 moving), and applies the handoff steps below. It then
  waits for its subscription to apply the writes, as for membership. Every write carries the revision its plan was read
  at (checked during ordered Raft application), plus its internal leadership term, so a publisher planning from a stale
  view or superseded leadership cannot overwrite newer state. A failed write abandons
  the rest of its plan: only a prefix of a plan may land, since a later write alone can leave part of the hash space
  unowned. `bedrock-quicksilver` places `quicksilver`; `bedrock-cdn` places `cdn`, whose ref keys sit at their artifact's content hash (B-34, §4 decision 14). Auth is not hosted or placed until the Gateway work. A
  member announcing a dataset as unhealthy (#13 / B-14) gets no new ranges of it, even when only some of its ranges
  are damaged (user decision 2026-11-22). It keeps what it holds, for B-22 to rebuild, and source selection skips it
  for the unhealthy datasets only, and only for hashes in its damaged ranges when it names them.
- **Owner checks.** Nodes read the directory from `membership::View::directory`. `placement::owners` lists the owners
  of a hash; a node serves a hash only if it holds it as `ready` or `leaving` in its own view. A caller routed by a
  stale view is rejected and retries the next owner. Revisions are ordinary dataset revisions, not a placement
  epoch.
- **Freeze.** Without a majority nothing is written, so placement freezes with membership and nodes keep serving
  what they hold.
- **Merges.** Assignment only splits ranges, so with churn their count would grow without bound, and with it every write's
  fan-out to range streams (#66 / B-61). On a pass with nothing else to write, the publisher deletes the entry of each
  range whose owners are the same nodes as the range before it, all `ready` (`placement::merges`). No hash changes
  owners, so a merge needs no handoff. A member holding the parts joins their consumers once each namespace's are at the
  same revision; a member holding only some parts bootstraps the merged range whole over them
  ([relays.md](relays.md#range-streams)). Merges move range boundaries, so a later split can cut a held range anywhere.
- **Write order.** A plan's entries are separate writes, so views apply them one at a time, as `handoff.tla`'s
  `Write` models. The publisher writes them from the last start down. Each entry is then written with its final end,
  over a range that no earlier write of the plan changed. In ascending order, a view in between showed an entry's new
  owners over the old range's wider bounds. A copier then sealed a leaving owner over hashes that a later entry left it
  `ready` for (#77 / B-58).

## Range handoff

#22 / B-21, §4 decision 13 as refined on 2026-11-02. Joins, failures and drains all use the same steps:

1. Assignment writes new owners as `populating`.
2. Every relay pushes each of its leaf members the full set of ranges it owns per dataset, in any state, tagged
   with the directory revision it read. The member follows each new range as one stream that carries every
   namespace of the dataset ([relays.md](relays.md#range-streams)), starting with a recovery (#225).
3. The holding relay counts the member ready for a range once its bootstrap is confirmed and it has acknowledged
   through the head the relay saw then. It counts only acknowledgements sent after the member processed every
   pushed set. It shares that ready bit with its siblings, never the acknowledgements; the publisher writes the
   owner `ready`.
4. A `leaving` owner keeps following and serving. Once every other owner of the entry is `ready`, the publisher
   removes it. An owner reporting the dataset unhealthy does not count: its copy may be the damaged one. A member
   confirming a revoke (step 5) counts an owner quarantined in part for the parts of the range outside its damaged
   ranges.
5. The relay then pushes a set without the range: that is the revoke. The member waits until its own view has
   reached the pushed revision, then confirms that the view no longer lists it for the range and lists another
   `ready` owner. It stops serving and following the range, deletes it with one `delete_range` over the hash span
   and compacts that span. A revoke that does not match its view is refused and reported, and the relay pushes the
   set again on its next pass. What it drops comes from its stored range markers as well as its live consumers, and a
   split marks every part it keeps, so a range unreadable at startup, or left by a write that committed but reported
   failure, is still found.

Relays act only on the published directory. A relay that dies mid-handoff loses nothing: the member's next relay
pushes the full set again and the publisher continues from published state. Without a majority nothing is
written, so no range becomes `ready` or is revoked. A member cut off past the grace period is removed from its
ranges; when it reconnects, the pushed set no longer lists them and it drops them.

### Node-reported readiness (`volume`, #114 / S-06)

No relay stream carries a `volume` range, so step 3 cannot see the copy. The node copies the range itself
([volume.md](volume.md)) and reports which spans of its pushed set it holds. Every `RangesAck` carries that report as of
after the set it acknowledges, and the node sends a new one when a copy finishes; that later report only reads what
the node holds. Steps 2 and 4 are unchanged. Step 1 has one exception: the first write of an empty `volume` directory
makes its owners `ready` at once, since no data exists anywhere yet to copy (`Write` with `rev = 0`).

Step 5 differs, since no stream follows the range. When the node applies a pushed set, `Holdings::settle` calls
`Store::keep`: it forgets the held mark of every span outside the set, or held for another generation, and reports
the marks that remain. The node then refuses calls for a forgotten span. It deletes the data later, in its repair
pass, once its view lists the range without it and with another `ready` owner.

Nothing keeps a node's copy current once it stops owning the range. Relays and nodes read the directory as snapshots,
and an unchanged span set is not pushed again. So a node removed from a range and given it again could otherwise
report its old copy, and vote with stale state. Each assignment therefore has a **generation**:

- When the publisher gives a node a range, it stamps the owner with one more than the directory revision its plan
  read. An owner keeps its generation through splits and state changes. The generation is stored with the owner in the
  directory entry (`Range.Owner.generation`).
- A pushed `Ranges` carries the member's generation of each span, and a set whose generations changed is pushed again.
- The node holds a copy for the generation it copied for. When a pushed set lists a span for another generation, or
  no longer lists it, the node forgets that copy. Its report (`RangesAck.ready` and `generations`) names the
  generation of each held span.
- The holding relay counts a span ready only for the reported generation, and shares it with its siblings in `Ready`.
  The publisher counts it only when it equals the owner's current generation.

`handoff.tla` models this with `Reported = TRUE` (`handoff-volume.cfg`). Owners have generations (`gen`). The relay
keeps the generation it last pushed (`sent`) and the node's latest report (`rep`). The node keeps the generation of the
last frame it processed (`known`) and the one it holds a copy for (`held`). `copy` is a ghost there: the node's data is
current, which a write that drops the node, or gives it the range anew, ends whatever the node believes. `Wipe` empties
a node's disk while it is down. `ReadyCopied` checks that an owner becomes `ready` only while its data is current.
`ReadyHasData` is left out, because a wipe breaks it on purpose: a wiped `ready` owner repairs before it serves. The
config bounds directory revisions to four and disconnects to one (`Capped`) and has no partitions (`handoff.cfg`
checks those). With the generations, an unbounded run passed 6 GB of state without finishing, and `MaxRev = 6` with
two disconnects passed 4.7 GB in 2 h 40 min without finishing.

| `Bug` | Breaks | What it does |
| --- | --- | --- |
| `early-report` | `ReadyCopied` | The node reports a range it is still copying |
| `no-gen` | `ReadyCopied` | Reports and pushes ignore the generation, so a node removed and given the range again in revisions its relay skipped is ready with its old copy |

A relay keeps the report per session, and a new session starts with none (`Disconnect` clears `rep`). A member is
therefore ready only on an acknowledgement of its current session, sent after the relay pushed it the set again.

TLC 1.8.0, 2026-11-17, `handoff-volume.cfg` (`Points = {0}`, `MaxRev = 4`, `MaxCuts = 1`): 61,589,313 generated and
5,588,055 distinct states, depth 37, no violation (10 min 12 s, 2 workers). `early-report` and `no-gen` each break
`ReadyCopied`.

`handoff-volume-faulty.cfg` adds faulty revokes and partitions (`Faulty`, `MaxFlips = 2`, `MaxRev = 3`, `MaxCuts = 1`):
1,449,467,879 generated and 108,769,092 distinct states, depth 45, no violation (1 h 47 min, 3 workers, 8 GB heap,
2026-11-17). Both bugs break `ReadyCopied`. `MaxRev = 4` passed 62 million distinct states in 45 min (5 workers)
without finishing. At `MaxRev = 3` a single point already reaches both bugs' counterexamples.

`handoff-volume-split.cfg` (`Points = {0, 1}`, `MaxRev = 3`, `MaxCuts = 1`, no faults) has not finished: on 2026-11-18
it was stopped after 5 h 18 min (3 workers, 10 GB heap) at depth 20, with 1,978,844,310 generated and 215,517,654
distinct states, 86 million left on the queue and no violation. Each depth took about twice as long as the last.
At `MaxRev = 2` it did not finish either: stopped the same day after 7 h 24 min (3 workers, 10 GB heap) at depth 25,
with 2,580,868,106 generated and 192,578,110 distinct states, 41 million left on the queue and no violation. Its two
bugs were not run. It is therefore not among `scripts/tlc.sh`'s default models; `scripts/tlc.sh handoff-volume-split`
runs it and its bugs alone.

### Streamed data and reported bytes (`cdn`, #91 / B-43)

A `cdn` range's relay streams carry its ref keys, and those name artifacts whose bytes the node fetches itself
(`cdn.md` §3), from the range's other holders first, then the owners ahead of it and S3. Step 3 alone would make a new owner `ready` once its
ref keys arrive, before it holds the bytes, and step 4 would then drop the leaving owner: after two moves of one range,
back to back or together (a drain of both owners), no owner holds the artifacts. So a `cdn` owner needs both: its
streams done as in step 3, and its latest `RangesAck`, of the latest set, reporting the span held
(`capabilities::reports_holdings`). The node reports a span held once every artifact a ref key in it retains is in its
cache, or S3 proved it absent (user decision 2026-12-04: an orphan ref key does not hold a handoff back). That proof
holds only while the artifact's ref keys are the ones it was checked for, and only when every holder asked answered: a
new ref key, as a publish writes after its upload, or a holder that failed, leaves the span unheld until a later pass.
A holder that fails for another reason, or one the directory lists that is not a member the node can ask, is skipped
for the owners ahead and S3, and then no absence is recorded even if every holder it could ask and S3 answer absent:
the span stays unheld. Each repair attempt starts without the evidence, reporting at once if it dropped some, so only
its own answer counts, and a repair that fills the cache or records absence reports at once. A holder or S3 that is
overloaded ends the repair pass, and an S3 error leaves the artifact missing: in either case the span stays unheld until a
later pass fetches the artifact. A copy still catching up names no artifact it lacks, so it would look held: the holding relay
keeps a reported span only if the member had acknowledged its streams through their target when the report arrived.
Acknowledgements and reports share the member's ordered stream, so such a report was read after the copy caught up. The
node acknowledges again after each prewarm pass (`Session::reporter`). Nothing is stored and there are no generations:
each report is read afresh from the ref keys and the cache, and a revoked span has no stream, so it never counts. A
bootstrap of a span's stream discards the member's report of it, so only a report read after the bootstrap caught up
counts again. A namespace whose source head the relay does not know yet, or whose bootstrap awaits confirmation, fixes no
catch-up target; when one is fixed, the member's report of the span is discarded as well, since it may rest on a copy
behind that target. A report read while the head was unknown counts only until the head becomes known.

`handoff.tla` models this with `Bytes = TRUE` (`handoff-cdn.cfg`). `copy` is the streamed data as in step 3, `bytes`
whether the node holds every artifact its copy names that S3 has (`Fetch`, which needs the copy), and `rep` its latest
report. An artifact S3 proved absent has no bytes anywhere, so nothing is owed for it and the model leaves it out.
`BytesHeld` checks that every `ready` or `leaving` owner holds the bytes, so with `NoDropBeforeReady` a range keeps a
holder of every artifact S3 has through every handoff while one of its holders remains in membership. Once the last
holder is removed from membership (killed past the grace period), its entry may go and `BytesHeld` holds vacuously: the
new owners repair from S3, and the checks promise no L2 holder through such a failure. The model's restart guarantee
applies only to bytes that persist on disk (#84 / B-36). Artifacts larger than Foyer's 16 MiB block remain memory-only
and are lost when their holder restarts; the model does not guarantee a holder for those bytes after restart.
The model has no cache capacity either. Foyer evicts on its own under memory or disk pressure, independent of #92 /
B-44's eviction, and a `ready` holder that loses an artifact so is not modeled: `BytesHeld` promises no L2 holder
after such a loss, and the artifact is fetched again from another holder or S3.
Idle eviction (#92 / B-44) is left out the same way as absence: an artifact no owner of its range used within the idle
window is not in use, its holders evict it, a new owner does not fetch it, and it is owed nowhere. Under storage
pressure a holder treats its least popular artifacts (fewest recent reads, #94 / B-46) as idle on its own. `Evict`
stands for evicting what is not in use, which leaves `bytes` unchanged; becoming in use again is like a newly retained artifact, which the CDN
prewarms outside the model. The bug `evict-in-use` therefore only shows that `BytesHeld` notices such a loss; whether the
holders agree that an artifact is idle is `cdn_idle.tla`. S3 garbage collection is `cdn_gc.tla` (see below).

| `Bug` | Breaks | What it does |
| --- | --- | --- |
| `streams-only` | `BytesHeld` | Readiness checks only the streams, as before #91 / B-43 |
| `vacuous` | `BytesHeld` | The node reports a range whose copy is incomplete, which names nothing missing, as held |
| `evict-in-use` | `BytesHeld` | A holder evicts an artifact still in use (#92 / B-44) |

`handoff-cdn` (two nodes, both carriers, one point, `MaxRev = 4`, one cut, no flips) generated 8,153,348 and
found 682,071 distinct states, depth 35, no violation (32 s, 4 workers, 4 GB heap, 2026-12-04; the same with `Evict`,
43 s, 2026-12-09). All three bugs break `BytesHeld`. The other `handoff` configs set `Bytes = FALSE`, which disables `Fetch` and the bytes report and leaves
their behaviour unchanged.

## Drain records

#68 / B-21b. An operator drains a node or a cell by writing the entry `drain/{id}` into the cell's membership namespace
`{service}.{cell}` through authenticated `CellControl.Write` on a cell relay, and cancels it by deleting the entry. It is an
ordinary ordered write, so it shares the
namespace's revision order with members and the directory, and it adds no epoch. A cell drain is written to each ranged
service's namespace in the cell. Both accepting the write and planning from it require the cell's quorum. Operator writes
use the relay's optional `write_token` and can modify only `drain/{id}` keys in that cell; they cannot write members or range
assignments. An operator retry identity is `<issued_unix_ms>:<unique>`, valid for 24 hours. Its original result and fixed
expiry persist atomically, including across leader changes and snapshots; an expired identity is rejected. Cancelling and
then retrying an earlier drain returns the old receipt without restoring the record. The operator CLI remains deferred.

The publisher treats a drained member like a `draining` one: it gets no new ranges, and each range it holds hands off through
the existing `leaving` entries and the steps above, bounded by the drain's rate. A record that does not decode is corruption:
the publisher freezes that service until it is removed. Other services continue using their own validated inputs; the
unreadable service's absence clocks restart after recovery so an unseen reconnect cannot cause an early removal.
Operator cancellation remains an ordered quorum write even while publication is frozen. `service_isolation.tla` checks
service-local freeze, independent publication, conservative clocks and revision CAS; `cell.tla` checks durability.
`membership.tla` models record presence as `pubDrain` with `Order(n)`, which
writes or deletes it with a quorum, and completion as `CompleteDrain(n)`, which requires the node to own no ranges. The
deliberate bug `drain-record` gives a new range to a drained node and breaks `NewOwnersPublished`.

The convergence simulation limits permanent control-store damage to fewer than a voter majority. Losing a majority's
durable state requires operator disaster recovery, so the separate corrupt-voter test verifies that such a minority
cannot acknowledge new writes; the convergence campaign does not silently repair or bootstrap those stores.

The current hooks support node and cell scopes without a namespace selector, for the ranged datasets hosted by the service:
`quicksilver` in `quicksilver`, and `cdn` in `cdn`. Other datasets, `kv`, and namespace drains are rejected before
the Raft append. A node target must already be a member of that service and cell. The local planner writes `Drained` only
after every selected dataset hook reports zero units, using the same quorum and namespace CAS as placement. The completed
record continues to exclude its target from new assignments until it is deleted; a cell-scoped hook reports no cross-cell
movement and the cell drain is written once per ranged service as above.

While the writer is unreachable, the cell still accepts and cancels drains, but handoffs wait (#224), except one whose
targets were already fixed. The waiting ranges moving off the node stay `leaving`, the others stay `ready`, and the node
keeps serving all of them. So a drain with such ranges finishes only after the writer is back. Do not remove a node
before its record says `Drained`: it may hold data that no new owner has yet.

## Local control storage and recovery

Each cell embeds `raft-rs` 0.7.0 in its existing relay processes. A separate `control` storage instance uses the shared
`StorageEngine` contract (RocksDB with synchronous durable batches normally, persistent simulated disks under madsim).
Disposable product replay storage cannot be used to recover this authority. Raft votes, hard state and log entries persist
before dependent responses. Committed state, retained events, per-service revisions, retry results and applied Raft position
persist atomically before publication or operator acknowledgement. The leader assigns each event's `committed_at` once;
followers, snapshots and deliveries preserve it. Internal Raft terms fence proposals and do not add a membership or placement
epoch to subscriber views.

Production cell authority requires mutual TLS, including bearer-token operator writes; startup rejects missing TLS.
`membership.voter_ids` maps every configured voter address, including this relay, to a distinct certificate URI node ID.
The local entry must match `node_id`. Inbound Raft senders and outbound voter connections must match the configured
service, cell and node ID as well as the address's host SAN; shared hosts and multiple SANs grant no extra voter identity.
Simulation retains its explicit plaintext transport exception while validating the same configured identity mapping.

The configured voter addresses, certificate node IDs and group location are persisted along with each relay's identity. Mismatches and corrupt
records fail closed. At least three distinct voters are required. Voters are fixed for this version: changing `replay_peers`
independently is not a supported reconfiguration procedure. Initialize an empty cluster deliberately with
`[membership] bootstrap = true`, then disable that setting. Normal restarts recover retained disks with `bootstrap = false`.
Do not initialize a replacement disk as a fresh voter in an existing group; recovery/reconfiguration must preserve Raft's
durability assumptions. Permanent loss of a voting majority requires a separate disaster-recovery procedure and never
silently resets control state.

Control disks created before certificate identity pinning lack this identity record and are rejected. Do not erase or
re-bootstrap them in a live group to bypass validation. A pre-production empty group may be deliberately recreated;
an existing populated group requires an explicit offline migration preserving its complete durable state and voter identities.

Control snapshots contain live state without tombstones, the applied position and valid operator retry results. A lagging
relay installs a verified snapshot before resuming the ordered log. Subscriber event tails retain up to 256 events and
512 KiB per service; an older cursor receives a checksummed local full snapshot instead of falling back to the API. Live
control data is bounded at 16 MiB, operator retry records at 65,536, and Raft transport messages at 64 MiB. Exhaustion is an
explicit error. Internal CAS planner writes do not consume operator retry capacity. The current local storage layout writes
a checksummed control record; its write amplification grows with cell state and has not been load-qualified for large cells.

This replaces API-backed membership configuration. The obsolete `membership.api` field is rejected. Existing deployments
need a deliberate cutover: retain required operator drain intent, initialize the local quorum and restart dependent control
views. There is no automatic import of old API membership history and no supported mixed-version rolling cutover.

Adding a service adds a control namespace. Relays that know `analytics` (#232) add its empty namespace when they open a
six-service disk or install a six-service snapshot; any other missing namespace is refused. Upgrade all of a cell's relays
together. An older relay stops when it receives a seven-service snapshot or an entry in the `analytics` namespace, and
recovers once upgraded. There is no rollback: an older binary refuses a control disk that a newer one has written.

## Model

`membership.tla` abstracts the mesh and the reconciliation pass as atomic. Relays are numbers; selecting the lowest live
relay of a majority side represents a single committed publisher in this abstraction, not the implementation's election
algorithm. Actual leadership belongs to Raft. Relay partitions in this model are two transitive sides. `Tick` advances absence clocks:
one per relay and node (`gone`), plus the node's real absence (`gap`). Nodes connect, disconnect, drain, leave
gracefully and restart; relays crash, recover and change sides.

`Write` lets the assigner write any owner set within the directory rules, so how many owners a range gets and how many
ranges move at once are plans the model already admits. The per-service `replicas` and `max_moving` settings (#82 /
B-34) therefore need no model change. Artifact availability is not part of this protocol either: a held-only
`FetchRequest` reads only the asked holder's verified local copy, and `Sources::missing` only makes a reader skip
that holder for that artifact for a second. Neither writes committed state, and a holder without the bytes answers
`NOT_FOUND`, so the reader tries the next holder or S3.

Invariants and properties:

- `OnePublisher`: two relays never publish at once.
- `ClockBound`: without a past split, no relay's clock runs ahead of the node's real absence.
- `NoEarlyRemoval`: an entry is deleted only after a graceful leave, a full grace period of real absence, or a
  relay split.
- `Freeze`: with no majority anywhere, the published view and directory do not change.

The directory adds `Points`, the possible range starts, and `Write(r, p, o)`, which writes owners `o` at start
`p` (a new start splits the covering range). `Merge(r, p)` deletes start `p` when its entry equals the range before
it's (#66 / B-61). `Write` allows any plan within the assigner's rules, so the model checks those rules rather than
`assign`'s balance. The deliberate bug `merge-unequal` merges ranges with different owners and breaks
`NoDropBeforeReady`:

- `DirectoryCoverage`: start 0 always exists, so the implicit range ends cover the hash space.
- `NewOwnersPublished`: only published, non-draining members with no drain record become new owners.
- `NoUnhealthyRouting`: no member whose published storage is unhealthy becomes a new owner. `Sicken` toggles a
  node's storage health (`sick`); `Set` publishes it with the status (`pubSick`).
- `NoDropBeforeReady`: a range with a holder (`ready` or `leaving`) still in membership keeps a holder. A `leaving`
  owner goes only when every other owner of the entry is ready.

Owners are never demoted from `ready` to `populating`.

The model is one dataset's directory; datasets have independent directories. `Carriers` are the nodes carrying
that dataset, and `NewOwnersPublished` also requires a new owner to be one.

`handoff.tla` checks the handoff on the same directory rules, with membership and the relay mesh abstract: a member
is published while connected and removed only while disconnected, and `quorum` stands for a relay majority. Combined
with this model's relay and clock state, the handoff was too large for TLC: a two-node check with three directory
revisions passed 132 million distinct states without finishing. Per node and point it adds what relays last pushed
(`told`), unprocessed pushed frames in order (`chan`), whether the node follows and holds the point's data (`follow`,
`copy`), and what the node's own, possibly lagging, directory view says about the point (`view`): its own state
and whether another owner is ready, the only facts the node reads from it. Each frame records whether the node's view has
reached the revision the frame was derived from (`ok`), which is all a revoke's revision is used for; recording
the revision itself made the state space too large. `Push` sends a change of the published directory, `Receive`
follows or confirms and drops, `Copy` abstracts bootstrap and catch-up (relays.tla checks those), and `Observe`
catches the node's view up. A disconnect loses the node's frames, and its
next relay pushes everything again. `Write` marks an owner `ready` only from `ReadyFor`: the node is connected,
processed every pushed frame, follows the range and holds it. With `Faulty`, `BadRevoke` lets a relay revoke on its
own unpublished view. `Bound` limits directory revisions to `MaxRev` and each frame queue to two. With `Capped`, it
also limits a run to `MaxCuts` disconnects and `MaxFlips` quorum changes, so TLC reaches deeper directory histories;
uncapped configs keep both unlimited at shallower depth.

- `ReadyHasData`: every `ready` or `leaving` owner holds the data, so no range is dropped before its new owners
  are ready, even after a faulty revoke.
- `ServesHeld`: a node that serves a point from its own view (`ready` or `leaving` there) holds its data.
- `OwnedOrLeaving`: once a node has processed a revoke its relay pushed, it no longer holds that point's data. A
  confirmed revoke deletes it, and a refused one makes the relay push again.
- `KeepsHealthyHolder`: a directory write never lets go of a range's last healthy holder, even when an unhealthy
  owner is listed as ready. Health is per point (#103 / B-62): `sick` is the set of points a member's storage
  refuses and reports, all of them while the whole instance is quarantined. `Sicken(n, D)` damages points `D` (none
  for an I/O failure) and quarantines every point; `Narrow(n, D)` keeps only points `D`, which must cover every
  damaged one (the ghost `bad`); `Heal(n, h)` rebuilds point `h` in one step, so the model never shows a `ready` owner
  whose discarded range is empty and kept out of service only by its refusal (`relays.tla` checks the re-bootstrap). A `Connect` may follow a restart, which reads
  `sick` back from the quarantine record, or all points when it cannot be read as points.
- `DamageRefused`: every damaged point stays refused from its damage until its rebuild, across restarts.

Two configs check these with two points, so a range can be damaged in part. A relay-fed handoff of two points is too
deep for TLC to reach a ready owner damaged in part (one run passed 17 million states at depth 18 without finishing), so
`handoff-ranges.cfg` uses node-reported readiness, whose first directory write makes owners ready at once, with no
disconnects. It has not finished either (15.5 million distinct states at depth 14 without a violation, 2026-11-22), so,
like `handoff-volume-split`, it is left out of the default run. `handoff-ranges-restart.cfg` is relay-fed with one node,
faulty revokes and two disconnects: narrowing, restarts and the damage ghost need no second node. Their bugs:
`start-only` judges a range's health by its start alone and breaks `KeepsHealthyHolder` in `handoff-ranges`;
`unverified` narrows to the reported failure without verifying and `forget` comes back from a restart healthy, and both
break `DamageRefused`. In `membership.tla`, `Sicken`
toggles one point; a member with any unhealthy point still gets no new ranges, and bug `range-only`, which lets it take
a range clear of its unhealthy points, breaks `NoUnhealthyRouting`.
- `DirectoryCoverage`, `NewOwnersPublished`, `NoDropBeforeReady` and `Freeze` as above, against the abstract
  membership.

Neither model covers dropping a `leaving` range early under disk pressure (deferred to B-14).

`membership.tla` does not model message delays or a sibling whose stream fails silently: a node that moves to a relay whose
mesh stream to the publisher is dead but not yet detected can be removed and re-added once. Asymmetric
partitions are not modeled here. Raft supplies log matching and leadership ordering in the implementation; differing
membership observations during failover still need grace and handoff checks. `cell.tla` separately checks the integration
boundary: a durable quorum before commitment, no speculative application, atomic applied position and conditional revision
application. Its four negative controls break `DurableCommit`, `CommittedApply`, `AtomicApply` and `OrderedCAS`. It abstracts
Raft's election algorithm and does not re-prove the consensus library. Neither model proves liveness, the Rust implementation
or the complete B-23 gate.

## Checks

With the [official TLA+ release](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0) jar saved as
`scripts/tla2tools.jar` (checked in), run from `docs/spec`:

```sh
java -XX:+UseParallelGC -cp ../../scripts/tla2tools.jar tlc2.TLC -workers 1 -metadir ../../.codex-tmp/tlc-membership -config membership.cfg membership.tla
```

TLC 1.8.0 on 2026-10-31 with `Relays = {1, 2, 3}` and `Grace = 2`:

| Nodes | Generated states | Distinct states | Depth | Result |
|---|---:|---:|---:|---|
| `{1}` (`membership.cfg`) | 215,721 | 21,564 | 16 | no violation |
| `{1, 2}` | 71,697,001 | 5,180,040 | 22 | no violation (9 min 51 s) |

Negative checks in ignored temporary copies, 2026-10-31: publishing without a majority violates `OnePublisher`
at depth 2. Deleting on a draining status instead of a live `LEFT` marker violates `NoEarlyRemoval` at depth 6.
An earlier draft also restarted every clock when a relay's live set grew. Removing that rule violated nothing,
because a sibling counts as live only once its snapshot is synced, so the rule was dropped from the model and the
implementation.

With the directory, TLC 1.8.0 on 2026-11-01 with `Grace = 2` and `Points = {0, 1}`:

| Relays | Nodes | Generated states | Distinct states | Depth | Result |
|---|---|---:|---:|---:|---|
| `{1, 2, 3}` | `{1}` (`membership.cfg`) | 4,924,193 | 431,280 | 21 | no violation (57 s) |
| `{1}` | `{1, 2}` | 19,265,153 | 1,664,640 | 25 | no violation (2 min 8 s) |

The first draft of `Write` let a `ready` owner become `populating` again, which violated `NoEarlyDrop` at depth 6.
Negative checks in ignored temporary copies, 2026-11-01: revoking a `leaving` owner without a `ready` one violates
`NoEarlyDrop` at depth 8. Dropping owners still in membership violates it at depth 9. Giving ranges to draining
members violates `NewOwnersPublished` at depth 6. Writing from a relay without a majority violates `Freeze` at
depth 5.

With storage health (#13 / B-14), TLC 1.8.0 on 2026-11-01 with `Grace = 2` and `Points = {0, 1}`:

| Relays | Nodes | Generated states | Distinct states | Depth | Result |
|---|---|---:|---:|---:|---|
| `{1, 2, 3}` | `{1}` (`membership.cfg`) | 17,684,369 | 1,437,600 | 23 | no violation (1 min 17 s) |
| `{1}` | `{1, 2}` | 237,939,713 | 18,496,000 | 28 | no violation (24 min 11 s) |

Negative check in an ignored temporary copy, 2026-11-01: letting `Write` give ranges to a member whose published
storage is unhealthy violates `NewOwnersPublished` at depth 6.

After merging storage health with per-dataset `Carriers` (2026-11-03), TLC `2026.10.28.014557` checked
`membership.cfg`: 17,684,369 generated and 1,437,600 distinct states, depth 24, no violation (1 min 12 s). With one
node carrying the dataset the counts match the storage-health run; this TLC build reports the depth as 24.

With `Carriers`, TLC `2026.10.28.014557` (rev `56d37a9`) on 2026-11-02 checked `membership.cfg`
(`Carriers = {1}`): 4,924,193 generated and 431,280 distinct states, depth 22, no violation (12 s). The state
counts match the 2026-11-01 run; this TLC build reports the depth as 22.

The handoff model, run from `docs/spec`:

```sh
java -XX:+UseParallelGC -Xmx4g -cp ../../scripts/tla2tools.jar tlc2.TLC -workers 4 -checkpoint 5 -metadir ../../.codex-tmp/tlc-handoff -config handoff.cfg handoff.tla
```

The same TLC build on 2026-11-02, with `Nodes = {n1, n2}` under symmetry, both carrying the dataset, faulty
revokes enabled and no caps:

| Points | `MaxRev` | Generated states | Distinct states | Depth | Result |
|---|---:|---:|---:|---:|---|
| `{0}` | 4 | 28,163,121 | 2,782,754 | 40 | no violation (28 s) |
| `{0}` (`handoff.cfg`) | 6 | 83,417,417 | 8,237,636 | 46 | no violation (1 min 37 s) |
| `{0, 1}`, no faulty revokes | 3 | 965,875,582 | 88,204,865 | 48 | no violation (51 min 50 s after resuming from a checkpoint) |

With a refused revoke making the relay push again (2026-11-03), TLC 1.8.0 checked `handoff.cfg` with 4 workers:
124,714,070 generated and 11,769,576 distinct states, depth 49, no violation (6 min 32 s).

With the `Sicken` action, which lets a member turn unhealthy, TLC checked on 2026-11-05 (4 workers):
`handoff.cfg`: 396,310,318 generated and 34,143,510 distinct states, depth 51, no violation (23 min 44 s). With
`MaxRev = 4`: 143,956,394 generated and 12,408,194 distinct states, no violation (8 min 13 s). `Bug = "any-ready"`,
the deliberate bug where any ready owner counts, violates `KeepsHealthyHolder`.

With per-point health (#103 / B-62), TLC 1.8.0 checked on 2026-11-22 and 2026-11-23 (4 workers, 4 GB heap):
`handoff.cfg` 1,680,184,660 generated and 124,264,914 distinct states, depth 54, no violation (1 h 56 min), with all
seven bugs caught; `membership.cfg` 10,868,256 distinct states, depth 26 (14 min), all twelve bugs caught, `range-only`
included; `handoff-volume.cfg` 15,643,221 distinct states, depth 37 (11 min), both bugs caught;
`handoff-ranges-restart.cfg` 9,948,040 distinct states, depth 32 (11 min), `forget` and `unverified` caught.
`handoff-ranges.cfg` catches `start-only` (41,877 distinct states) and `unverified`; its full run passed 15.5 million
distinct states at depth 14 without finishing. `handoff-volume-faulty.cfg` was stopped after 2.5 hours at 141,835,871
distinct states, depth 26, with no violation: the new state made it too large to finish locally.

`publisher.tla` covers what these models cannot: `membership.tla` writes atomically, but a real directory write is
planned from a view and lands later, and any relay may plan. `publisher.cfg` passes 436 states; `Bug = "unconditional"`, a writer
accepting writes planned from any revision, violates `NoLostUpdate` and `NoRegression`. Run it from `docs/spec`
with `-config publisher.cfg`.

With two points ranges split. Faulty revokes act per point, so the one-point runs cover them; leaving them out keeps
the two-point run small enough to finish. Capped two-point runs with deeper revisions have not finished on this machine.

Negative checks in ignored temporary copies, 2026-11-02, with `Points = {0}` and `MaxRev = 4` unless stated:

- Confirming a revoke without checking the node's view violates `ReadyHasData` at depth 15.
- Marking an owner `ready` without its data violates `ReadyHasData` at depth 12.
- Giving a range to a node that does not carry the dataset (`Carriers = {n1}`) violates `NewOwnersPublished` at
  depth 8.
- Writing the directory without a quorum violates `Freeze` at depth 9.
- Confirming a revoke before the node's view reached its revision violates `ReadyHasData` at depth 20.
- Counting readiness before the node processed every pushed frame violates `ReadyHasData` at depth 22
  (`MaxRev = 6`, no faulty revokes). The trace: the range is revoked and assigned again, the relay counts the old
  stream's acknowledgements, the owner is published `ready`, and the node then processes the queued revoke and
  deletes the range.

The first attempt combined the handoff with this model. Even with three directory revisions it passed 132 million
distinct states without finishing, and an exact revision on every frame kept the separate model too large until
frames recorded only whether the node's view had reached it.

Implementation evidence is separate. Unit tests cover `membership::plan`, the relay member list and
configuration validation. `tests/sim/tests/membership.rs` runs the real `bedrock-relay` entry points, using `bedrock-api`
only for product-data scenarios. Its cell-authority scenario cuts off the API, drains and cancels a node, restarts every
relay and checks a fresh subscriber, rejects minority writes and wrong peer locations, and permits differing racks. Until the
API is back, every range keeps exactly its serving owners, each with all its data, and nobody new becomes `ready`; then the
move finishes (#224). Each scenario runs
for seeds 1, 2 and 42, twice each, comparing traces. It also covers join, relay failover, restart within grace,
drain, a cut-off node, a killed node, all relays down, and service and cell isolation. Its placement scenario
starts four CDN members in one cell and one in another. Every node sees two ready owners per range in its own
cell, and a killed member's ranges move to the others only after the grace period. Unit tests cover
`membership::place`, directory decoding, `placement::handoff` and the stale-view owner check. Replay one seed with
`BEDROCK_MEMBERSHIP_SEED=42` and the simulation flags in [relays.md](relays.md#checks-and-load-measurement).

#104 / B-63 adds operations under load. The membership scenario `operations_keep_redundancy_and_data_and_replay_per_seed`
scales out, cancels a drain mid-handoff, scales in, drains below the replica count (one member drains so the rest equal
the `cdn` replica count, then another drain moves nothing), drains the cell (which moves nothing and gives a joiner no
range) and restarts every holder and relay in turn. Throughout, every range keeps the `cdn` replica count of owners
holding its data and every handoff keeps a serving owner. After each step, data follows ownership.
`tests/sim/tests/operations.rs` runs real Quicksilver owners with a reader using the shared client through a scale-out,
three node drains, a cancel, a cell drain and a rolling restart. Each answer is checked against the writer's history,
at no lower revision than the last one the reader saw. A separate probe client fetches its routing table before the
scale-out and reads again only once the three original owners have drained, so every owner its table names rejects the
read and it has to fetch a newer table. Replay with `BEDROCK_OPERATIONS_SEED`.

On 2026-10-31 in WSL Ubuntu, every check listed in [relays.md](relays.md#checks-and-load-measurement) passed:
format, native and simulation clippy, native tests (176 shared-core unit tests) and simulation tests (129
shared-core unit tests). That includes the membership scenario, whose seeds 1, 2 and 42 each produced the same
trace twice. In that scenario, a drained member left within 0.1 simulated seconds. A member cut off from every
relay left about 50 s after the cut: the 30 s stream deadline plus the 20 s grace period. A killed member left
20.1 s after its process stopped. The full B-23 gate, nightly history and real deployed crash tests remain
separate work.

On 2026-11-01 in WSL Ubuntu, with the placement directory, the same checks passed. Native tests: 217 passed in 34
suites. Simulation tests: 176 passed in 28 suites. Each placement seed (1, 2 and 42) produced the same trace twice:
three ready owners per range 1.3 simulated seconds after start, and a killed member's ranges reassigned about
20 s after it stopped.

On 2026-11-01 in WSL Ubuntu, with storage health, the same checks passed. Native tests: 235 passed. Simulation
tests: 197 passed in 28 suites. The placement scenario now also corrupts one member's wrapped engine: every node's
view shows the dataset as unhealthy 0.1 simulated seconds after the corrupt read, and healthy again 0.1 s after the
recovery. Seeds 1, 2 and 42 each produced the same trace twice. Unit tests cover quarantine and isolation in
`health::storage`, readiness with a quarantined dataset, entry validation, relay member updates, session updates,
placement without new ranges for unhealthy members, and source selection skipping them per dataset.

On 2026-11-02, with relay-derived readiness (#22 / B-21 phase 4), owners become `ready` only after their relays
report them so, and `placement::promote` is gone. The placement scenario now waits until the directory has not
changed for 5 s before killing a member, since rebalancing passes through placed states between handoffs. Seeds 1, 2
and 42 each produced the same trace twice: placement settled 8.4–9.3 simulated seconds after start, and the killed
member's ranges were reassigned about 21 s after it stopped. Native tests: 240 passed; simulation tests: 200 passed,
28 suites each.

On 2026-11-03, with each ranged dataset's namespaces fixed in code and the CDN placing and following `cdn` ranges
(the `artifacts` label is gone), the same checks passed in WSL Ubuntu: format, native and simulation clippy, native
tests (256 passed) and simulation tests (217 passed). A relay now counts every fixed namespace toward readiness, even
one no write has reached yet, so a fresh `cdn` dataset still gets ready owners in the placement scenario. The
handoff scenario (`data_follows_ownership_through_faults_and_replays_per_seed`) writes to both `cdn` namespaces
through `bedrock-api` while members join, fail over, restart, are cut off, are killed and drain, and the relays lose
their majority. It checks that every holder keeps exactly the data of its own ranges. Seeds 1, 2 and 42 each
produced the same trace twice in all three membership scenarios.
