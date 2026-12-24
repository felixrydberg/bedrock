# Hibernatable WebSockets (#123 / S-15)

`websockets.tla` checks the socket lifecycle and event output protocol before its
runtime implementation. It composes with `volume.tla`: a roster write is an
acknowledged, recovered actor-volume commit, and `actor = "serving"` means the
single holder still has serving permission. It adds no quorum, membership,
placement epoch, heartbeat or replay protocol.

The finite bounds are two Gateways, two event scopes (one socket input followed
by one alarm), three lifetime-unique connection IDs, one restart per Gateway,
one holder replacement, and one queued frame per socket. The third ID belongs
to the first Gateway's replacement incarnation. Sleep and holder replacement preserve the durable
roster and the Gateway's sockets and attachments. The model's `boot` records
process lifetime only; it is not a wire membership epoch. Runtime IDs are unique
random IDs, generated with `bedrock_lib::uuid()`.

The full bounds are explicit in `websockets.cfg` and unchanged by the separate
`websockets-local.cfg` diagnostic. The latter has two Gateways, two original
socket IDs, one input event, two possible holder epochs and capacity one. Run
`TLC_WORKERS=1 TLC_HEAP=2g scripts/tlc.sh websockets-local` for a quicker
diagnostic. It does not check replacement IDs, an alarm event, inter-event
reordering/epoch admission, or queue overflow between events; its registered
negative controls exclude those cases. A local pass is not a full-model pass.

The roster holds connection references and their owning Gateway. Attachments
exist only at that Gateway and disappear on close or restart. The client's 101 follows
the roster commit. A delivered close removes the reference; a lost close leaves
a candidate. A certified owner's NotFound can remove it; a timeout preserves it
as unavailable. Wake recovers the candidate roster, not a claim that every
candidate is still live.

Restarting an awake object on a newly active deployment (#189 / S-22, `restart.tla`) happens between two events under
the same claim. It changes no state here: the holder keeps serving at its epoch, and the roster and sockets stay.

A socket opens within one ordinary event (#267). The event that accepts it first
binds it at its Gateway (`Bind`, once: `BindOther` is refused), then commits it to
the roster with its own writes (`Register`). Output can go to it from then on and
waits at the Gateway, so a later event cannot miss a client that is still waiting
for its 101. If that event fails (`AcceptFails`), the object never had the socket. A
client that is gone before its 101 is reported at most once to the object that bound
its socket (`Tell`), and the Gateway keeps the connection until then: a lookup before
that answers unavailable, not missing, also while the Gateway stops (`Stop`). Like
every end event, this one is best effort: if no holder can be reached within
`recovery_ms`, it is lost (`TellLost`), and a later lookup removes the roster entry
without a handler call.

An explicit actor close retires its ID even while the owner is unreachable.
The physical socket may remain open temporarily, but later input for that ID
is refused. IDs are never reused, including after Gateway restart.

Each event stages output in its own scope. Emission requires successful handler
completion, the required writes' committed acknowledgements, the same active
scope and a currently serving holder. Failure, cancellation, fencing and scope
expiry cannot emit effects. An alarm has the same gate even though it has no
response payload or incoming socket. Callback acceptance checks actor identity,
owning Gateway and the lifetime-unique socket ID. Output stays ordered for each
socket. Callback emission and arrival are separate actions: an already emitted
packet may arrive after the sender loses its lease. The Gateway remembers the
latest `(Writer.epoch, event number)` per socket and refuses duplicate or older
tuples, including an old packet delayed past a newer holder's output. The event
number resets on wake; `EpochAdmission` checks that the greater writer epoch
still admits the new event after that reset. This is volatile ordering and
fencing, not durable deduplication. An ambiguous inbound dispatch closes its socket; neither inbound nor
outbound ambiguity permits automatic replay. A full queue closes only that
socket. A full unrelated queue cannot disable a healthy socket's callback.

The model stages at most one abstract frame per `(event, socket)`. The runtime
can batch multiple sends, attachment changes and close effects under one event
tuple; transport tests must check within-batch ordering, overflow and outcomes.
The queue bound models per-socket messages, not byte/global memory accounting.
The separate [transport refinement](websocket_transport.md) checks graceful
input drain and retention of physical connection slots and byte reservations
through cleanup, without changing the lifecycle model's bounds.

The invariants have deliberate negative controls registered in `scripts/tlc.sh`:

| Bug | Required failure |
| --- | --- |
| `accept-before-commit` | `AcceptedRecorded` |
| `miss-pending` | `PendingReached` |
| `output-before-101` | `AnsweredFirst` |
| `rebind` | `SlotKept` |
| `silent-abandon`, `early-terminal` | `EndedForgotten` |
| `phantom-close`, `prune-abandoned`, `early-open` | `ToldOnce` |
| `forget-roster` | `RecoveredRoster` |
| `keep-attachment` | `AttachmentLifetime` |
| `reuse-id` | `IncarnationSafe` |
| `ungated`, `old-effects` | `OutputGated` |
| `unchecked-owner` | `OwnerBound` |
| `timeout-prune` | `UnknownRetained` |
| `retired-input` | `RetiredInputRefused` |
| `replay-input`, `replay-output` | `NoReplay` |
| `stale-callback` | `OutputOrdered` |
| `event-only` | `EpochAdmission` |
| `overflow-all` | `OverflowIsolated` |
| `unbounded` | `QueueBound` |
| `slow-stalls` | `HealthyNotStalled` |

Run `TLC_WORKERS=1 TLC_HEAP=2g scripts/tlc.sh websockets` for the model and all
its deliberate bugs. #267 has its own numbers below. Validation on 2026-11-27 used one worker and a 2 GiB
heap: the diagnostic config completed 69,546 distinct states at depth 27, and
all 16 full-bounds deliberate bugs broke their intended invariants. The full
baseline exploration was stopped after reporting 32,309,237 distinct states at
depth 32; it has no completed passing result. The full config remains unchanged
for longer runs. `HealthyNotStalled` is an enabledness
check; this model does not prove network progress, callback deadlines, exact live
enumeration during owner outages, permanently lost Gateway garbage collection,
WebSocket framing, TLS validation or real-socket behavior. Runtime/transport
tests must cover those boundaries. No exactly-once or client-delivery guarantee
is implied by callback acceptance into the Gateway's bounded queue.

## Runtime limits and mounting

Both Gateway and Compute configurations accept a `sockets` section. Unspecified
fields use `bedrock_lib::websockets::Limits` defaults:

| Budget | Default |
| --- | --- |
| Message / attachment | 64 KiB / 2 KiB |
| Pending per connection | 64 messages, 1 MiB (including in-flight input) |
| Gateway | 4,096 connections, 64 MiB pending across connections |
| One tenant at a Gateway | 1,024 connections, 16 MiB pending (#267) |
| Silent client | pinged after 30 s, dropped after 60 s (`ping_ms` and twice that) |
| Actor roster / event effects | 1,024 references / 1,024 effects, 1 MiB |
| Owner callbacks / input recovery | 4 concurrent, 1 s configured callback budget / 15 s |

The Gateway holds the sockets of its public listener's clients (`Sockets::upgrade`) and serves the internal
`Sockets.Bind`, `Sockets.Lookup` and `Sockets.Apply` RPCs. Only Compute may call them, and none of them waits, so the
Gateway does not limit how many run at once. It reads at most `effect_bytes` and 256 KiB for one call. Compute gives
an `Apply` up after `callback_ms`; the Gateway itself sets no time limit.
`Instance::event` carries typed socket events, ordinary requests and alarms through
the existing actor gate; its borrowed socket context stages outgoing effects.
The initial multi-service contract uses a test executor over real actor/volume
services.

## Opening a socket (#267)

1. **Gateway.** An upgrade is a GET like any other: it follows the deployment's routes, so it reaches the Worker through
   `worker_first`, or as a missing asset with `missing: worker`. The Gateway checks the handshake (400), reserves a
   connection for the deployment's owner and gives it an ID, all before the Worker runs. A tenant at its limit gets
   429; a full or stopping Gateway answers 503.
2. **Worker.** The connection travels in `HttpRequest.socket`, which only hosts read and write. The customer's request
   just says `Upgrade: websocket`. Passing that request to a stub passes the connection on. If the object answers
   without accepting it, the Worker may try another object.
3. **Object.** `ctx.acceptWebSocket(server, tags)` takes the connection of the event's own request, once. When the event
   ends with a 101, the object's host binds the connection for the object it is running (`Sockets.Bind`) and commits
   the roster entry with the event. No name or ID from the isolate decides which object gets the socket. The object
   must be of the Worker's tenant, as for every stub call (#206).
4. **101.** The Gateway answers it only if the object's host says that the event accepted the connection
   (`HttpResponse.accepted`). A 101 that a Worker makes up is an error. The Worker's headers go along, except the ones
   that belong to the connection. It may wrap the object's answer, but not replace its socket. A subprotocol that the client did not offer is a 502.

A client that is gone before its 101 is an `ABANDONED` event: the object hears one `webSocketError`, and the socket
leaves the roster. That is best effort, as above. If the accepting event failed, nothing is called.

A stopping Gateway refuses new upgrades, closes its sockets with 1001 and waits at most 5 s for their objects to hear
of it. Pings and their answers never reach the object, so they do not wake it. An open socket outlives the public
listener's limits on a connection's lifetime and count.

Deleting a Durable Object namespace (#273) does not close its open sockets, because no Gateway is told. A client that
sends a message then loses its socket, as the message fails. An idle one keeps it, and its place in the tenant's limit.

Differences from Cloudflare: a WebSocket that a Worker or an object accepts itself with `accept()` is not supported,
and neither is a WebSocket to another server. The Worker has to check `Origin`, as there: the Gateway passes it on
unchecked.

## Customer handlers (#190 / S-23)

The sandbox runs `webSocketMessage`, `webSocketClose` and `webSocketError` as
events of the object, like a request or an alarm: the same input gate, restart
check (#189) and limits (#193). What a handler sends, closes or attaches leaves
the sandbox in one ordered batch when the handler ends, and is staged only if
the event succeeded. The model's states and steps do not change.

- **Delivery** stays at most once (`NoReplay`). If a holder stops in the middle
  of a handler, the writes it had acknowledged stay, no reply is sent, the
  message is not replayed and the socket closes. A handler that throws or hits
  a limit closes its socket too. So does a message that needs more than
  `recovery_ms` (15 s), waking and queueing included, even if the bundle's wall
  limit is longer. One that still waits for a busy object then never runs: the
  Gateway's cancelled call drops it, and the host refuses it after the same time
  from its arrival if it never hears of that. One whose handler already runs
  finishes within the bundle's limits, and the object stays awake (#286). If it
  runs for another `recovery_ms`, the object does not hear of that socket's end,
  as that event waits no longer either. A message of a retired socket is refused, so none
  follows `webSocketClose` or `webSocketError`.
- **A failed event sends nothing.** Every event of the object, a request, method
  call or alarm included, can send to its sockets, and all of it goes out when
  the event ends. If the event fails, its sends, closes and attachment changes
  are dropped. On Cloudflare, what a handler sent before it threw may already
  have reached the client.
- **Limits.** The host refuses an event's effects over 1,024, 1 MiB or a
  message's or attachment's size when the handler ends, and the event fails like
  one that threw: a request answers an error and an alarm stays set. One event
  can so reach a full roster once. The 1 MiB counts a message once for each
  socket it goes to, with 42 bytes beside its text or data: a broadcast to 1,024
  sockets has at most 982 bytes for its message.
- **Attachments** hold what a stub's method call can carry (#192), such as
  dates, maps and bytes. Any other value throws. Message, Close and Error events
  carry the socket's attachment as it was when the Gateway sent the event. For Close and Error it is the last
  one, as the transport is gone. An awake object prefers the value it set or
  read itself in this wake, as an event that waited at the input gate may bring
  an older one. That holds across a restart on a new deployment. One gap is
  left: a message the Gateway sent before an earlier holder's last attachment
  change reached it brings the value before that change.
- **`getWebSockets`** is async and leaves out sockets of an unavailable Gateway.
  With a tag it answers the sockets accepted with it; `getTags` answers a socket's. A socket has at most 10 tags of
  256 characters, stored with its roster entry. Automatic responses are not offered.

`tests/sim/tests/websockets.rs` runs in normal and `cfg(madsim)` builds. Set
`BEDROCK_WEBSOCKETS_SEED` to replay one seed; the default checks seeds 1 and 2
twice and compares ordered observed execution, connection IDs and owner results.
Gateway owner contracts live under `crates/gateway/tests/unit/`. Connection
enumeration reports unavailable owners and lazily prunes certified missing IDs;
it does not infer permanent loss from an expired RPC deadline.

Lookup pages account for the configured maximum attachment size and reply
overhead under the existing 128 MiB snapshot bound. Successful pages remain
usable if a later page fails. Lookup and Apply divide the total callback budget
among owner waves, so a stalled first owner cannot consume every later owner's
time. An Apply is attempted once; serving loss cancels pending transport/RPC
work, while an already handed-off packet remains an unknown outcome.

Lookup also bounds aggregate retained attachment payloads to 128 MiB per event,
shared across pages and owners. Results exceeding that bound are unavailable,
not missing. The event caches and returns a shared snapshot without copying
the aggregate. Admission reconciliation requests presence only, so attachments
are omitted. A rejected multi-ID Lookup can be split into smaller read-only
requests under its original deadline; Apply is never retried this way.

Callback configuration must provide more milliseconds than the configured
number of owner waves (`ceil(roster / callback_concurrency)`). Each wave's
share reserves one millisecond for timer rounding within the total deadline.
A 1 ms budget with two sequential owners is rejected rather than promising
two network attempts under a deadline the runtime timers cannot enforce.

Lookup and Bind each use a separate bounded total budget of at least
ceil(4096 / callback_concurrency) + 1 milliseconds, independent of the current
registration cap. A larger configured callback budget still applies. This
preserves positive Lookup slices after lowering the cap; Apply keeps its
configured total deadline and is still attempted only once.

The configured roster cap limits new registrations. Admission at capacity first
reconciles confirmed missing connections; unavailable references still count.
Existing rosters remain readable after lowering the cap, and Close/Error reads
and validates its individual reference directly. Peer Close drains accepted
input in order before actor Close. Overflow hides a connection immediately but
retains its physical slot and outstanding byte charges until owner cleanup.
Automatic Pong replies bypass the application queue, and valid control frames
remain allowed when the application message limit is below 125 bytes.

## Runtime validation (2026-11-27)

Validation includes the merged S-16 / #124 changes at main commit
`e1d5c3c7d763b7f15de10ea90cd1ea0eec6b74bd`.

| Check | Result |
| --- | --- |
| Formatting; normal and madsim workspace/all-target Clippy with `-D warnings` | Passed |
| Normal `cargo test --workspace` | 778 passed, 7 ignored |
| Real-socket S-15 contracts, normal and madsim | All three passed in each mode |
| WebSocket seeds 1–500 | Every seed passed and matched its second run |
| Independent-process WebSocket replay | Seeds 1, 42 and 500 matched observed trace fingerprints |
| Runtime negative controls | In-flight input accounting, stopped-host output, ambiguous replay and stalled-owner isolation each caught its intended regression |
| Core VOPR quick checks | All six passed, including retained seeds and deliberate bugs |
| Independent-process core VOPR replay | Seed 42 passed twice with trace `7fe29d61de904db1` |

The full madsim workspace run used `--no-fail-fast` and remains blocked by eight
upstream failures: seven unchanged Compute tests construct a blocking Tokio
runtime, which madsim rejects before they exercise production code; `actor_routing`
seed 1 fails at `alarm redelivery after holder crash within 20s`. A pristine
archive of the main commit above, built in its own fresh target directory,
reproduced the same routing assertion and seed. All those Compute tests passed
in the normal suite. The VOPR replay script did not parse libtest-prefixed
fingerprints; the successful two-process comparison used the test binary's
output directly.

Builds used one Cargo job and one test thread; TLC used one worker and a 2 GiB
heap. The core VOPR quick launcher's internal subprocess count followed the
host's available CPUs despite the test-thread limit; subsequent VOPR replay
and pristine-main checks were pinned to one CPU. The opt-in real-binary S3
crash suite and project-wide nightly history were not run.

Cleanup removed this task's `~/bedrock-123-db1e`,
`~/bedrock-123-db1e-madsim`, `~/bedrock-123-baseline-src` and
`~/bedrock-123-baseline-target` directories (about 49 GiB), plus temporary
archives, validation helpers and TLC state files. Validation logs and the
shared sccache were retained. No Docker artifacts or VHDX compaction were involved.

## Review validation (2026-11-28–29)

The review fixes were validated on the same S-16 baseline above, without merging
later main changes. No dependencies were added. The duplicate large-roster
finding is handled by Compute's bounded Lookup paging; the Gateway's existing
reply limit remains enforced.

| Check | Result |
| --- | --- |
| Formatting; normal and madsim workspace/all-target Clippy with `-D warnings` | Passed |
| Normal `cargo test --workspace` | 789 passed, 7 ignored |
| Focused native Gateway and WebSocket contracts | 7 Gateway tests and 11 service contracts passed |
| Focused madsim WebSocket, actor-host and alarm contracts; shared limits | 13 service contracts and 2 limit tests passed |
| WebSocket seeds 1–500 | Every seed passed and matched its second run |
| Independent-process replay | Seeds 1, 42 and 500 matched fingerprints `34a8b2d171b51d6d`, `a872872d29d1e470` and `32f3ce926535692d` |
| New callback contracts under scheduling seeds 42 and 500 | All six passed for each seed |
| Runtime negative controls | Restoring the pre-fix runtime caused all 12 targeted regressions to fail; isolated Apply-budget and early-upgrade mutations also failed their intended assertions |
| Transport model | Full new bounds: 2,068 distinct states, depth 23; all 4 deliberate bugs caught |
| Lifecycle model | Separate diagnostic: 69,546 distinct states, depth 27; all 16 full-bounds deliberate bugs caught |

The negative-control runs compiled successfully, and each changed source file
was restored byte for byte before repeating the positive native checks. The
HTTP upgrade observer records successful replicated roster writes before the
101 response is handed to HTTP, rather than inspecting only final storage.
The large-attachment test crosses the real 128 MiB reply boundary, and the
coalesced Text/Close test uses one actual transport write.

All builds and tests used one Cargo job, one test thread and one-CPU WSL
affinity; TLC used one worker and a 2 GiB heap. The full lifecycle baseline was
not rerun, and its committed bounds, invariants and negative controls were not
weakened. The full madsim workspace suite was not repeated; its historical
blockers are recorded above. The opt-in S3 crash suite and nightly history
remain unrun.

Cleanup removed `~/bedrock-123-review-db1e` and
`~/bedrock-123-review-db1e-madsim` (about 39 GiB), plus generated validation
helpers, negative-control configs and TLC state directories. Logs and shared
sccache were retained. No Docker artifacts or VHDX compaction were involved.

## Follow-up review validation (2026-11-30)

The follow-up adds the aggregate attachment bound, shared event snapshot,
presence-only admission, read-only Lookup subdivision and timer-rounding margin
described above. Native `cargo test --workspace` passed 791 tests with 7 ignored.
Formatting and normal workspace/all-target Clippy with `-D warnings` passed;
the focused Gateway, shared-limit and service suites passed 7, 2 and 13 tests.

Restoring the prior runtime caught four regressions: attachment-free admission,
mixed Gateway/Compute Lookup limits, aggregate payload retention and later-owner
delivery under a small callback budget. Separate mutations of log-deletion
tracking and timer-budget validation each failed their intended assertion.
Every temporary source change was restored byte for byte; the positive native
checks passed again afterward.

The transport baseline completed 2,068 distinct states at depth 23, and the
separate lifecycle diagnostic completed 69,546 at depth 27. All 20 full-bounds
deliberate bugs violated their expected invariants. The full lifecycle baseline
was not rerun; its bounds, invariants, configs and deliberate bugs are unchanged.

Builds used one Cargo job and one test thread. The native
`volume_client_limits` binary repeatedly retransmitted its maximum-size bulk
under one-CPU affinity; its running process completed after receiving two CPUs,
without restarting or changing the test. Other checks used one-CPU WSL affinity;
TLC used one worker, a 2 GiB heap and `ActiveProcessorCount=1`.

Simulation-mode workspace/all-target Clippy passed with `-D warnings`. The
affected WebSocket, actor-host and alarm contracts passed 15 tests, and the
shared-limit suite passed 2. All 8 callback contracts also passed with scheduling
seeds 42 and 500. Full madsim workspace was not repeated; opt-in S3 crash and
nightly checks remain unrun. Their prior limits are recorded above.

WebSocket seeds 1–500 each passed and reproduced their observed trace on a
second run, including the real uncommitted-tail truncation before upgrade.
Independent processes matched seeds 1, 42 and 500 with fingerprints
`34a8b2d171b51d6d`, `a872872d29d1e470` and `32f3ce926535692d`.

Cleanup removed `~/bedrock-123-review2-db1e` and
`~/bedrock-123-review2-db1e-madsim` (about 40 GiB), generated helpers, temporary
negative-control configs and TLC state directories. Validation logs and shared
sccache were retained. No Docker artifacts or VHDX compaction were involved.

## Recovered-roster timing regression (2026-11-30)

The regression moves an actor with two live Gateway owners from roster cap 2,
callback budget 32 ms and concurrency 1 to cap 1 with a valid 2 ms budget.
Both original IDs must still enumerate as Accepted, and rejected admission
must query both owners using presence-only Lookup. Close/Error cleanup and
eventual admission under the lower cap remain covered by the same contract.

The pre-fix implementation failed the Lookup assertion with simulation seed 1.
The fixed source was restored byte for byte afterward. Normal and simulation
service contracts passed, including callback scheduling seeds 42 and 500.

Formatting and normal/simulation workspace-all-target Clippy passed with
warnings denied. Native workspace tests passed 791 with 7 ignored; affected
simulation contracts passed 15. Seeds 1-500 each replayed twice, and independent
processes matched seeds 1, 42 and 500 (fingerprints 34a8b2d171b51d6d,
a872872d29d1e470 and 0ca3f0dff86f89e5). Builds used one Cargo job and one test
thread, with two CPUs for native checks and one for simulation. Full madsim
workspace and TLC explorations were not repeated; the model change is
comments-only and all committed bounds/configs remain unchanged.

## Integration with origin/main (2026-11-30)

Merged main at b149e17e931bfb18a7b7305294a7631843523b6c. The four marked
conflicts preserve both socket and sibling-relay configuration, the socket
event's boxed protobuf field, artifact byte mappings, and both simulation
fixture settings. Simulation Clippy exposed an unmarked duplicate
bulk_max_bytes field in the KV actor fixture; the duplicate was removed.

Formatting and normal/simulation workspace-all-target Clippy passed with
warnings denied. Native workspace tests passed 827 with 8 ignored. The selected
simulation suite passed 23 contracts: WebSockets, actor host/alarms/workload,
one-cell and three-cell Compute binary replay, KV actors and volume cells.
All 8 callback contracts also passed scheduling seeds 42 and 500. Native jobs
used two CPUs, simulation one, with one Cargo job and one test thread.

The selected scenarios include their retained-seed replay and deliberate-bug
checks. An additional 500-seed WebSocket sweep was not repeated because other
issue sessions held the host's heavy-job lock. Full simulation workspace,
nightly and opt-in real-binary S3 checks were not run.

## Opening from the public Gateway (#267, 2026-12-24)

The model gained the accepting event, the abandoned connection, the stopping Gateway and eight deliberate bugs. On
GitHub, with 4 workers and a 10 GiB heap, `websockets-local` completed at its committed bounds: 2,775,696 distinct
states at depth 34. All 19 of its deliberate bugs and all 24 of the full `websockets` bounds broke their intended
invariants. The full baseline was not run: it has never completed, and its bounds are unchanged.
