# Actor volume protocol model (S-02 / #110, S-02b / #131)

`volume.tla` models one actor's quorum log on `bedrock-volume`, as planned in
[statefull/v2.md §5](../implementation-prototype/statefull/v2.md#5-storage-bedrock-volume): an appointed holder claims
with epochs and appends, three slots in different cells promise and fsync, and a maintainer flushes committed entries
to S3. It also models the three changes that move votes. S-02b (#131) adds epoch reservation and the repaired state
after a disk wipe. S-03 (#111), S-04 (#112) and S-06 (#114) implement it.

## What is modeled

- **Slots** `a`, `b`, `c` hold a promise (epoch and holder), a highest reserved epoch, a log of entries (epoch and
  holder), a state (`vote`, `leave`, `seal`, `pop`, `repaired`, `off`) and the topology version they accept. `d` is
  the node a change brings in.
- **Holders** `h1`, `h2` compete. `Start` picks the highest epoch seen plus one, and `Reserve` records it at slots: a
  slot accepts only an epoch above its highest reservation. Once a quorum has reserved it (`Reserved`), the holder
  claims at that epoch. `Grant` accepts a claim only above the slot's promise, at its version or newer, and not while
  another holder's lease is live there. With a quorum,
  `Recover` fixes the most advanced log the slots sent (highest last-entry epoch, then sequence). `Write` appends the
  no-op and later entries. `Release` is a last entry after which no lease is live. `Fence` is a self-fence or a crash.
- **Appends.** `Replicate` sends the holder's log to a slot whose promise is the holder's ballot. The slot takes the log,
  which copies the missing tail and truncates an old epoch's uncommitted tail, and fsyncs. The holder acknowledges in
  the same step when that fsync completes a quorum. It counts only an entry of its own epoch, which commits the
  entries before it (Raft's Figure 8 rule). The slot learns the commit point with the append.
- **Lease.** Under the bounded-drift assumption a holder self-fences before any slot sees its lease expire, so a slot
  sees a live lease exactly while its promised holder is between `Recover` and `Fence` or `Release`. The code
  approximates `Live` from above: a slot counts a promise as leased while its host heartbeats, until the host says
  that claim ended (#124 / S-16). The host says so only once its writer stopped answering: it fenced, or its claim
  failed. Two leftovers still over-approximate it: an ended claim not yet acknowledged, and the claims of a host that
  restarted.
- **Leases per slot** (#217; `SlotLeases` is `TRUE` only in the `volume-lease`
  and `volume-replace` configs). The other configs use the coarser premise
  above: no slot sees a live holder's lease end, so none promises another host while the holder runs. The code allows
  more. A slot that hears no heartbeat for 5 s may promise another host while the holder serves on with the other two.
  With `SlotLeases`, a live holder's `granted` is the set of slots it counts towards its lease. `Lapse` stops counting
  a slot, which may then promise another host. `Prove` counts it again, but only while it still promises the holder: in
  the code, it answers a claim sent since its heartbeats came back.
- **A range that moves under a lease** (#259, `volume-lease-handoff`). The old owner still answers the holder's
  heartbeats, which name no range, and the new owner has never heard from the holder. So:
  - The heartbeat answer counts the ranges the node ever sealed (`HeartbeatReply.seals`). The count changes in the same
    durable step as the seal. When it changes, the host starts a new run of heartbeats, and its writers there repeat
    their claims. A sealed range refuses the repeat, so the slot stops counting (`Prove` needs `Takes`).
  - The seal voids the proofs of every actor on that node, also in ranges that stay. The last heartbeat before it still
    holds their leases for its 4 s, but no later one does (`Lapse` after `Seal`). Writers prove their slots again within
    about a second, so an actor that has only two slots left goes on too.
  - The new owner treats every holder in a range as live for 5 s after its copy ended (`Moved`). The holder counts the
    old owner for at most 4 s after the seal, which came before the copy. The wait starts in the step that lets the
    range answer, and a restarted node waits 5 s anyway.
  - The wait is per range, so receiving many ranges in a row does not add up: an actor's slot refuses a takeover for at
    most 5 s after each move of its own range, and its two other slots can take over meanwhile.
  - The writer keeps the slots it opened with. One moved range leaves it two, and it goes on. After a second one it
    stops, and the next event claims the actor where its slots are then.
- **A replaced owner that still answers** (#268, `volume-replace`, `volume-replace-epochs`). The relays may give `c`'s
  range to `d` while `c`, cut off from them, still answers hosts (`Replace`). Both then stand for one slot, so a holder
  with `a` and `c` and one with `b` and `d` would each have a quorum. `c` therefore stops taking reservations and claims,
  and `d` copies only after that and after the attempts then in flight. `c` still takes its holder's appends and proves
  its lease. The model lets one holder use both `c` and `d`, which the code never does; that only adds behaviours. Two
  things are left out. The maintainer and S3: `FlushCommitted` checks instead that whatever could be flushed is
  committed. And imports from another DC (S-17): a slot checks an import as it checks a claim, which unit tests cover.
- **Maintainer.** Two slots (`a`, `b`) can each believe they are the maintainer. `OpenMaint` is SlateDB writer fencing:
  the newest opener fences the other. `Flush` appends one atomic batch to S3, up to the announced commit point.
- **Backpressure and truncation** (S-05, #113; config `volume-truncate` only, so the other configs keep their state
  spaces). Every slot tracks the commit point it knows. `Learn` is an append refused under backpressure: the slot
  writes nothing, as with a lost message, but learns the announced commit point for the part of its log that matches
  the holder's, so a full slot can still truncate. `Truncate` drops a slot's log through what S3 holds, but never
  past the commit point the slot knows; the dropped prefix is then read from S3. `Skip` (S-06, #114) lets a slot
  whose log ends below S3 take S3's state as its log, keeping its vote, but only when S3's last entry is no newer than
  the slot's promise.
- **Changes**, one per config (`Change`):
  - `handoff`: `c` becomes the leaving owner and seals. The populating owner `d` copies from the sealed `c`, reports
    ready, then votes in `c`'s slot position; `c` drops the range. Readiness is reported by the node and checked by
    its relay (the B-21 change for `volume` ranges).
  - `wipe`: `c` loses its promise, reservation and log, and comes back populating. It copies from both peers, keeping
    the higher promise and reservation and the more advanced log. It then waits as `repaired`: it takes claims and
    appends, but counts towards no reservation, claim or commit quorum. It votes again once an append tells it that a
    claim above the highest reservation it copied has committed.
  - `topology`: version 1 is `{a, b, c}`, version 2 needs majorities of both `{a, b, c}` and `{a, b, d}`, version 3 is
    `{a, b, d}`. Claims and appends carry the version the holder read, and a slot refuses an older one.

- **Deletion** (S-05b, #137; `Deletes = TRUE` only in the `volume-delete-*` configs, so the others keep their state
  spaces). Each entry says whether it is a `DELETE`. `Write(h, TRUE)` appends one, as a claim's first entry or from an
  open holder; the holder never opens, or stops serving, after it. A slot that learns the `DELETE` committed (in
  `Replicate`, or `Learn` under `truncate`) keeps only a tombstone (`gone`): it drops its log and refuses
  reservations, claims and appends. A claimant whose recovered log holds a `DELETE` may only write `DELETE` again.
  `Copy` copies the tombstone (repair and handoff); `Wipe` loses it, and the repair copies it back from a peer. The
  grace period and the purge of the actor's keys from its range database after it are not modeled: tombstones stay,
  so no claim reads S3 again. Dropping tombstones so that an ID can be reused is not part of the protocol yet.

- **Closing a namespace** (#245; `Closes = TRUE` only in the `volume-close-*` configs). The actor's Durable Object
  namespace is deleted at any point of its life. A pass (`StartPass`) reads the directory and sends the mark to every
  node listed for the range, in any state, so also to a leaving, populating or wiped one. `Mark(n)` sets the same
  tombstone (`gone`) without a `DELETE` in any log, and `Copy` carries it. A node can finish its copy before its source
  has the mark, and join after the directory was read. So passes repeat until one finds every node already marked.
  The code copies in pages, so a mark set at the source during a copy may be missed. That is a copy from before the mark:
  its target was in the directory already, so the passes mark it directly.
  - **`Waited` is a premise of the model, as `Live` is.** It says that one lease after a mark no holder still counts a
    marked slot: its heartbeat reply named the namespace, or it heard nothing and let the lease lapse. The code keeps
    it with `Store::settled`, which is true once this process has known the mark for a lease. The simulation
    `a_deleted_namespace_runs_nothing_again_and_seeds_replay` (`tests/sim/tests/d1.rs`) checks it: it cuts the
    heartbeat replies to the host of an awake object that writes nothing, so that nothing but its lease stops it.
  - **The code confirms after a pass that finds every node settled.** A pass takes at most 4 s and a lease is 5 s, so
    every mark is from before that pass began, which is what `pass.new = FALSE` says. A node that restarted counts its
    lease from the restart. Two deletes at once both wait, as neither relies on having set the mark itself.
  - **One pass covers every cell.** A range can be copied from another cell's owner, so cells are not confirmed one by
    one.
  - **A replaced owner (#268) need not hear of the delete.** `volume-close-replace` checks it: the owner left the
    directory and has no mark, but a holder needs one more slot, and the other two refuse it. While it is still listed,
    a pass that cannot reach it fails. A node takes a mark whether or not the relays confirmed its ranges.
  - **Known limit: two replaced owners.** Two owners of a range are cut off from the relays, a host still reaches both,
    and a delete marks the other owner and the first replacement before the second owner is replaced. A closed object
    does not count as healing, so that replacement goes ahead and the delete is confirmed, while the host keeps serving
    the object with the two cut-off owners until it loses one of them. That is accepted: it needs all of this at once
    and affects no open namespace. `volume-close-replace` has one replacement, so it does not model this.
  - **Not modeled:** a node that joins a cell without copying the range from an owner, as all nodes of a new DC, or of
    two new cells of one DC, do. They have no mark. Until its replica of the namespace's record shows the removal, a
    host could create an object there. That is accepted: nothing reads or lists it once the record is gone everywhere.

- **Kinds** (#243; `Others` is empty except in `volume-kinds`). A host in `Others` calls the actor as another kind, as a
  Durable Object binding naming a cron actor would. A slot whose log holds an entry refuses reservations and claims of
  another kind than its writer's (`WrongKind`), so a refused call leaves the kind its alarm Wakes are sent with. An
  entry needs a claim quorum, so once one is on a quorum no other kind wins a claim, even before the slots know that it
  committed. The claim check alone keeps `KindKept`; the reservation check keeps a refused call from using up an epoch.
  A claim that wrote no entry fixes nothing. The first kind to commit an entry keeps the actor: the slots
  cannot tell which kind was meant (`NeverOther` shows it). A slot that alone took an entry of a kind that then lost
  refuses the actor's kind until a repair replaces its log. So the holder takes `WrongKind` as final only from two
  slots, and otherwise claims again above the epochs it saw. Meanwhile the actor needs both other slots, and wiping one
  of them leaves it without a quorum for good. The model checks safety only, so no invariant covers this.

Messages are abstract. A grant the holder has received stays counted after the slot that sent it is wiped or hands
off, and a fenced holder's appends still arrive.

## Invariants

| Invariant | Meaning |
| --- | --- |
| `NoLostAck` | No two entries commit at one sequence. Every acknowledged entry is in the recovered log of every holder that won a later claim, and of any other holder that won the same epoch. |
| `OneWriter` | At most one holder serves the actor (is open). |
| `DeletedNeverServes` | Once a `DELETE` has committed, no holder serves the actor (S-05b). |
| `ClosedNeverServes` | Once the delete of its namespace is confirmed, no holder serves the actor (#245). |
| `ClosedEverywhere` | From then on every node that has the range, unless it is still copying it, has the mark and erases what it holds. |
| `KindKept` | Once an entry has committed, no later claim of another kind wins and none of its entries commits (#243). |
| `NoStaleAppend` | Once a newer holder serves, an older epoch commits nothing that holder lacks. A late fsync may still complete the quorum of an entry the newer holder recovered. |
| `S3Committed` | Every entry in S3 is committed, at its sequence. |
| `TruncatedInS3` | What a slot truncated is what S3 holds at those sequences, so reads of it from S3 are the slot's log. |
| `TypeOK` | Catches mistakes in the model only. |

Each deliberate bug in `scripts/tlc.sh` breaks the invariant named beside it:

| Config | `Bug` | Breaks | What it does |
| --- | --- | --- | --- |
| `volume-base` | `appoint` | `NoLostAck` | Recovery takes the last slot's log, not the most advanced |
| `volume-base` | `previous` | `NoLostAck` | A previous-epoch entry counts as committed once on a quorum |
| `volume-base` | `flush` | `S3Committed` | The maintainer flushes past the announced commit point |
| `volume-handoff` | `populating` | `NoLostAck` | A populating slot votes |
| `volume-handoff` | `unsealed` | `NoLostAck` | The populating owner copies from an unsealed leaving owner, which keeps voting |
| `volume-wipe` | `self-epoch` | `NoLostAck` | A holder claims at its own highest seen + 1, without reserving it |
| `volume-wipe` | `early` | `NoLostAck` | A repaired slot votes at once |
| `volume-topology` | `new-only` | `NoLostAck`, `OneWriter`, `NoStaleAppend` | During the transition a quorum of only the new slot set counts |
| `volume-truncate` | `learn` | `S3Committed` | A refused append teaches the commit point past where the slot's log matches the holder's |
| `volume-truncate` | `truncate` | `TruncatedInS3` | A slot truncates through what S3 holds, past the commit point it knows |
| `volume-truncate` | `skip-keep` | `TruncatedInS3` | A slot behind S3 keeps its own prefix and only appends S3's tail |
| `volume-truncate` | `skip-any` | `TruncatedInS3` | A slot skips to an S3 point newer than its promise, so its fenced holder's appends land on it |
| `volume-kinds` | `any-kind` | `KindKept` | A slot never looks at the kind |
| `volume-kinds` | `commit-kind` | `KindKept` | A slot refuses another kind only once it knows a commit |
| `volume-kinds` | `reserve-only` | `KindKept` | Only the reservation checks the kind, not the claim |
| `volume-lease` | `sticky-lease` | `OneWriter` | A slot counts towards a holder's lease because it promised the holder once, whatever it promised since |
| `volume-lease` | `unpromised-lease` | `OneWriter` | A slot that never promised the holder counts towards its lease |
| `volume-lease-handoff`, `-small` | `moved-lease` | `OneWriter` | The new owner of a range takes another claim while the holder still counts the old owner |
| `volume-lease-handoff`, `-small` | `gone-proof` | `OneWriter` | An owner that gave its range up still proves the promise it kept |
| `volume-replace`, `-epochs` | `unconfirmed` | `NoLostAck` | A replaced owner goes on taking claims |
| `volume-replace`, `-epochs` | `early-copy` | `NoLostAck` | The new owner copies before the replaced one stopped taking claims |
| `volume-delete-wipe`, `volume-delete-handoff`, `volume-delete-truncate` | `undelete` | `DeletedNeverServes` | A tombstoned slot grants claims as a blank slot |
| `volume-close-handoff`, `volume-close-wipe`, `volume-close-replace` | `close-copy` | `ClosedEverywhere` | The copy of a range does not carry the mark |
| `volume-close-handoff`, `volume-close-replace` | `close-once` | `ClosedEverywhere` | The delete is confirmed after its first pass |
| `volume-close-handoff`, `volume-close-wipe`, `volume-close-replace` | `close-early` | `ClosedNeverServes` | The next pass starts without waiting out a lease |

## Bounds

The third epoch multiplies the state space, so each config gets the bounds its checks need:

| Config | Change | `MaxEpoch` | `MaxLen` | Why |
| --- | --- | ---: | ---: | --- |
| `volume-base` | none | 4 | 1 | Raft's Figure 8 needs four claims; single-entry logs suffice because the bug commits before the no-op |
| `volume-handoff` | handoff | 2 | 2 | Two competing claims around the handoff |
| `volume-wipe` | wipe | 2 | 2 | Two competing claims around the wipe |
| `volume-topology` | topology | 2 | 1 | One claim per version is enough for the joint-majority checks |
| `volume-truncate` | truncate | 2 | 2 | Two entries let a slot match the holder's log in part and truncate in part |
| `volume-kinds` | wipe | 2 | 1 | One claim per kind and its first entry are enough for all three bugs; the wipe checks that a copied log keeps its kind |
| `volume-lease` | none | 2 | 2 | A second claim while the first holder serves, and room for its no-op after the first holder's entry |
| `volume-lease-handoff` | handoff | 2 | 2 | As `volume-lease`, with the range moving at any point of either claim |
| `volume-lease-handoff-small` | handoff | 2 | 2 | The same for a quicker run (`Serving`): the range moves only after a commit, no holder stops and nothing is flushed |
| `volume-replace` | replace | 2 | 2 | Two competing claims around the replacement, with leases per slot |
| `volume-replace-epochs` | replace | 3 | 2 | A third claim, so the actor already has data when two hosts compete |
| `volume-delete-wipe` | wipe | 2 | 2 | A `DELETE` around a wipe and the repair that copies its tombstone |
| `volume-delete-handoff` | handoff | 2 | 2 | A `DELETE` around a range handoff |
| `volume-delete-truncate` | truncate | 2 | 2 | A `DELETE` learned through a refused append, with truncation and skips |
| `volume-close-handoff` | handoff | 2 | 1 | A close at any point of two claims and a range handoff, with `SlotLeases` |
| `volume-close-wipe` | wipe | 2 | 1 | The same with a wipe and its repair; `close-once` needs a node that joins, so only the handoff and the replacement have it |
| `volume-close-replace` | replace | 2 | 1 | The same with an owner cut off from the relays (#268), which no pass reaches once it is replaced |

Two hosts, symmetric except in `volume-kinds`. `MaxEpoch 3` with `MaxLen 2` grew past 38 million distinct states for
`handoff`, and past 61 million for `volume-kinds`, without finishing.

## Model choices to confirm in S-03

- **Appends check the holder too.** A slot writes an append only when its claim's epoch and holder both match. v2.md
  says "the epoch matches its claim"; the claim record holds both. It matters only if two holders win one epoch.
- **The topology transition ends after a joint commit.** v2.md does not say when version 3 starts. The model allows it
  only after an entry has committed under joint majorities, as Raft commits `C_old,new` before `C_new`. Without such
  a rule, a version-1 commit on `{a, c}` and a version-3 claim on `{b, d}` share no slot.
- **Slots learn a version from claims and appends.** Reading it from the topology record earlier only adds refusals,
  which a lost message already covers, so the model leaves that out.
- **Log truncation after a flush** is modeled as a truncation point (`volume-truncate`); slots keep their whole log
  beside it, and `TruncatedInS3` checks that the truncated prefix is S3's. Alarms, reads and the overlay are out of
  scope. Alarm delivery is checked separately by [alarms.tla (#117 / S-09)](alarms.md).
  The next section says what the code needs so that this abstraction stays sound.

## Truncation and `Slot.flushed_epoch` (#112 / S-04)

The model's `Replicate` sends a slot the holder's whole log (`hlog`), so the holder always knows the epoch of the
entry before anything it sends. That is how a slot's log is checked against the holder's at the append point, and
how a slot holding an old epoch's tail gets it truncated. In the code, a slot answers `Log` only with entries after
its flushed point (S-05 truncates the rest once S3 holds it). A holder that recovers from such a slot therefore lacks
the entry at the flushed point, and without its epoch it cannot send a lagging slot the entry after it.

`Slot.flushed_epoch` (`crates/lib/proto/volume.proto`, field 10) closes that gap. Every slot answer carries the epoch
of the entry at its flushed point, from `ClaimRecord.flushed_epoch`. The claimant's recovery reads it with the first
`Log` page and uses it as the epoch before its first recovered entry (`recover` in
`crates/compute/src/actors/volume.rs`). The field adds no step and no state the model lacks: `Truncate` drops only
what S3 already holds, so the epoch at the flushed point is known before a slot truncates, and the specification
keeps no field for it. Two facts make it safe:

- An entry at a slot's flushed point is committed, because S3 holds only committed entries (`S3Committed`). Its epoch
  is the same on every slot that holds it.
- A slot without that entry still refuses the append with `LOG_GAP`, as in the model. The holder then stops sending
  to it until S-06 repairs it.

The `flushed_point` scenario in `tests/sim/tests/volume_client.rs` checks this. Two slots are truncated, and a third
whose log ends exactly at the flushed point catches up through the next holder. Without the field, it is stuck.
S-05 models truncation itself with `Learn`, `Truncate` and `TruncatedInS3` (above); the code reads the dropped prefix
from S3.

## Resolved: slot repair after a disk wipe (S-02b / #131)

A slot that loses its data also loses the promises it gave. The rule is:

1. **Epochs are reserved at a quorum.** Before claiming, a holder reserves `highest seen + 1` at two slots. A slot
   accepts only an epoch above its highest reservation, and fsyncs it. A holder never claims at an epoch it picked
   alone, as Rivet's Depot volume never lets a writer pick its own epoch.
2. **A repaired slot is a learner.** It copies claims, reservations and logs from both peers and keeps the highest
   reservation as its floor. It then takes claims and appends, but counts towards no reservation, claim or commit
   quorum.
3. **It votes again once a claim above its floor has committed its no-op.** Every promise it gave before the wipe was
   for an epoch reserved at a quorum, so one of its peers holds that reservation and the floor covers it.

The cost is one round trip and one fsync per claim (each wake and failover). Durable safety still uses no clock. Range
handoff needs no such rule: the populating owner copies from the sealed leaving owner, which has given every promise
and reservation it will give.

### Why: copying from both peers is not enough

`volume-wipe` failed `NoLostAck` when the repaired slot voted after copying (16 states, `MaxEpoch 2`, `MaxLen 2`):

1. `h1` and `h2` both claim epoch 1.
2. `c` grants `h1`. Then `c` is wiped and copies from `b`, which has promised nothing yet.
3. `b` grants `h1`: `h1` wins epoch 1 with the old `c` and `b`.
4. `c` copies from `a` (nothing promised yet), and `a` grants `h2`. `c` becomes ready with no promise and grants `h2`:
   `h2` also wins epoch 1, with `a` and the new `c`.
5. `h2` commits its no-op on `a` and `c`. Two holders hold epoch 1.

### Why: waiting for a newer claim is not enough on its own

Rule 3 alone, with holders still picking their own epoch, also fails `NoLostAck` (22 states):

1. `h1` claims epoch 1, fences, then claims epoch 2. Only `c` grants `(2, h1)`.
2. `c` is wiped. `a` and `b` have promised nothing.
3. `h2` starts after the wipe and picks epoch 1, because epoch 2 existed only on `c`. It commits its no-op on `a` and
   `b`, opens and appends a Release entry.
4. `b` grants `(2, h1)`. `h1` recovers with the old `c` and `b`, whose log holds only the no-op.
5. `c` finishes copying, learns that `h2`'s no-op committed and votes again. The Release entry commits on `a` and `c`,
   and `h1` lacks it.

A claim that starts after the repair need not have a higher epoch. With rule 1, epoch 2 is reserved on `a` or `b`, so
`h2` picks a higher epoch and the repaired `c` copies 2 as its floor.

## Slot repair and range handoff in the code (S-06, #114)

`crates/volume/src/repair.rs` implements `Copy` and `Ready`. The relay side, where the node reports readiness and its
relay checks it, is `handoff.tla` with `Reported` ([membership.md](membership.md#node-reported-readiness-volume-114--s-06)).

- **Seal.** A new owner copies its range from the `leaving` owner with `Repair` requests that carry `seal`. The first
  one seals the span it asks for durably on the leaving owner, which then refuses `Reserve`, `Claim` and `Append`. Only
  that span: a view that applied half of a range split shows the leaving range running on over hashes the owner keeps
  serving, and a seal is never lifted (#77 / B-58). Each write checks the seal under its actor's lock, and sealing
  takes every lock once, so no write is in flight when the copy starts. The leaving owner thus has given every promise
  it will give (`Copy` in a handoff requires `st[m] = "seal"`).
- **Which path.** A `populating` owner copies from the range's `leaving` owner when there is one. Otherwise the last
  owner was removed, and it repairs as after a wipe. A `ready` or `leaving` owner whose store started empty while it
  owned ranges lost its disk, and it also repairs. A store that started empty while its node owned nothing is `fresh`:
  a range it is first given `ready` (a cell's first owners) has nothing to copy. Trust is per span: a fresh store
  records in `m/stale` each span it forgets or clears, and every copy clears first, so only those spans need a repair
  if they are `ready` there again. Distrusting the whole store for one lost range left owners waiting on each other's
  repairs (VOPR seed 16, #85 / B-59). No model covers this rule; it assumes a cell's first plan happens once, before
  any volume node holds data, so the control state of a cell that served actors must never be bootstrapped again
  ([membership.md](membership.md)). The relays write those first owners
  only once `replicas` volume members can take them: an owner added later would repair from one slot, and the range
  would stay `repaired` (#77 / B-58, seed 426). Likewise the relays replace owners that left membership one at a time:
  the others stay listed, taking nothing new, while another owner of one of their ranges copies or heals, so a relay
  partition that expires two owners together repairs neither from one source, and an owner that comes back keeps its
  copy (seed 302). Copies in other ranges do not count, since an actor lies in one range (#282). At most `max_moving`
  ranges (16 by default) are in handoff or replacement at once, which bounds the load on the owners copied from.
- **A lost owner in the middle of a move** (#282). The relays drop a `leaving` owner they lost, as above, and the
  `populating` one then repairs from the other slots, after `HOLD`. A copy that fails reads the routes again, so it stops
  asking the lost owner. `volume.tla` needs no config for it. An owner that
  had not sealed the range is `c` in `volume-replace`: it still answers hosts. One that had sealed it is the same `c`
  when no message reaches it any more. A copy from the sealed owner that ends after the drop is `volume-handoff`'s.
- **Repair** copies from every `ready` or `leaving` owner of the range in every cell of the DC, keeping only actors
  with a slot both there and here. Per actor it keeps the more advanced log with its overlay, and the higher promise
  and reservation, which is `Copy`'s rule. It then marks the actor `repaired`. A source copy that is itself repaired
  is no voting peer: its log is not taken, but the actor is recorded here as `repaired`, with that copy's reservation
  and promise epoch as its floor (`Copy` in `rewipe`).
- **Unknown actors.** The range is marked repaired while the copy runs, so an actor that no source had a record of
  starts `repaired` with floor 0. A repair that copied at least two slots of every part of the range, none of which
  reported its range repaired, lifts the mark, and such an actor votes (`Blank` in `volume.tla`, #77 / B-58). Where
  the node's own view lists two other owners, a repair whose routes list fewer sources for some part waits and tries
  again, so a lagging route table does not leave the mark behind (soak seed 1). Every repair copies only
  `HOLD` (60 s) after the node first tried it for this assignment of the range: the 20 s below, and then the longest a
  host's claim attempt runs. A grant the lost copy gave an attempt in flight at the loss is then at a peer too, or the
  attempt never completes a quorum. Copying at once let a
  slot judge itself blank before a peer saw the attempt; after two such losses two holders claimed one epoch (`Held`,
  bug `unheld` in `rewipe`). Otherwise the mark stays until the range leaves the node.
  Without the lift, each removed owner's replacement added a repaired slot for every actor never claimed since, and two
  of them left a new actor no quorum (`UntouchedVotes` in `rewipe`).
- **Confirmed ranges** (#268, `Replace`). A node cut off from the relays goes on serving from its last directory, and
  hosts may still reach it after the relays replaced it. So it takes a new reservation, claim or import (S-17) only if
  a majority of its relays, asked within the last 20 s (`CONFIRMED`), named it for that actor's range. It asks all of them every 5 s,
  and has none at startup. A minority is not enough: relays cut off with the node still name it. The check runs right
  before the write. A refusal is `UNAVAILABLE`, which a host treats as a slot that did not answer: it needs the other
  two, and tries again. Appends, reads, heartbeats and a repeated claim go on without a confirmation, so awake actors do
  not notice.
  A relay outage of up to about 8 s goes unnoticed. **A cell without a relay majority for over 20 s takes no new
  claims**: actors that sleep there cannot wake until the relays are back. In a DC of three cells the other two slots
  still form a quorum; in a DC with one cell all three slots are in it, so no actor of that DC can wake (accepted
  2026-12-24).
- **Heal.** An actor with a record waits for a claim above its floor. The node therefore hints every repaired actor
  to its alarm scanner as due at 0, a time no alarm matches, also after a restart. A released actor, or one whose
  lease ended, is woken through the Gateway: its host claims it, which lifts the slot, finds nothing due and releases
  it when idle. A holder whose slot answers as repaired at or above its own epoch stops, so its next event claims
  above the floor. The heal is an ordinary claim, so `volume.tla` needs no new action.
- **Healing gate.** While a range holds a repaired actor, or is still marked repaired (an actor first written there
  would start repaired), its owner reports the range `healing` with its size. An owner that has not reported the
  range whole counts as healing too. The relay then starts no handoff of the range: no rebalance donor, drain,
  failure-domain move, excess-owner removal or lag relief (`StartHandoff` waits in `volume.tla`). Adding a missing
  owner is not gated, and a lost owner is released for replacement only while two other owners of each of its
  ranges are whole voters. Rivet's Depot does the same: a membership change waits until the learner is in sync for
  every volume. Without the gate a planned handoff moved another slot of the range before the heal, and the next loss
  of the receiving node left an actor one voter (#77 / B-58, soak seed 1); a marked range that held no actor yet
  reported nothing healing, so placement replaced another of its owners (sweep seed 133). Losing two voting copies
  before a heal still leaves the actor without a quorum, as Depot's lost in-sync histories do.
- **Readiness.** The node holds a range only once the copy is complete, and only for the assignment generation it
  copied for. It reports what it holds. A pushed set that no longer lists the range, or lists it for another
  generation, makes the node forget the copy, and a copy that saw such a set while it ran is not held. This makes the
  copy atomic in the sense of `handoff.tla`'s `Copy` and `Receive`. A set that drops a held range is applied only once
  the node's own directory view confirms the drop (`Confirms`): the view no longer lists the node there, and another
  owner is ready. Otherwise the set is refused and nothing is forgotten, so a relay that lost its view and pushes an
  empty set cannot send every owner to repair at once from no held copy (#77 / B-58). Until it holds a range, the node
  refuses every call for it.
- **A slot left behind.** A new writer keeps the log only from the flushed point of the slot it recovered from, so it
  cannot resend what S3 already holds. A voting slot whose log ends below that, such as one that copied a sealed
  owner's log while the holder kept committing on the other two, finds the gap when it applies the append. Before it
  answers, it reads the actor's meta from the range database and skips to it (`Store::skip`, `Skip` in the model): it
  drops its log and overlay there and keeps its vote, since it lost no promise. It then applies the append again, and
  the holder gets that answer. It skips only when S3's point is no newer than its promise and its range is not
  sealed. A slot behind entries that S3 does not hold yet answers `LOG_GAP` and stays behind until a flush reaches
  them.
  `tests/sim/tests/volume_cell.rs` runs this through the real relays and binaries: without it, the actor's next
  claim can never commit once another slot is wiped.
- **Merges.** A merge keeps the earlier entry's generation for every owner, so the publisher merges two `volume`
  ranges only when each owner has the same generation in both. Otherwise that owner would forget its copy of the
  later part, no longer trust it and repair it, as `repaired`, from its peers. Ranges whose generations
  differ stay apart. `handoff.tla` has splits but no merges.
- **Fresh or wiped.** Before it joins its cell, a node whose store has not decided reads its cell's `volume`
  directory. It is fresh if the directory lists it nowhere; otherwise its disk was lost, and it trusts no span.

`tests/sim/tests/volume_repair.rs` replays the four TLC counterexamples (`populating`, `unsealed`, `early`,
`self-epoch`) against the real services and repair, and checks that none loses an acknowledged commit. Its seeded
scenario wipes a slot and then hands its range off while a holder commits, and checks that the slot votes only once a
newer claim has committed.

## Checks run

On 2026-11-14 with TLC 2026.11.06 from `scripts/tla2tools.jar`, 2 workers and a 4 GB heap (`scripts/tlc.sh`):

| Config | Generated states | Distinct states | Depth | Time | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| `volume-base` | 309,236,801 | 73,871,268 | 49 | 1,591 s | Passed |
| `volume-handoff` | 223,648,667 | 54,367,452 | 42 | 1,258 s | Passed |
| `volume-topology` | 136,316,807 | 32,069,792 | 40 | 648 s | Passed |
| `volume-wipe` | 149,000,043 | 33,777,832 | 42 | 1,005 s | Passed |
| `volume-truncate` | 99,206,671 | 20,565,946 | 40 | 725 s | Passed |

All 10 volume bugs broke their invariants, and the other 50 still did (`scripts/tlc.sh bugs`, 2,231 s). Reservation
adds a step to every claim, so the passing configs have 11 to 21 times as many distinct states as in S-02
(`volume-base` had 3.5 million). Runs used 2 workers; an earlier S-02 run with 4 workers was interrupted when the machine went down.

On 2026-11-18, after `Skip` (S-06), with 3 workers and an 8 GB heap: `volume-truncate` passed 108,935,493 generated and
22,458,014 distinct states, depth 39 (486 s), and `learn`, `truncate`, `skip-keep` and `skip-any` broke their
invariants. Two earlier `Skip` rules failed `TruncatedInS3`. Without the promise check, a holder fenced by a newer one
appended over a skip to the newer holder's flush. Without the recovered-holder check, a holder fenced before it
recovered did the same. The model lets such a holder replicate, while the code's holder appends only once recovered.
The same day `volume-base`, `volume-handoff`, `volume-wipe` and `volume-topology` passed again with the distinct state
counts in the table, since `Skip` runs only in `volume-truncate`, and each of their bugs broke its invariants.

On 2026-11-16, after S-05 (#113) added `Learn`, `Truncate` and `TruncatedInS3`, every volume config was checked again
with 2 workers and a 4 GB heap. The four earlier configs found exactly the state counts above, since the new actions
run only in `volume-truncate`; all 12 volume bugs broke their invariants, including the new `learn` and `truncate`.

On 2026-12-23 (#243), with 4 workers and a 4 GB heap: `volume-kinds` passed 24,935,763 generated and 6,867,118 distinct
states, depth 38 (131 s). `any-kind`, `commit-kind` and `reserve-only` broke `KindKept`, and `reach` broke `NeverOther`.
With the check on claims only it passed too, with 7,461,118 distinct states. The other volume configs set `Others = {}`.
Every host is then outside `Others`, so `WrongKind` is false in every state and both guards are the ones from before:
their state spaces do not change.

On 2026-12-24, on GitHub's runners: `volume-topology` passed with the count above, and `volume-truncate` passed with
22,462,970 distinct states, depth 39, on `main` as well as with `Others` and `SlotLeases` (#217) added. Its bugs all broke
their invariants.

On 2026-12-24 (#259), on GitHub's runners: `volume-lease-handoff` passed with 14,609,944 distinct states, depth 42
(1251 s), and `volume-lease-handoff-small` with 409,809, depth 33. The bugs of both broke what they must. No holder stops
in the small one, so it checks no ordinary takeover and does not replace the full config. The full config first did not
finish in 5 h 50 min. Two changes made it about seven times smaller, with the same bounds, invariants and bugs:

- `a` and `b` are model values in its symmetry set. Only the first maintainer told them apart, so `Init` now allows
  either. That adds no reachable state, since either can open the maintainer at once. `volume-handoff` (54,367,452) and
  `volume-topology` (32,069,792) kept their distinct states; the depth of `volume-handoff` is now 41 instead of 42.
- With `SlotLeases`, values nothing reads again go back to their first value (`Stopped`, `Fence`, `Ready`). A new action
  that reads one of them must drop its reset. This also shrinks `volume-lease`, which had 16,370,092 before.

`SlotLeases` with `Change = "wipe"`, which is no committed config, first broke `NoLostAck`: `Grant` counted a repaired
slot towards the claim, which the code never does. With that corrected it passed with 158,111,180 distinct states, depth
43, before the two changes above.

On 2026-12-24 (#245), on GitHub's runners with 4 workers and a 10 GB heap, with the smaller lease states of #259.
`Unflushed` keeps the `volume-close-*` configs from flushing, as what S3 holds does not matter to a close:

| Config | Generated states | Distinct states | Depth | Time | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| `volume-close-handoff` | 212,793,178 | 32,118,243 | 42 | 1,292 s | Passed |
| `volume-close-wipe` | 92,158,401 | 16,709,711 | 42 | 755 s | Passed |
| `volume-delete-handoff` | 464,306,343 | 112,611,258 | 43 | 4,083 s | Passed |

Their bugs broke their invariants, and `reach` broke `NeverClosed` in both `volume-close-*` configs: a delete is
confirmed after the actor committed something. `pass` is constant without `Closes`, so the other configs keep their state
spaces.

On 2026-12-24 (#268), on GitHub's runners with 4 workers and an 11 GB heap, `volume-replace` passed: 26,240,849 generated
and 4,564,781 distinct states, depth 39, 6 minutes. Its bugs broke `NoLostAck` after 22 states, and `reach` broke
`NeverReplaced`. A first version that also kept the maintainer, `owed` and `copied` where nothing reads them again passed
too, with 378,692,650 generated and 54,280,872 distinct states, depth 40.

The bugs of `volume-replace-epochs` broke `NoLostAck` too, and its `reach` broke `NeverReplaced`. After #245 joined the
model, `volume-close-handoff` kept its count above. The full pass of `volume-replace-epochs`, that of
`volume-close-replace` with its bugs, and `volume-replace` on the joined model had not finished when this was written:
their results are in the text of [PR 283](https://github.com/felixrydberg/bedrock/pull/283).

## Cold tier: range databases (S-05, #113)

`volume.tla` keeps one S3 sequence per actor, with SlateDB fencing between maintainers. `volume_cold.tla` checks that
the range databases behind it keep that sequence across splits, merges and first-slot moves (statefull/v2.md §5 Cold
tier). It is a separate model because adding databases and catalogs to `volume.tla` would multiply a state space that
already takes about 25 minutes per config.

One actor sits in the middle of three hash points. Each cell's catalog names the database serving each point.

- **Maintainers** see their cell's directory and the actor's first cell, each possibly stale.
- **Open:** a span that the catalog serves with one database of exactly that span, not retired, is opened as writer.
  This fences any other writer.
- **Create:** any other span gets a new database in steps that interleave with everything else. The maintainer fences
  and marks retired every database serving part of the span, clones the new database from them, and replaces the
  catalog only if it is unchanged since it read it.
- **Flush:** writes any complete prefix of the slot's committed entries after its flushed point. Once the prefix is
  durable, the slots truncate only through that prefix. A database behind the slot first copies the actor from
  another cell's database that holds it that far. S-18's bounded flush path can leave the remaining committed tail
  for later batches; the model chooses the prefix nondeterministically, retaining whole-tail flushes too.

| Invariant | Meaning |
| --- | --- |
| `Consistent` | Every database holds the actor without gaps, up to its meta. |
| `S3Committed` | No database holds past the commit point. |
| `NoLostFlush` | Everything the slots dropped is in a database that a read finds through a catalog. |

Each guard has a bug that must break an invariant:

| Config | Bug | Breaks | What the bug does |
| --- | --- | --- | --- |
| `volume_cold-split` | `no-retire` | `NoLostFlush` | A clone does not fence its sources, so a stale maintainer flushes after the clone's snapshot. |
| `volume_cold-split` | `no-cas` | `NoLostFlush` | The catalog is replaced without the version check, so a concurrent clone's database is dropped after it was written. |
| `volume_cold-move` | `no-adopt` | `Consistent` | The new first cell flushes without copying the actor, leaving a gap. |
| Both cold configs | `prefix-truncate` | `NoLostFlush` | A partial flush tells slots to truncate the whole committed tail, dropping entries absent from every catalogued database. |

The model takes each clone source per point, so it does not check SlateDB's rule that a clone takes each source path
once. The unit tests cover that rule (the interior split and full merge in `crates/volume/tests/unit/cold.rs`). Relay
`Routes` access for sibling cells is an authorization rule and is not modeled.
An abstract sequence element is one complete committed entry: a prefix cannot
split its data and metadata. Concrete byte limits, encoded-entry accounting and
bounded request/adoption pages require Rust acceptance tests. Both committed
configurations retain their existing bounds and invariants.

### Checks run

Historical checks before S-18's nondeterministic-prefix change, on 2026-11-16 with
`scripts/tla2tools.jar`, 4 workers and a 4 GB heap:

| Config | Constants | Distinct states | Depth | Time | Result |
| --- | --- | ---: | ---: | ---: | --- |
| `volume_cold-split` | 2 maintainers in one cell, 3 directories, `MaxSeq` 2, `MaxGen` 2, `MaxEp` 2 | 23,844,105 | 38 | 785 s | Passed |
| `volume_cold-move` | 2 cells with one maintainer each, `MaxSeq` 2, `MaxGen` 2, `MaxEp` 2 | 322 | 14 | 1 s | Passed |

All three then-existing bugs broke their invariants (66,738, 12,287 and 314 distinct states).
Those results do not validate the changed model. Reproduce fresh checks with
`TLC_WORKERS=1 TLC_HEAP=4g scripts/tlc.sh volume_cold-split` and
`TLC_WORKERS=1 TLC_HEAP=4g scripts/tlc.sh volume_cold-move`; each checks its original
bugs and the new prefix-truncation bug.

Fresh S-18 review checks on 2026-11-24 used one worker and a 4 GiB heap. The
unchanged full `volume_cold-move` configuration passed 400 states at depth 15;
its adoption and prefix-truncation bugs both broke the named invariants. A
separate temporary split config retained both maintainers and `MaxSeq=2`, with
`MaxGen=1` and `MaxEp=1`: it passed 174,573 states at depth 20 in 15 seconds.
All three split bugs (`no-retire`, `no-cas`, `prefix-truncate`) were checked at
the original full split bounds and broke `NoLostFlush`. The full split base
configuration was not rerun; its committed bounds remain unchanged.
