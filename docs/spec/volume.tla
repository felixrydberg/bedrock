------------------------------ MODULE volume ------------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
\* S-02 (#110), S-02b (#131): one actor's quorum log on bedrock-volume (statefull/v2.md §5).
\* Holders (Compute hosts) reserve an epoch at a quorum, claim with it and append; slots promise,
\* fsync and learn the commit point; a maintainer flushes to S3. a, b and c are the actor's three
\* slots and d is the node a change brings in. Change picks the one change that moves votes in a
\* run (one config each, or "none"):
\*   "handoff"  : the range at slot c moves to d in c's cell (c seals, d copies from c, then votes);
\*   "wipe"     : c loses its data, copies from both peers, then stays repaired (no vote) until a
\*                claim above the highest reservation it copied has committed. A copy that brought
\*                nothing (no reservation, promise, log or tombstone) votes at once: no peer saw the
\*                actor, so the lost copy held no promise a quorum could still complete (#77 / B-58), once
\*                the copy waited out the attempts in flight at the loss (Copy);
\*                otherwise an actor no claim touches after two repairs never gets a quorum again;
\*   "rewipe"   : as "wipe", and then b may lose its data too and copy from a and the repaired c: a
\*                copy from a repaired slot takes only its reservation and promise epoch, as a floor
\*                that keeps the actor repaired (the code's placeholder record);
\*   "replace"  : the relays give the range at c to d while c, cut off from them, goes on answering its
\*                holders (#268): d copies from a and b, as after a wipe, once c takes no more claims;
\*   "topology" : the slot set {a, b, c} becomes {a, b, d} through a joint version;
\*   "truncate" : no change of votes; every slot tracks its commit point, refuses appends under
\*                backpressure while still learning the commit point, and truncates what S3 holds
\*                (S-05, #113); a slot behind S3 skips to it (S-06, #114).
\* Deletes (S-05b, #137) adds deletion, in its own configs so the others keep their state spaces: a
\* holder commits a DELETE entry, after which no claim serves the actor. A slot that learns the DELETE
\* committed keeps only a tombstone (gone): it drops its log and refuses reservations, claims and
\* appends. A claimant that recovers a DELETE never serves and may only commit DELETE again. Repair
\* and handoff copy the tombstone; a wipe loses it. The grace period and the purge of the actor's
\* keys from S3 after it are not modeled: tombstones stay, so no claim reads S3 again.
\* Others (#243) names the hosts that call the actor as another kind; empty except in volume-kinds, so
\* the other configs keep their state spaces. A slot whose log holds an entry refuses reservations and
\* claims of another kind than its writer's. The kind needs no variable: each append stores its
\* holder's kind with the log.
\* SlotLeases (#217) lets a lease end at one slot while its holder still serves on the others (Lapse,
\* Prove); TRUE only in the volume-lease and volume-replace configs, so the other configs keep their state spaces and the coarser Live.
\* Closes (#245) lets the actor's Durable Object namespace be deleted while the actor is used, only in volume-close-*.
\* A mark at every owner of the range makes its slot refuse everything, as a tombstone does (gone).
\* Messages are abstract. A grant the holder has received stays counted after the slot that sent
\* it changes; a fenced holder's appends still arrive. A commit is acknowledged in the step whose
\* fsync completes its quorum.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
CONSTANTS Hosts, NoHost, Others, SlotLeases, MaxEpoch, MaxLen, Change, Deletes, Closes, Bug
VARIABLES promise, log, st, sv, copied, reserved, fl, gone, \* slots
          phase, epoch, hv, granted, hlog, ackd, \* holders
          acked, cp, s3, maint, tv, jointDone, owed,
          pass \* the namespace's delete: constant without Closes
\* fl: how far a slot truncated its log after a flush; cp: the commit point a slot knows (only the
\* maintainers track it outside "truncate", which keeps the other configs' state spaces); owed: the
\* claim attempts, <<holder, epoch>>, still reserving or claiming when a slot lost its data.
slots == <<promise, log, st, sv, copied, reserved, fl, gone>>
holders == <<phase, epoch, hv, granted, hlog, ackd>>
vars == <<slots, holders, acked, cp, s3, maint, tv, jointDone, owed, pass>>

\* The slots at a and b, which no change but "rewipe" tells apart. A config may make them model values and add
\* SlotPerms to its symmetry.
a == "a"
b == "b"
Nodes == {a, b, "c", "d"}
\* Two slots that can both believe they are the maintainer; they track the commit point.
Maintainers == {a, b}
None == [e |-> 0, h |-> NoHost]
Ballot(h) == [e |-> epoch[h], h |-> h]
\* A log entry: the holder's ballot, and whether it is a DELETE.
Entry(h, d) == [e |-> epoch[h], h |-> h, d |-> d]
HasDel(L) == \E i \in DOMAIN L : L[i].d
\* Slot positions: in a handoff or a wipe, d (or the repaired c) takes c's place.
Pos(n) == CASE n = a -> 1 [] n = b -> 2 [] n = "c" -> 3
                [] n = "d" -> IF Change = "topology" THEN 4 ELSE 3
\* Version 1 is the old slot set, 2 the joint transition, 3 the new set.
Configs(v) == CASE v = 1 -> {{1, 2, 3}}
                [] v = 2 -> IF Bug = "new-only" THEN {{1, 2, 4}} ELSE {{1, 2, 3}, {1, 2, 4}}
                [] v = 3 -> {{1, 2, 4}}
Quorum(v, Q) == \A S \in Configs(v) : Cardinality({Pos(n) : n \in Q} \cap S) >= 2
\* A leaving owner votes until it seals; a populating or repaired slot never votes.
\* A stale one, whose relays have not confirmed its range for too long, still takes its holder's appends.
Voting(n) == \/ st[n] \in {"vote", "leave", "stale"} \/ (Bug = "populating" /\ st[n] = "pop")
             \/ (Bug = "early" /\ st[n] = "repaired")
\* A repaired slot still takes claims and appends, without counting towards a quorum. A tombstoned
\* slot takes nothing; bug "undelete" lets it grant claims as a blank slot.
Takes(n) == (Voting(n) \/ st[n] = "repaired") /\ ~gone[n]
TakesClaim(n) == st[n] # "stale" /\ IF Bug = "undelete" THEN Voting(n) \/ st[n] = "repaired" ELSE Takes(n)
\* Most advanced log: highest last-entry epoch, then highest sequence.
LastE(L) == IF L = <<>> THEN 0 ELSE L[Len(L)].e
Adv(L, M) == LastE(L) > LastE(M) \/ (LastE(L) = LastE(M) /\ Len(L) > Len(M))
\* Whether h calls the actor as another kind than slot n stores. Bug "any-kind" never looks; bug "commit-kind" only
\* once the slot knows a commit, which a quorum can hold before any slot learns it.
WrongKind(n, h) == /\ log[n] # <<>> /\ Bug # "any-kind" /\ (Bug = "commit-kind" => cp[n] > 0)
                   /\ (log[n][Len(log[n])].h \in Others) # (h \in Others)
\* The lease, under bounded clock drift: a holder self-fences before any slot sees its lease
\* expire, so a slot sees a live lease exactly while its promised holder still runs the actor. The
\* code tracks it from above: host heartbeats, until the host reports the claim ended (volume.md).
Live(h) == h # NoHost /\ phase[h] \in {"recover", "claimed", "open", "deleting"}
\* With SlotLeases, a live holder's granted set is the slots it counts: those whose heartbeats hold its
\* lease. It stops counting a slot before the lease ends there, so slot n may then promise another.
Lapsed(n) == SlotLeases /\ promise[n].h # NoHost /\ n \notin granted[promise[n].h]
\* A moved range (#259): c answers its holder's heartbeats after its range moved to d, so the holder may
\* count c a little longer. d takes no other claim until it cannot. Bug "moved-lease" does not wait.
Moved(n) == LET h == promise[n].h IN
            /\ SlotLeases /\ Change = "handoff" /\ Bug # "moved-lease" /\ n = "d" /\ h # NoHost
            /\ Live(h) \/ phase[h] = "claiming"
            /\ "c" \in granted[h]
\* With SlotLeases, what nothing reads again goes back to its first value, which only merges states: the slots a
\* stopped holder counted, a fenced holder's acknowledgements, and the log and reservation of an owner that gave
\* its range up (the new owner copied both after the seal).
Stopped(h) == IF SlotLeases THEN [granted EXCEPT ![h] = {}] ELSE granted
\* What a populating node copies from before it is ready.
Sources(n) == CASE Change = "handoff" -> {"c"}
                [] Change = "rewipe" -> {a, b, "c"} \ {n}
                [] OTHER -> {a, b}
Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y
\* The holder's commit point: its last entry of its own epoch acknowledged at a quorum. Earlier
\* entries commit only through it (Raft's Figure 8 rule).
CommitPoint(h, acks) ==
    LET ok(i) == /\ Quorum(hv[h], {n \in Nodes : acks[n] >= i})
                 /\ hlog[h][i].e = epoch[h] \/ Bug = "previous"
        C == {i \in 1..Len(hlog[h]) : ok(i)}
    IN IF C = {} THEN 0 ELSE CHOOSE i \in C : \A j \in C : j <= i
Committed(h) == {<<j, hlog[h][j]>> : j \in 1..CommitPoint(h, ackd[h])}
\* How far two logs agree from the start.
Matched(L, M) == LET C == {i \in 0..Min(Len(L), Len(M)) : \A j \in 1..i : L[j] = M[j]}
                 IN CHOOSE i \in C : \A k \in C : k <= i
\* Whether slot n tracks its commit point.
Tracks(n) == n \in Maintainers \/ Change = "truncate"

Init == /\ promise = [n \in Nodes |-> None] /\ log = [n \in Nodes |-> <<>>]
        /\ sv = [n \in Nodes |-> 1] /\ copied = [n \in Nodes |-> {}] /\ reserved = [n \in Nodes |-> 0]
        /\ fl = [n \in Nodes |-> 0] /\ gone = [n \in Nodes |-> FALSE]
        /\ st = [n \in Nodes |-> IF n = "d" THEN "off" ELSE "vote"]
        /\ phase = [h \in Hosts |-> "idle"] /\ epoch = [h \in Hosts |-> 0] /\ hv = [h \in Hosts |-> 1]
        /\ granted = [h \in Hosts |-> {}] /\ hlog = [h \in Hosts |-> <<>>]
        /\ ackd = [h \in Hosts |-> [n \in Nodes |-> 0]]
        /\ acked = {} /\ cp = [n \in Nodes |-> 0] /\ s3 = <<>>
        /\ maint \in IF Change = "replace" THEN {NoHost} ELSE Maintainers
        /\ tv = 1 /\ jointDone = FALSE /\ owed = [n \in Nodes |-> {}]
        /\ pass = [at |-> "none", todo |-> {}, new |-> FALSE]

\* ---- Holder ----
\* Reserve(actor, host, epoch = highest seen + 1) at every slot, at the topology version the host
\* read; the claim at that epoch follows once a quorum has reserved it. A claimant with an older view
\* is the same reservation started earlier, its replies delayed. Bug "self-epoch" claims at once.
Start(h) == LET seen == {promise[n].e : n \in Nodes} \cup {reserved[n] : n \in Nodes} \cup {epoch[h]}
                e == 1 + CHOOSE x \in seen : \A y \in seen : y <= x IN
            /\ phase[h] \in {"idle", "fenced", "released"} /\ e <= MaxEpoch
            /\ phase' = [phase EXCEPT ![h] = IF Bug = "self-epoch" THEN "claiming" ELSE "reserving"]
            /\ epoch' = [epoch EXCEPT ![h] = e]
            /\ hv' = [hv EXCEPT ![h] = tv] /\ hlog' = [hlog EXCEPT ![h] = <<>>]
            /\ ackd' = [ackd EXCEPT ![h] = [n \in Nodes |-> 0]] /\ granted' = [granted EXCEPT ![h] = {}]
            /\ UNCHANGED <<owed, slots, acked, cp, s3, maint, tv, jointDone>>
\* A voting slot reserves an epoch above its highest reservation and fsyncs it, so no two holders
\* reserve one epoch at a quorum. The holder collects the reservations in granted.
Reserve(n, h) == /\ phase[h] = "reserving" /\ Voting(n) /\ st[n] # "stale" /\ ~gone[n]
                 /\ epoch[h] > reserved[n] /\ hv[h] >= sv[n] /\ ~WrongKind(n, h)
                 /\ reserved' = [reserved EXCEPT ![n] = epoch[h]] /\ sv' = [sv EXCEPT ![n] = hv[h]]
                 /\ granted' = [granted EXCEPT ![h] = @ \cup {n}]
                 /\ UNCHANGED <<owed, promise, log, st, copied, fl, gone, phase, epoch, hv, hlog, ackd,
                                acked, cp, s3, maint, tv, jointDone>>
Reserved(h) == /\ phase[h] = "reserving" /\ Quorum(hv[h], granted[h])
               /\ phase' = [phase EXCEPT ![h] = "claiming"] /\ granted' = [granted EXCEPT ![h] = {}]
               /\ UNCHANGED <<owed, slots, epoch, hv, hlog, ackd, acked, cp, s3, maint, tv, jointDone>>
\* A slot accepts a claim above its promise, at its version or newer, unless another holder's
\* lease is live there. A quorum may have reserved the epoch before the actor's first entry, so the
\* claim checks the kind again (bug "reserve-only" does not). While the claim is open, the holder keeps
\* the most advanced log it was sent.
\* A late acceptance only moves the promise, so that slot can take the holder's appends. A repaired slot's
\* acceptance never counts towards the claim, so with SlotLeases it is counted later (Prove).
Grant(n, h) == /\ phase[h] \notin {"idle", "reserving", "fenced"} /\ TakesClaim(n)
               /\ epoch[h] > promise[n].e /\ hv[h] >= sv[n] /\ (Bug = "reserve-only" \/ ~WrongKind(n, h))
               /\ promise[n].h = h \/ (~Moved(n) /\ (~Live(promise[n].h) \/ Lapsed(n)))
               /\ promise' = [promise EXCEPT ![n] = Ballot(h)] /\ sv' = [sv EXCEPT ![n] = hv[h]]
               /\ IF phase[h] = "claiming" /\ Voting(n)
                  THEN /\ granted' = [granted EXCEPT ![h] = @ \cup {n}]
                       /\ hlog' = [hlog EXCEPT ![h] =
                              IF Bug = "appoint" \/ Adv(log[n], hlog[h]) THEN log[n] ELSE @]
                  ELSE /\ granted' = IF SlotLeases /\ Live(h) THEN [granted EXCEPT ![h] = @ \cup {n}] ELSE granted
                       /\ UNCHANGED hlog
               /\ UNCHANGED <<owed, log, st, copied, reserved, fl, gone, phase, epoch, hv, ackd, acked, cp, s3, maint, tv, jointDone>>
\* Acceptances at a quorum of every config of the version: the recovered log is fixed.
Recover(h) == /\ phase[h] = "claiming" /\ Quorum(hv[h], granted[h])
              /\ phase' = [phase EXCEPT ![h] = "recover"]
              /\ granted' = [granted EXCEPT ![h] = IF SlotLeases THEN {n \in @ : promise[n] = Ballot(h)} ELSE {}]
              /\ UNCHANGED <<owed, slots, epoch, hv, hlog, ackd, acked, cp, s3, maint, tv, jointDone>>
\* No heartbeat of h reached slot n for long enough that its lease may end there: h stops counting n
\* first. With fewer than two slots left it would fence instead (Fence).
Lapse(n, h) == /\ SlotLeases /\ Live(h) /\ n \in granted[h] /\ Quorum(hv[h], granted[h] \ {n})
               /\ granted' = [granted EXCEPT ![h] = @ \ {n}]
               /\ UNCHANGED <<owed, slots, phase, epoch, hv, hlog, ackd, acked, cp, s3, maint, tv, jointDone>>
\* Heartbeats reach n again, and n answers a claim sent since that it promises h's epoch: h counts it
\* again. Bug "sticky-lease" counts a slot that promised it once, whatever it promised since; so does a
\* proof sent before the heartbeats were back. Bug "unpromised-lease" counts one that never promised. An
\* owner that gave its range up proves nothing: bug "gone-proof" lets it answer from the promise it kept.
Prove(n, h) == /\ SlotLeases /\ Live(h) /\ n \notin granted[h] /\ (Takes(n) \/ (Bug = "gone-proof" /\ n = "c"))
               /\ \/ promise[n] = Ballot(h)
                  \/ Bug = "sticky-lease" /\ ackd[h][n] > 0
                  \/ Bug = "unpromised-lease" /\ ackd[h][n] = 0
               /\ granted' = [granted EXCEPT ![h] = @ \cup {n}]
               /\ UNCHANGED <<owed, slots, phase, epoch, hv, hlog, ackd, acked, cp, s3, maint, tv, jointDone>>
\* After the tail copy (Replicate) the holder appends a no-op at its epoch; once that commits the
\* actor is open and appends commits. Release is a last entry, after which no lease is live.
\* DELETE (d) is a last entry too, as the claim's first entry or from an open holder; a claimant
\* whose recovered log holds one may only write DELETE again, and never opens.
Write(h, d) == /\ phase[h] \in {"recover", "open"} /\ Len(hlog[h]) < MaxLen
               /\ (d => Deletes) /\ (HasDel(hlog[h]) => d)
               /\ hlog' = [hlog EXCEPT ![h] = Append(@, Entry(h, d))]
               /\ phase' = [phase EXCEPT ![h] = IF d THEN "deleting" ELSE IF @ = "recover" THEN "claimed" ELSE @]
               /\ UNCHANGED <<owed, slots, epoch, hv, granted, ackd, acked, cp, s3, maint, tv, jointDone>>
Release(h) == /\ phase[h] = "open" /\ Len(hlog[h]) < MaxLen
              /\ hlog' = [hlog EXCEPT ![h] = Append(@, Entry(h, FALSE))]
              /\ phase' = [phase EXCEPT ![h] = "released"] /\ granted' = Stopped(h)
              /\ UNCHANGED <<owed, slots, epoch, hv, ackd, acked, cp, s3, maint, tv, jointDone>>
\* Self-fence (fewer than two heartbeats acknowledged within 4 s, or fewer than two slots that can still
\* count towards a quorum of its epoch) or a crash.
Fence(h) == /\ phase[h] \in {"reserving", "claiming", "recover", "claimed", "open", "deleting"}
            /\ phase' = [phase EXCEPT ![h] = "fenced"] /\ granted' = Stopped(h)
            /\ ackd' = IF SlotLeases THEN [ackd EXCEPT ![h] = [n \in Nodes |-> 0]] ELSE ackd
            /\ UNCHANGED <<owed, slots, epoch, hv, hlog, acked, cp, s3, maint, tv, jointDone>>

\* ---- Slot ----
\* An append (or the recovery tail copy) at the slot's promise: the slot takes the holder's log,
\* truncating an old epoch's uncommitted tail, fsyncs and acknowledges. The holder commits what
\* that completes, and the slot learns the commit point announced with the append. A repaired
\* slot's acknowledgement counts for nothing; it votes again once it learns that a claim above the
\* highest reservation it copied has committed. A slot that learns a DELETE committed keeps only
\* its tombstone.
Replicate(n, h) ==
    LET fenced == phase[h] = "fenced"
        acks == IF fenced \/ ~Voting(n) THEN ackd[h] ELSE [ackd[h] EXCEPT ![n] = Len(hlog[h])]
        point == IF fenced THEN 0 ELSE CommitPoint(h, acks)
        tomb == HasDel(SubSeq(hlog[h], 1, point))
    IN /\ phase[h] \notin {"idle", "reserving", "claiming"} /\ Takes(n)
       /\ promise[n] = Ballot(h) /\ hv[h] >= sv[n]
       /\ log[n] # hlog[h] \/ acks # ackd[h] \/ (st[n] = "repaired" /\ epoch[h] > reserved[n] /\ point > 0)
       /\ log' = [log EXCEPT ![n] = IF tomb THEN <<>> ELSE hlog[h]] /\ sv' = [sv EXCEPT ![n] = hv[h]]
       /\ gone' = [gone EXCEPT ![n] = @ \/ tomb] /\ fl' = [fl EXCEPT ![n] = IF tomb THEN 0 ELSE @]
       /\ ackd' = [ackd EXCEPT ![h] = acks]
       /\ st' = IF st[n] = "repaired" /\ epoch[h] > reserved[n] /\ point > 0
                THEN [st EXCEPT ![n] = "vote"] ELSE st
       /\ acked' = acked \cup {<<j, hlog[h][j], Ballot(h)>> :
                                 j \in {i \in 1..point : ~\E x \in acked : x[1] = i /\ x[2] = hlog[h][i]}}
       /\ phase' = [phase EXCEPT ![h] = IF @ = "claimed" /\ point = Len(hlog[h]) THEN "open"
                                       ELSE IF @ = "deleting" /\ point = Len(hlog[h]) THEN "released" ELSE @]
       /\ cp' = IF Tracks(n) /\ point > cp[n] THEN [cp EXCEPT ![n] = point] ELSE cp
       /\ jointDone' = (jointDone \/ (hv[h] = 2 /\ point > 0))
       /\ UNCHANGED <<owed, promise, copied, reserved, epoch, hv, granted, hlog, s3, maint, tv>>

\* Backpressure (S-05): a slot holding too much unflushed log refuses an append and writes nothing,
\* as a lost message would. It still learns the announced commit point for the part of its log that
\* matches the holder's, or it could never truncate. Bug "learn" skips the match. A slot that learns
\* a DELETE committed keeps only its tombstone.
Learn(n, h) ==
    LET k == Min(CommitPoint(h, ackd[h]),
                 IF Bug = "learn" THEN Len(log[n]) ELSE Matched(log[n], hlog[h]))
        tomb == HasDel(SubSeq(log[n], 1, k))
    IN /\ Change = "truncate"
       /\ phase[h] \notin {"idle", "reserving", "claiming", "fenced"} /\ Takes(n)
       /\ promise[n] = Ballot(h) /\ hv[h] >= sv[n]
       /\ k > cp[n] /\ cp' = [cp EXCEPT ![n] = k]
       /\ log' = [log EXCEPT ![n] = IF tomb THEN <<>> ELSE @]
       /\ gone' = [gone EXCEPT ![n] = @ \/ tomb] /\ fl' = [fl EXCEPT ![n] = IF tomb THEN 0 ELSE @]
       /\ UNCHANGED <<owed, promise, st, sv, copied, reserved, holders, acked, s3, maint, tv, jointDone>>

\* After a flush the maintainer asks the slots to truncate through what S3 holds; a slot drops only
\* what it knows is committed. Bug "truncate" drops through S3's length regardless.
Truncate(n) ==
    LET t == IF Bug = "truncate" THEN Len(s3) ELSE Min(Len(s3), cp[n])
    IN /\ Change = "truncate" /\ Takes(n) /\ t > fl[n]
       /\ fl' = [fl EXCEPT ![n] = t]
       /\ UNCHANGED <<owed, promise, log, st, sv, copied, reserved, gone, holders, acked, cp, s3, maint, tv, jointDone>>

\* ---- Maintainer ----
\* SlateDB writer fencing: opening the database fences the other maintainer. "replace" leaves the maintainer out:
\* nothing there reads S3, and either of a and b can always open and flush, so FlushCommitted says the same in fewer states.
OpenMaint(n) == /\ Change # "replace" /\ Voting(n) /\ maint # n /\ maint' = n
                /\ UNCHANGED <<owed, slots, holders, acked, cp, s3, tv, jointDone>>
\* One atomic batch through S, at most the announced commit point.
Flush(n) == /\ maint = n /\ Voting(n)
            /\ \E k \in Len(s3) + 1..(IF Bug = "flush" THEN Len(log[n]) ELSE Min(cp[n], Len(log[n]))) :
                 s3' = s3 \o SubSeq(log[n], Len(s3) + 1, k)
            /\ UNCHANGED <<owed, slots, holders, acked, cp, maint, tv, jointDone>>

\* ---- Changes that move votes ----
\* Handoff: c becomes the leaving owner and d the populating one.
\* No planned move starts while a slot is repaired: its owner reports the range healing and the
\* relay takes no donor from it (#77 / B-58, Rivet Depot's learner gate).
StartHandoff == /\ Change = "handoff" /\ st["d"] = "off" /\ st["c"] = "vote"
                /\ \A n \in Nodes : st[n] # "repaired"
                /\ st' = [st EXCEPT !["c"] = "leave", !["d"] = "pop"]
                /\ UNCHANGED <<owed, promise, log, sv, copied, reserved, fl, gone, holders, acked, cp, s3, maint, tv, jointDone>>
\* The leaving owner seals: from now on it refuses claims and appends.
Seal == /\ st["c"] = "leave" /\ st' = [st EXCEPT !["c"] = "seal"]
        /\ UNCHANGED <<owed, promise, log, sv, copied, reserved, fl, gone, holders, acked, cp, s3, maint, tv, jointDone>>
\* The claim attempts that a wait before a copy sits out (Held).
Attempts == {<<h, epoch[h]>> : h \in {x \in Hosts : phase[x] \in {"reserving", "claiming"}}}
\* The relays replace the owner of c, which they cannot reach, with d. c does not hear of it: holders with the old
\* routes still use it, and those with the new ones use d. A holder here may mix the two, which only adds behaviours,
\* since both take one position in a quorum. c gets no more confirmations, so a bounded time later it takes no new
\* reservation or claim ("stale"), and d copies later still: it sits out that time and then the attempts in flight
\* (`repair.rs` HOLD). This is the step in which c stops. That loses nothing: d does nothing between the replacement
\* and c's stop, and a c that stops early is one that no claim reaches. Bug "unconfirmed": c never stops, and d waits
\* only for the attempts in flight at the replacement. Bug "early-copy": c stops, but d does not wait for it (Expire).
Replace == /\ Change = "replace" /\ st["d"] = "off" /\ owed' = [owed EXCEPT !["d"] = Attempts]
           /\ st' = [st EXCEPT !["d"] = "pop", !["c"] = IF Bug \in {"unconfirmed", "early-copy"} THEN @ ELSE "stale"]
           /\ UNCHANGED <<promise, log, sv, copied, reserved, fl, gone, holders, acked, cp, s3, maint, tv, jointDone>>
Expire == /\ Bug = "early-copy" /\ st["d"] # "off" /\ st["c"] = "vote" /\ st' = [st EXCEPT !["c"] = "stale"]
          /\ UNCHANGED <<owed, promise, log, sv, copied, reserved, fl, gone, holders, acked, cp, s3, maint, tv, jointDone>>
\* The slot loses its data (crash or wipe), reservations and tombstone included, and comes back
\* populating. Each slot loses its data at most once, and one at a time. Relays replacing an owner
\* that left membership is this step too: they replace one at a time, none while the actor's range copies or
\* heals (#77 / B-58), which only removes behaviours; "rewipe" checks a disk lost meanwhile.
Wipe(n) == /\ \/ Change = "wipe" /\ n = "c"
              \/ Change = "rewipe" /\ n \in {b, "c"} /\ \A m \in Nodes : st[m] # "pop"
           /\ st[n] = "vote" /\ copied[n] = {}
           /\ st' = [st EXCEPT ![n] = "pop"] /\ promise' = [promise EXCEPT ![n] = None]
           /\ log' = [log EXCEPT ![n] = <<>>] /\ reserved' = [reserved EXCEPT ![n] = 0]
           /\ fl' = [fl EXCEPT ![n] = 0] /\ cp' = [cp EXCEPT ![n] = 0] /\ gone' = [gone EXCEPT ![n] = FALSE]
           /\ owed' = [owed EXCEPT ![n] = Attempts]
           /\ UNCHANGED <<sv, copied, holders, acked, s3, maint, tv, jointDone>>
\* A slot whose log ends below what S3 holds (S-06, #114): a holder that recovered from a slot that
\* truncated cannot resend what S3 has, and that slot keeps its vote, so it takes S3's state as its
\* log through the flush and its commit point. S3 holds only committed entries, so whatever the slot
\* had there is either the same or could never commit. The slot skips on an append from its promised
\* holder, which appends only once it has recovered, and only to an S3 point no newer than that
\* promise: the holder's recovered log then holds it, so its appends continue S3's state. A late
\* append of a holder fenced after it wrote at its epoch also counts; one fenced before it recovered
\* never appends in the code. A holder a newer one fenced may lack the S3 point (bug "skip-any").
\* Bug "skip-keep" keeps the slot's own prefix and only appends S3's tail.
Skip(n) == /\ Change = "truncate" /\ Takes(n) /\ Len(log[n]) < Len(s3)
           /\ \E h \in Hosts : /\ promise[n] = Ballot(h)
                              /\ \/ phase[h] \in {"recover", "claimed", "open", "deleting", "released"}
                                 \/ phase[h] = "fenced" /\ \E i \in DOMAIN hlog[h] :
                                        hlog[h][i].e = epoch[h] /\ hlog[h][i].h = h
           /\ LastE(s3) <= promise[n].e \/ Bug = "skip-any"
           /\ log' = [log EXCEPT ![n] = IF Bug = "skip-keep" THEN @ \o SubSeq(s3, Len(@) + 1, Len(s3))
                                         ELSE s3]
           /\ fl' = [fl EXCEPT ![n] = Len(s3)]
           /\ cp' = [cp EXCEPT ![n] = IF Len(s3) > @ THEN Len(s3) ELSE @]
           /\ UNCHANGED <<owed, promise, st, sv, copied, reserved, gone, holders, acked, s3, maint, tv, jointDone>>
\* A populating node copies the claim and log of one source: the sealed leaving owner, or a
\* voting peer. It keeps the higher promise and reservation, and the more advanced log. A tombstone
\* is copied too, and leaves no log. In "rewipe" a repaired source is no voting peer: the copy takes
\* only its reservation and promise epoch as a floor, which keeps the actor repaired. A wiped slot
\* copies only once every claim attempt that was reserving or claiming when it lost its data has
\* moved on (the code waits out the longest attempt, `repair.rs` HOLD): a grant the lost copy gave
\* that attempt is then at a peer too, or the attempt never completes a quorum (#77 / B-58). Bug
\* "unheld" copies at once, and two losses then let two holders claim one epoch. The hold rests on a
\* time bound, so bugs "self-epoch" and "blank-reserved" copy at once too: each checks that its own
\* defence still holds where that bound fails.
Held(n) == \A o \in owed[n] : phase[o[1]] \notin {"reserving", "claiming"} \/ epoch[o[1]] # o[2]
Copy(n, m) == /\ st[n] = "pop" /\ m \in Sources(n) \ copied[n]
              /\ Held(n) \/ Bug \in {"unheld", "self-epoch", "blank-reserved"}
              /\ CASE Change = "handoff" -> st[m] = "seal" \/ (Bug = "unsealed" /\ st[m] = "leave")
                   [] Change = "rewipe" -> Takes(m)
                   [] OTHER -> Voting(m)
              /\ IF Voting(m) \/ Change = "handoff"
                 THEN /\ promise' = [promise EXCEPT ![n] = IF promise[m].e > @.e THEN promise[m] ELSE @]
                      /\ gone' = [gone EXCEPT ![n] = @ \/ (gone[m] /\ Bug # "close-copy")]
                      /\ log' = [log EXCEPT ![n] = IF gone'[n] THEN <<>> ELSE IF Adv(log[m], @) THEN log[m] ELSE @]
                      /\ reserved' = [reserved EXCEPT ![n] = Max(@, reserved[m])]
                 ELSE /\ reserved' = [reserved EXCEPT ![n] = Max(@, Max(reserved[m], promise[m].e))]
                      /\ UNCHANGED <<promise, gone, log>>
              /\ copied' = [copied EXCEPT ![n] = @ \cup {m}]
              \* Held stays true from here on, so nothing reads this again ("replace" only, for a smaller state space).
              /\ owed' = IF Change = "replace" THEN [owed EXCEPT ![n] = {}] ELSE owed
              /\ UNCHANGED <<st, sv, fl, holders, acked, cp, s3, maint, tv, jointDone>>
\* The node reports ready after copying from every source, and its relay checks the report
\* (the B-21 change for volume ranges). In a handoff the leaving owner then drops the range and the
\* new owner votes: the sealed source gave no promise or reservation after the copy. A repaired
\* slot waits (see Replicate), unless its copy is blank. Bug "blank-reserved" calls a copy blank
\* whatever reservation it brought; bug "unblank" keeps every repaired slot waiting, as before #77.
Blank(n) == /\ Bug # "unblank"
            /\ reserved[n] = 0 \/ Bug = "blank-reserved"
            /\ promise[n] = None /\ log[n] = <<>> /\ ~gone[n]
Ready(n) == /\ st[n] = "pop" /\ copied[n] = Sources(n)
            /\ st' = IF Change = "handoff" THEN [st EXCEPT ![n] = "vote", !["c"] = "off"]
                     ELSE [st EXCEPT ![n] = IF Blank(n) THEN "vote" ELSE "repaired"]
            /\ log' = IF SlotLeases /\ Change = "handoff" THEN [log EXCEPT !["c"] = <<>>] ELSE log
            /\ reserved' = IF SlotLeases /\ Change = "handoff" THEN [reserved EXCEPT !["c"] = 0] ELSE reserved
            /\ copied' = IF Change = "replace" THEN [copied EXCEPT ![n] = {}] ELSE copied
            /\ UNCHANGED <<owed, promise, sv, fl, gone, holders, acked, cp, s3, maint, tv, jointDone>>
\* Topology: the version moves to the joint sets, then to the new set once an entry has committed
\* under joint majorities. A slot learns a newer version from a claim or append and then refuses
\* older ones. Reading it from the topology record sooner only adds refusals, which a lost message
\* already covers.
Begin == /\ Change = "topology" /\ tv = 1 /\ tv' = 2 /\ st' = [st EXCEPT !["d"] = "vote"]
         /\ UNCHANGED <<owed, promise, log, sv, copied, reserved, fl, gone, holders, acked, cp, s3, maint, jointDone>>
End == /\ tv = 2 /\ jointDone /\ tv' = 3
       /\ UNCHANGED <<owed, slots, holders, acked, cp, s3, maint, jointDone>>

\* ---- Deleting the actor's namespace (#245) ----
\* The delete runs in passes. A pass reads the directory and sends the mark to every node it lists for the
\* range, whatever its state (the leaving, the populating and the wiped one too). A marked slot drops its log
\* and takes nothing from then on, although no DELETE is in any log. The copy of a range carries the mark.
\* A node may finish its copy before its source has the mark and appear after the directory was read, so
\* passes repeat until one finds every node marked. Bug "close-once" confirms after the first pass.
\* Between passes the delete waits out one lease. By then a holder has heard from a marked node, which
\* stops it (Fence), or heard nothing for so long that it stopped counting the node (Lapse, Fence): lost and
\* late heartbeat replies are the runs in which it still counts one. Bug "close-early" does not wait.
Waited == \A h \in Hosts : Live(h) => \A n \in granted[h] : ~gone[n]
\* A replaced owner ("stale") is not in the directory any more, so no pass reaches it. A pass that cannot reach an owner
\* fails, and the next one waits out a lease too (GiveUp, "replace" only: elsewhere every listed owner answers in time).
StartPass == /\ Closes /\ pass.at \in {"none", "wait"}
             /\ pass.at = "wait" => Waited \/ Bug = "close-early"
             /\ pass' = [at |-> "marking", todo |-> {n \in Nodes : st[n] \notin {"off", "stale"}}, new |-> FALSE]
             /\ UNCHANGED <<owed, slots, holders, acked, cp, s3, maint, tv, jointDone>>
Mark(n) == /\ n \in pass.todo
           /\ gone' = [gone EXCEPT ![n] = TRUE]
           /\ log' = [log EXCEPT ![n] = <<>>] /\ fl' = [fl EXCEPT ![n] = 0]
           /\ pass' = [pass EXCEPT !.todo = @ \ {n}, !.new = @ \/ ~gone[n]]
           /\ UNCHANGED <<owed, promise, st, sv, copied, reserved, holders, acked, cp, s3, maint, tv, jointDone>>
EndPass == /\ pass.at = "marking" /\ pass.todo = {}
           /\ IF Bug = "close-once" THEN Waited /\ pass' = [pass EXCEPT !.at = "done", !.new = FALSE]
              ELSE pass' = [pass EXCEPT !.at = IF pass.new THEN "wait" ELSE "done", !.new = FALSE]
           /\ UNCHANGED <<owed, slots, holders, acked, cp, s3, maint, tv, jointDone>>
GiveUp == /\ Change = "replace" /\ pass.at = "marking" /\ pass.todo # {}
          /\ pass' = [at |-> "wait", todo |-> {}, new |-> FALSE]
          /\ UNCHANGED <<owed, slots, holders, acked, cp, s3, maint, tv, jointDone>>
Close == StartPass \/ EndPass \/ GiveUp \/ \E n \in Nodes : Mark(n)

Step == \/ \E h \in Hosts : \/ Start(h) \/ Reserved(h)
                            \/ Recover(h) \/ Release(h) \/ Fence(h)
                            \/ \E d \in BOOLEAN : Write(h, d)
        \/ \E n \in Nodes, h \in Hosts : Reserve(n, h) \/ Grant(n, h) \/ Replicate(n, h) \/ Learn(n, h)
                                         \/ Lapse(n, h) \/ Prove(n, h)
        \/ \E n \in Nodes : Truncate(n) \/ Skip(n)
        \/ \E n \in Maintainers : OpenMaint(n) \/ Flush(n)
        \/ \E n \in Nodes : Ready(n) \/ \E m \in Nodes : Copy(n, m)
        \/ StartHandoff \/ Seal \/ Replace \/ Expire \/ (\E n \in Nodes : Wipe(n)) \/ Begin \/ End
Next == (Step /\ UNCHANGED pass) \/ Close
Spec == Init /\ [][Next]_vars
HostPerms == Permutations(Hosts)
SlotPerms == HostPerms \cup Permutations({a, b})

Ballots == [e : 0..MaxEpoch, h : Hosts \cup {NoHost}]
Entries == [e : 0..MaxEpoch, h : Hosts \cup {NoHost}, d : BOOLEAN]
TypeOK == /\ promise \in [Nodes -> Ballots] /\ reserved \in [Nodes -> 0..MaxEpoch]
          /\ \A n \in Nodes : Len(log[n]) <= MaxLen /\ \A i \in DOMAIN log[n] : log[n][i] \in Entries
          /\ st \in [Nodes -> {"vote", "leave", "seal", "pop", "repaired", "off", "stale"}] /\ sv \in [Nodes -> 1..3]
          /\ phase \in [Hosts -> {"idle", "reserving", "claiming", "recover", "claimed", "open",
                                    "deleting", "released", "fenced"}]
          /\ \A h \in Hosts : Len(hlog[h]) <= MaxLen
          /\ fl \in [Nodes -> 0..MaxLen] /\ cp \in [Nodes -> 0..MaxLen] /\ gone \in [Nodes -> BOOLEAN]
          /\ \A n \in Nodes : gone[n] => log[n] = <<>>
\* acked holds <<sequence, entry, first ballot that committed it>>. No two entries commit at one
\* sequence, and every acknowledged entry is in the recovered log of every holder that won a later
\* claim, and of any other holder that won the same epoch (which must not happen).
Later(h, won) == epoch[h] > won.e \/ (epoch[h] = won.e /\ h # won.h)
NoLostAck == /\ \A x, y \in acked : x[1] = y[1] => x[2] = y[2]
             /\ \A x \in acked, h \in Hosts :
                 (phase[h] \in {"recover", "claimed", "open", "deleting", "released"} /\ Later(h, x[3]))
                     => Len(hlog[h]) >= x[1] /\ hlog[h][x[1]] = x[2]
\* At most one holder serves the actor (epochs fence writes; the lease fences in-memory answers).
OneWriter == Cardinality({h \in Hosts : phase[h] = "open"}) <= 1
\* Reachability (SlotLeases): a slot promises another host while its live holder goes on without it.
NeverLapsed == \A n \in Nodes, h \in Hosts : Live(h) /\ ackd[h][n] > 0 => promise[n] = Ballot(h)
\* Reachability (SlotLeases): the new owner promises another host while the old owner's holder goes on.
NeverMovedOn == \A h \in Hosts : Live(h) /\ promise["c"] = Ballot(h) /\ st["d"] = "vote" => promise["d"].h = h
\* Reachability (replace): d votes again after a newer claim committed, while c still holds an older promise.
NeverReplaced == ~(/\ st["d"] = "vote" /\ log["d"] # <<>> /\ promise["c"].h # NoHost
                   /\ promise["c"].e < promise["d"].e /\ Cardinality(acked) >= 2)
\* State constraint of volume-lease-handoff-small: the range moves only after a commit, no holder stops, and
\* nothing is flushed.
Serving == /\ s3 = <<>> /\ \A h \in Hosts : phase[h] \notin {"fenced", "released"}
           /\ st["c"] = "vote" \/ acked # {}
\* No holder serves the actor once its DELETE has committed (S-05b, #137).
DeletedNeverServes == (\E x \in acked : x[2].d) => \A h \in Hosts : phase[h] # "open"
\* No holder serves the actor once the delete of its namespace is confirmed (#245).
ClosedNeverServes == pass.at = "done" => \A h \in Hosts : phase[h] # "open"
\* From then on every owner that is not copying has the mark, so each erases what it holds.
ClosedEverywhere == pass.at = "done" => \A n \in Nodes : st[n] \in {"vote", "leave", "repaired"} => gone[n]
\* Reachability: a delete is confirmed after the actor committed something.
NeverClosed == pass.at = "done" => acked = {}
\* State constraint of volume-close-*: what S3 holds does not matter to a delete.
Unflushed == s3 = <<>> /\ maint = a
\* Once an entry has committed, no later claim of another kind wins and none of its entries commits (#243).
KindKept == \A x \in acked :
               /\ \A y \in acked : (x[2].h \in Others) = (y[2].h \in Others)
               /\ \A h \in Hosts : (/\ phase[h] \in {"recover", "claimed", "open", "deleting", "released"}
                                     /\ Later(h, x[3])) => (x[2].h \in Others) = (h \in Others)
\* Reachability: the other kind can be the first, and then keeps the actor.
NeverOther == \A x \in acked : x[2].h \notin Others
\* Once a newer holder serves, an older epoch commits nothing that holder lacks. A late fsync can
\* still complete the quorum of an entry the newer holder recovered.
NoStaleAppend == [][\A x \in acked' \ acked, h \in Hosts :
                       (phase[h] = "open" /\ epoch[h] > x[3].e)
                           => Len(hlog[h]) >= x[1] /\ hlog[h][x[1]] = x[2]]_vars
\* An actor no holder ever touched votes at every slot that is not copying, however many slots lost
\* their data: repairs alone never leave it short of a quorum (#77 / B-58).
UntouchedVotes == (\A h \in Hosts : phase[h] = "idle") => \A n \in {a, b, "c"} : st[n] # "repaired"
\* S3 holds only committed entries, in order.
S3Committed == \A i \in 1..Len(s3) : \E x \in acked : x[1] = i /\ x[2] = s3[i]
\* Whatever a maintainer could flush now is committed: S3Committed without modelling the flush.
FlushCommitted == \A n \in Maintainers : \A i \in 1..Min(cp[n], Len(log[n])) : \E x \in acked : x[1] = i /\ x[2] = log[n][i]
\* What a slot truncated is what S3 holds: reads of it go to S3 instead.
TruncatedInS3 == \A n \in Nodes : /\ fl[n] <= Len(s3) /\ fl[n] <= Len(log[n])
                                   /\ \A i \in 1..fl[n] : log[n][i] = s3[i]
=============================================================================
