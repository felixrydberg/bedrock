---------------------------- MODULE restart ----------------------------
\* #189 / S-22: one Durable Object restarting on its Worker's newly active deployment (crates/compute/src/sandbox.rs).
\* An activation is one If-Match transaction in Quicksilver (deploy.tla), which replicas apply later. A commit is one
\* quorum commit by the only holder, and a wake is a new claim (volume.tla).
\*
\* The host runs one event at a time (the input gate). At the gate, before an event's code runs, it reads the active
\* deployment from any replica, at the highest revision this wake has seen or later. If the instance runs another
\* deployment, a new instance starts from it, over the same storage and under the same claim, and the old one is
\* dropped. If the new one does not start, the event fails without running. A pointer that cannot be read fails the
\* event the same way, before it learns anything, so it has no step. Once an event has answered, its code can commit
\* nothing more (the output gate). A restart is therefore never seen by the claim, the lease, the alarm or the sockets.
\*
\* A write stores what the event's instance remembers and the event itself, so a write computed from old memory
\* overwrites newer ones, as a customer's cached counter would.
\*
\* `applied` is the revision every replica has: a read may answer it or anything newer. So "after the activation" means
\* once the answering replica has it, and a new wake may start behind the one before it, until its replica catches up.
\*
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
\* "interrupt" restarts without waiting for the running event; "late-op" lets an answered event commit; "unchecked"
\* runs an event without the read; "fallback" runs the old instance when the new one does not start; "no-minimum" reads
\* without the highest revision seen.
EXTENDS Naturals
CONSTANTS MaxRevision, MaxWakes, Events, Deployments, Bug
\* The instance runs `bundle` and remembers `memory`; `gate` is the event that holds the input gate, or none. `mem[e]`
\* is what event e's instance remembers, and `at[e]` the wake it ran in. History: `floor` is `applied` as of the
\* latest check, `top` the highest revision this wake has checked, `old` that an event ran on an outdated deployment,
\* `moved` the events that restarted the object.
VARIABLES revision, active, applied, up, wakes, bundle, seen, memory, durable, gate, phase, mem, at,
          floor, top, old, moved
deployed == <<revision, active, applied>>
holder == <<up, wakes>>
instance == <<bundle, seen, memory>>
history == <<floor, top, old, moved>>
vars == <<deployed, holder, instance, durable, gate, phase, mem, at, history>>

None == 0
Max(a, b) == IF a > b THEN a ELSE b
Init == /\ revision = 0 /\ active \in {[r \in 0..MaxRevision |-> d] : d \in Deployments} /\ applied = 0
        /\ up = FALSE /\ wakes = 0 /\ bundle = active[0] /\ seen = 0 /\ memory = {} /\ durable = {}
        /\ gate = None /\ phase = [e \in Events |-> "new"]
        /\ mem = [e \in Events |-> {}] /\ at = [e \in Events |-> 0]
        /\ floor = 0 /\ top = 0 /\ old = FALSE /\ moved = {}

\* An activation or a rollback.
Activate(d) == /\ revision < MaxRevision /\ d # active[revision]
               /\ revision' = revision + 1 /\ active' = [active EXCEPT ![revision + 1] = d]
               /\ UNCHANGED <<applied, holder, instance, durable, gate, phase, mem, at, history>>
CatchUp == /\ applied < revision /\ applied' = applied + 1
           /\ UNCHANGED <<revision, active, holder, instance, durable, gate, phase, mem, at, history>>

\* A claim after sleep or a crash: the instance starts from the slots, on what its replica has.
Wake(r) == /\ ~up /\ wakes < MaxWakes /\ up' = TRUE /\ wakes' = wakes + 1
           /\ bundle' = active[r] /\ seen' = r /\ memory' = durable /\ top' = r
           /\ UNCHANGED <<deployed, durable, gate, phase, mem, at, floor, old, moved>>
\* The host stops at any moment; events it had not answered fail, also those that committed.
Crash == /\ up /\ up' = FALSE /\ gate' = None
         /\ phase' = [e \in Events |-> IF phase[e] \in {"checked", "running", "committed"} THEN "failed" ELSE phase[e]]
         /\ UNCHANGED <<deployed, wakes, instance, durable, mem, at, history>>

\* Event e takes the gate and reads the active deployment.
Check(e, r) ==
    /\ up /\ phase[e] = "new"
    /\ gate = None \/ (Bug = "interrupt" /\ gate # None /\ phase[gate] = "running" /\ active[r] # bundle)
    /\ r >= seen \/ Bug = "no-minimum"
    /\ gate' = e /\ phase' = [phase EXCEPT ![e] = "checked"]
    /\ seen' = r /\ top' = Max(top, r) /\ floor' = applied
    /\ UNCHANGED <<deployed, holder, bundle, memory, durable, mem, at, old, moved>>
Unchecked(e) == /\ Bug = "unchecked" /\ up /\ phase[e] = "new" /\ gate = None
                /\ gate' = e /\ phase' = [phase EXCEPT ![e] = "checked"] /\ floor' = applied
                /\ UNCHANGED <<deployed, holder, instance, durable, mem, at, top, old, moved>>
Current == bundle = active[seen]
Restart(e) == /\ gate = e /\ phase[e] = "checked" /\ ~Current
              /\ bundle' = active[seen] /\ memory' = durable /\ moved' = moved \cup {e}
              /\ UNCHANGED <<deployed, holder, seen, durable, gate, phase, mem, at, floor, top, old>>
LoadFails(e) == /\ gate = e /\ phase[e] = "checked" /\ ~Current /\ Bug # "fallback"
                /\ gate' = None /\ phase' = [phase EXCEPT ![e] = "failed"]
                /\ UNCHANGED <<deployed, holder, instance, durable, mem, at, history>>
Begin(e) == /\ gate = e /\ phase[e] = "checked" /\ (Current \/ Bug = "fallback")
            /\ phase' = [phase EXCEPT ![e] = "running"]
            /\ mem' = [mem EXCEPT ![e] = memory] /\ at' = [at EXCEPT ![e] = wakes]
            /\ old' = (old \/ ~Current \/ seen < floor)
            /\ UNCHANGED <<deployed, holder, instance, durable, gate, floor, top, moved>>

\* A write by e's code. Only the serving holder's commits: an earlier wake's are fenced (volume.tla).
Write(e) == /\ up /\ at[e] = wakes
            /\ durable' = mem[e] \cup {e} /\ mem' = [mem EXCEPT ![e] = durable']
            /\ memory' = IF gate = e THEN durable' ELSE memory
            /\ UNCHANGED <<deployed, holder, bundle, seen, gate, at, history>>
Commit(e) == phase[e] = "running" /\ Write(e) /\ phase' = [phase EXCEPT ![e] = "committed"]
LateOp(e) == Bug = "late-op" /\ phase[e] = "acked" /\ Write(e) /\ UNCHANGED phase
\* The event answers, or its handler fails; what it committed stays.
Finish(e, result) == /\ phase[e] = "committed" \/ (phase[e] = "running" /\ result = "failed")
                     /\ phase' = [phase EXCEPT ![e] = result]
                     /\ gate' = IF gate = e THEN None ELSE gate
                     /\ UNCHANGED <<deployed, holder, instance, durable, mem, at, history>>

Next == \/ CatchUp \/ Crash
        \/ \E d \in Deployments : Activate(d)
        \/ \E r \in applied..revision : Wake(r) \/ \E e \in Events : Check(e, r)
        \/ \E e \in Events : \/ Unchecked(e) \/ Restart(e) \/ LoadFails(e) \/ Begin(e) \/ Commit(e) \/ LateOp(e)
                             \/ \E result \in {"acked", "failed"} : Finish(e, result)
Spec == Init /\ [][Next]_vars

TypeOK == /\ revision \in 0..MaxRevision /\ active \in [0..MaxRevision -> Deployments] /\ applied \in 0..revision
          /\ up \in BOOLEAN /\ wakes \in 0..MaxWakes /\ bundle \in Deployments /\ seen \in 0..revision
          /\ memory \subseteq Events /\ durable \subseteq Events /\ gate \in Events \cup {None}
          /\ phase \in [Events -> {"new", "checked", "running", "committed", "acked", "failed"}]
          /\ mem \in [Events -> SUBSET Events] /\ at \in [Events -> 0..MaxWakes]
          /\ floor \in 0..revision /\ top \in 0..revision /\ old \in BOOLEAN /\ moved \subseteq Events
\* An acknowledged event's write is never lost.
NoLostAck == \A e \in Events : phase[e] = "acked" => e \in durable
\* Every event ran on the deployment its check read, one at least as new as what every replica had by then.
NoOldBundle == ~old
\* An awake object never goes back to an earlier activation.
NeverBack == up => seen = top
\* Reachability (scripts/tlc.sh): an event does restart the object and is then acknowledged.
NeverRestarted == \A e \in moved : phase[e] # "acked"
=============================================================================
