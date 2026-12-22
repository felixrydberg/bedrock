---------------------------- MODULE cron ----------------------------
\* #121 / S-13: one Worker's cron actor marker (`worker/{id}/cron` in Quicksilver) and active deployment under
\* activations and `delete_worker` of the deploy control plane (crates/lib/src/deploy.rs), and the schedule set the
\* actor holds (crates/compute/src/builtin/cron.rs). Each Quicksilver step is one If-Match transaction (deploy.tla), so
\* it is atomic. Any caller may stop after any step: a step that never happens is a caller that stopped.
\*
\* The actor reads its schedules: it takes the active deployment's at the revision of the read, from a replica that may
\* be behind, and only when that is newer than what it holds. It reads on a request, which may arrive late, twice or
\* never, and on its own alarm, which is always set once it has answered its first request (it is `armed`). The first
\* activation with schedules records a new actor as `arming`, waits for that answer, and only then activates, so an
\* active deployment with schedules always has an actor that will read them. Later activations need no answer.
\* `delete_worker` marks the record and removes the active pointer, has the actor destroyed, which Compute admits only
\* while it is marked, then removes the record. A destroyed actor ID is never claimed again (volume.tla).
\*
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
\* "activate-deleting" activates a Worker being deleted; "clear-early" removes the record before the actor is
\* destroyed; "apply-any" applies a set that is not newer; "activate-unarmed" does not wait for the actor's answer;
\* "no-recheck" reads only on requests; "stale-read" records a newer revision than the one the set was read at.
\* Compute's check that a deletion's actor is marked guards against other internal callers: the control plane itself
\* only asks after marking, so it has no bug here.
EXTENDS Naturals, FiniteSets
CONSTANTS MaxRevision, Actors, Sets, Bug
\* `marker` and `phase`: the record's actor, or none, and its state. `active[r]` is the active deployment's schedule set
\* as of revision r, `Empty` for one without schedules or none at all. `deletes` are the deletions ever asked for, so
\* any may be delivered again. `held` is each actor's set and `applied` its revision; `newest` is history.
VARIABLES revision, marker, phase, active, used, armed, destroyed, deletes, held, applied, newest
vars == <<revision, marker, phase, active, used, armed, destroyed, deletes, held, applied, newest>>

None == 0
Empty == "empty"
Max(a, b) == IF a > b THEN a ELSE b
Init == /\ revision = 0 /\ marker = None /\ phase = "none" /\ active = [r \in 0..MaxRevision |-> Empty]
        /\ used = {} /\ armed = {} /\ destroyed = {} /\ deletes = {}
        /\ held = [a \in Actors |-> Empty] /\ applied = [a \in Actors |-> 0] /\ newest = [a \in Actors |-> 0]

\* One transaction, which leaves `set` active.
Commit(set) == /\ revision < MaxRevision /\ revision' = revision + 1
               /\ active' = [active EXCEPT ![revision + 1] = set]

\* A first activation with schedules records the actor it will wait for.
Reserve == /\ phase = "none" /\ Commit(active[revision]) /\ phase' = "arming"
           /\ \E a \in Actors \ used : marker' = a /\ used' = used \cup {a}
           /\ UNCHANGED <<armed, destroyed, deletes, held, applied, newest>>

\* The actor's first request: it commits its alarm, then answers.
Arm(a) == /\ a \in used \ (destroyed \cup armed)
          /\ armed' = armed \cup {a}
          /\ UNCHANGED <<revision, marker, phase, active, used, destroyed, deletes, held, applied, newest>>

Activate(set) ==
    /\ \/ phase = "live"
       \/ phase = "arming" /\ (marker \in armed \/ Bug = "activate-unarmed")
       \/ phase = "deleting" /\ Bug = "activate-deleting"
    /\ Commit(set) /\ phase' = "live"
    /\ UNCHANGED <<marker, used, armed, destroyed, deletes, held, applied, newest>>
\* An activation without schedules needs no actor, and leaves the record as it is.
ActivateEmpty == /\ phase # "deleting" /\ Commit(Empty)
                 /\ UNCHANGED <<marker, phase, used, armed, destroyed, deletes, held, applied, newest>>

\* The actor reads at revision r, and applies what it read.
Read(a, r) ==
    /\ a \in armed
    /\ r > applied[a] \/ Bug = "apply-any"
    /\ held' = [held EXCEPT ![a] = active[IF Bug = "stale-read" /\ r > 0 THEN r - 1 ELSE r]]
    /\ applied' = [applied EXCEPT ![a] = r]
    /\ newest' = [newest EXCEPT ![a] = Max(@, r)]
    /\ UNCHANGED <<revision, marker, phase, active, used, armed, destroyed, deletes>>
\* The alarm's read, once the replica has caught up. It keeps coming, so it is fair; a request's read is not.
Recheck(a) == Bug # "no-recheck" /\ applied[a] < revision /\ Read(a, revision)

\* `delete_worker`'s first transaction, and every rerun of it: mark, then ask for the deletion.
Mark == /\ marker # None /\ Commit(Empty) /\ phase' = "deleting"
        /\ deletes' = deletes \cup {marker}
        /\ UNCHANGED <<marker, used, armed, destroyed, held, applied, newest>>

Destroy(a) == /\ a \in deletes
              /\ phase = "deleting" /\ marker = a
              /\ destroyed' = destroyed \cup {a} /\ armed' = armed \ {a}
              /\ UNCHANGED <<revision, marker, phase, active, used, deletes, held, applied, newest>>

Clear == /\ phase = "deleting" /\ (marker \in destroyed \/ Bug = "clear-early")
         /\ Commit(active[revision]) /\ marker' = None /\ phase' = "none"
         /\ UNCHANGED <<used, armed, destroyed, deletes, held, applied, newest>>

Next == \/ Reserve \/ ActivateEmpty \/ Mark \/ Clear
        \/ \E set \in Sets : Activate(set)
        \/ \E a \in Actors : Arm(a) \/ Destroy(a) \/ Recheck(a) \/ \E r \in 0..revision : Read(a, r)
Spec == Init /\ [][Next]_vars /\ \A a \in Actors : WF_vars(Recheck(a))

TypeOK == /\ revision \in 0..MaxRevision /\ marker \in Actors \cup {None}
          /\ phase \in {"none", "arming", "live", "deleting"} /\ (phase = "none") = (marker = None)
          /\ active \in [0..MaxRevision -> Sets \cup {Empty}] /\ held \in [Actors -> Sets \cup {Empty}]
          /\ used \subseteq Actors /\ destroyed \subseteq used /\ deletes \subseteq used /\ armed \subseteq used
\* Schedules are only ever left to an actor that can still take them.
LiveMarker == (marker # None /\ phase # "deleting") => marker \notin destroyed
\* No actor with schedules is left behind: each one not destroyed is still named by the record.
NoOrphan == \A a \in used \ destroyed : marker = a
\* A late or repeated read never replaces a newer one.
NewestWins == \A a \in Actors : applied[a] = newest[a]
\* The set an actor holds is the one that was active at the revision it records.
HeldAsRead == \A a \in Actors : held[a] = active[applied[a]]
\* An active deployment with schedules has an actor that keeps reading.
ArmedBeforeActive == active[revision] # Empty => phase = "live" /\ marker \in armed
\* Once activations stop, the actor holds the active deployment's schedules, whoever stopped where.
Converges == <>[](active[revision] # Empty => marker # None /\ held[marker] = active[revision])
\* Reachability (scripts/tlc.sh): a Worker does get a second actor after its first was destroyed.
NeverRecreated == ~(marker # None /\ destroyed # {})
=============================================================================
