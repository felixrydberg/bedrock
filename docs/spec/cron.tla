---------------------------- MODULE cron ----------------------------
\* #121 / S-13: one Worker's cron actor marker (`worker/{id}/cron` in Quicksilver) under activations and
\* `delete_worker` of the deploy control plane (crates/lib/src/deploy.rs), and the schedule sets sent to the actor,
\* which may arrive late, twice or never. Each Quicksilver step is one If-Match transaction (deploy.tla), so it is atomic.
\* Any caller may stop after any step: a send is just a message that is never delivered, and a `delete_worker` that
\* stopped is run again.
\*
\* An activation records a new actor when there is none, and sends the set with its commit revision; the actor applies
\* only a newer one. `delete_worker` marks the record, has the actor destroyed, which Compute admits only while it is
\* marked, then removes the record. A destroyed actor ID is never claimed again (volume.tla).
\*
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
\* "activate-deleting" activates a Worker being deleted; "clear-early" removes the record before the actor is
\* destroyed; "apply-any" applies a set that is not newer. Compute's check that a deletion's actor is marked guards
\* against other internal callers: the control plane itself only asks after marking, so it has no bug here.
EXTENDS Naturals, FiniteSets
CONSTANTS MaxRevision, Actors, Sets, Bug
\* `marker`: the record, an actor or none, and whether it is being deleted. `sent` and `deletes` are the messages
\* ever sent, so any may be delivered again. `applied` is each actor's newest set; `newest` is history.
VARIABLES revision, marker, deleting, used, destroyed, sent, deletes, applied, newest
vars == <<revision, marker, deleting, used, destroyed, sent, deletes, applied, newest>>

None == 0
Init == /\ revision = 0 /\ marker = None /\ deleting = FALSE /\ used = {} /\ destroyed = {}
        /\ sent = {} /\ deletes = {} /\ applied = [a \in Actors |-> 0] /\ newest = [a \in Actors |-> 0]

Activate(set) ==
    /\ revision < MaxRevision
    /\ ~deleting \/ Bug = "activate-deleting"
    /\ \E a \in (IF marker # None THEN {marker} ELSE Actors \ used) :
          /\ marker' = a /\ used' = used \cup {a}
          /\ sent' = sent \cup {<<a, revision + 1, set>>}
    /\ revision' = revision + 1 /\ deleting' = FALSE
    /\ UNCHANGED <<destroyed, deletes, applied, newest>>

\* A set reaches its actor, unless the actor is destroyed.
Deliver(m) ==
    /\ m[1] \notin destroyed
    /\ m[2] > applied[m[1]] \/ Bug = "apply-any"
    /\ applied' = [applied EXCEPT ![m[1]] = m[2]]
    /\ newest' = [newest EXCEPT ![m[1]] = IF m[2] > @ THEN m[2] ELSE @]
    /\ UNCHANGED <<revision, marker, deleting, used, destroyed, sent, deletes>>

\* `delete_worker`'s first transaction, and every rerun of it: mark, then ask for the deletion.
Mark == /\ marker # None /\ revision < MaxRevision
        /\ deleting' = TRUE /\ revision' = revision + 1
        /\ deletes' = deletes \cup {marker}
        /\ UNCHANGED <<marker, used, destroyed, sent, applied, newest>>

Destroy(a) == /\ a \in deletes
              /\ deleting /\ marker = a
              /\ destroyed' = destroyed \cup {a}
              /\ UNCHANGED <<revision, marker, deleting, used, sent, deletes, applied, newest>>

Clear == /\ deleting /\ (marker \in destroyed \/ Bug = "clear-early") /\ revision < MaxRevision
         /\ marker' = None /\ deleting' = FALSE /\ revision' = revision + 1
         /\ UNCHANGED <<used, destroyed, sent, deletes, applied, newest>>

Next == \/ \E set \in Sets : Activate(set)
        \/ \E m \in sent : Deliver(m)
        \/ \E a \in deletes : Destroy(a)
        \/ Mark \/ Clear
Spec == Init /\ [][Next]_vars

TypeOK == /\ revision \in 0..MaxRevision /\ marker \in Actors \cup {None} /\ deleting \in BOOLEAN
          /\ used \subseteq Actors /\ destroyed \subseteq used /\ deletes \subseteq used
\* Schedules are only ever sent to an actor that can still take them.
LiveMarker == (marker # None /\ ~deleting) => marker \notin destroyed
\* No actor with schedules is left behind: each one not destroyed is still named by the record.
NoOrphan == \A a \in used \ destroyed : marker = a
\* A late or repeated set never replaces a newer one.
NewestWins == \A a \in Actors : applied[a] = newest[a]
\* Reachability (scripts/tlc.sh): a Worker does get a second actor after its first was destroyed.
NeverRecreated == ~(marker # None /\ destroyed # {})
=============================================================================
