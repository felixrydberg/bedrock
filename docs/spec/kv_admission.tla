---------------------------- MODULE kv_admission ----------------------------
EXTENDS Naturals, TLC
\* #126 / S-18, #248: admission above existing authorized directory CAS and Actors routing.
\* A delete tombstones the actor, then removes the record. Only management sends a purge.
CONSTANTS Clients, MaxRevision, Bug
VARIABLES head, removedAt, tombstoned, knownFloor, purgeOK, fencesOK, finalOK
vars == <<head, removedAt, tombstoned, knownFloor, purgeOK, fencesOK, finalOK>>

Max(a, b) == IF a > b THEN a ELSE b
\* The record exists from revision 0 until `removedAt`, 0 while nothing removed it.
Present(revision) == removedAt = 0 \/ revision < removedAt

Init == /\ head = 0 /\ removedAt = 0 /\ tombstoned = FALSE
        /\ knownFloor = 0 /\ purgeOK = TRUE /\ fencesOK = TRUE /\ finalOK = TRUE

\* A rename commits only at the head it was planned from, so it never restores a removed record.
Rename == /\ head < MaxRevision /\ removedAt = 0 /\ head' = head + 1
          /\ UNCHANGED <<removedAt, tombstoned, knownFloor, purgeOK, fencesOK, finalOK>>
\* Management's second step, at whatever the head is. No step depends on which process ran the first, so a crash
\* between them and a repeated delete are both covered. Removing an absent record changes nothing but the head.
Remove == /\ head < MaxRevision /\ (tombstoned \/ Bug = "record-first")
          /\ head' = head + 1
          /\ removedAt' = IF removedAt = 0 THEN head + 1 ELSE removedAt
          /\ UNCHANGED <<tombstoned, knownFloor, purgeOK, fencesOK, finalOK>>

\* Each attempt includes its successful directory read and resulting admission.
\* A failed read has no observed progress and changes none of these variables.
\* "open" reaches the actor, "cached" a value cache that still holds the value, "purge" deletes the actor.
Attempt(client, mode, revision, minimum, tenantOK, canonical) ==
    LET required == Max(knownFloor, minimum)
        purgeAccepted == /\ mode = "purge" /\ Present(revision) /\ canonical
                         /\ (tenantOK \/ Bug = "tenant-bypass")
                         /\ (client = "management" \/ Bug = "admin-bypass")
        openAccepted == /\ mode = "open" /\ Present(revision) /\ tenantOK /\ canonical
                        /\ (~tombstoned \/ Bug = "revive")
        cacheAccepted == mode = "cached" /\ Present(revision) /\ tenantOK
    IN /\ revision \in 0..head
       /\ (revision >= required \/ Bug = "stale-floor")
       /\ knownFloor' = Max(knownFloor, revision)
       /\ tombstoned' = (tombstoned \/ purgeAccepted)
       /\ fencesOK' = (fencesOK /\ revision >= required
             /\ ((openAccepted \/ cacheAccepted) => Present(required)))
       /\ purgeOK' = (purgeOK /\ (purgeAccepted =>
             client = "management" /\ tenantOK /\ canonical /\ Present(revision)))
       /\ finalOK' = (finalOK /\ (openAccepted => ~tombstoned))
       /\ UNCHANGED <<head, removedAt>>

Next == \/ Rename \/ Remove
        \/ \E client \in Clients, mode \in {"open", "cached", "purge"},
              revision \in 0..MaxRevision, minimum \in 0..MaxRevision,
              tenantOK \in BOOLEAN, canonical \in BOOLEAN :
               Attempt(client, mode, revision, minimum, tenantOK, canonical)
Spec == Init /\ [][Next]_vars

TypeOK == /\ head \in 0..MaxRevision /\ removedAt \in 0..head /\ knownFloor \in 0..head
          /\ tombstoned \in BOOLEAN /\ purgeOK \in BOOLEAN
          /\ fencesOK \in BOOLEAN /\ finalOK \in BOOLEAN
PurgeAuthorized == purgeOK
KnownDeletionFences == fencesOK
\* A record gone with its data left would leave an actor nobody can name.
RecordOutlivesData == removedAt # 0 => tombstoned
TombstoneFinal == finalOK
=============================================================================
