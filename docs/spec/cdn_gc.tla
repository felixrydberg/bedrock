------------------------------ MODULE cdn_gc ------------------------------
EXTENDS Naturals, FiniteSets
\* #92 / B-44: S3 garbage collection of one artifact (`cdn.md` §3). Deployments publish it (upload, then write their
\* ref key) and release it (delete the ref key). The bucket is versioned and every upload makes a new version. The GC
\* holder, the first ready owner of the artifact's range in the designated cell, follows the ref keys with lag. When it
\* sees no ref key it records the version current at that moment (a memo). Once the grace has passed it deletes that
\* version alone, and only while its copy is proven fresh as of after the grace and still holds no ref key. A publish
\* that started after the memo made a newer version, which this delete never touches.
\* Grace is time, which the model does not have. Its assumption, which callers keep by bounding a publish well under
\* it, is that every publish that had uploaded when the memo was taken has written its ref key or failed by the time
\* the grace ends (Expire). The orphan sweep is the same protocol: its memo is the current version once that version
\* is older than the orphan grace, which bounds every publish too. A memo survives a restart (the collector's local
\* store), which only restarts its grace; Forget still drops it when a ref key returns or the range moves.
\* Freshness is #140 / B-57b's proof: a relay's answer that the holder had applied the writer's head as of a moment
\* after the grace ended (`fresh`).
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
\* "create" uploads without a new version when one exists (PutMode::Create); "unversioned" deletes every version (a
\* delete marker); "no-grace" does not wait for in-flight publishes; "stale" deletes without a fresh copy.
CONSTANTS Deploys, MaxVersion, Bug
VARIABLES phase, versions, next, rev, seen, seenrev, memo, pending, expired, settled
vars == <<phase, versions, next, rev, seen, seenrev, memo, pending, expired, settled>>
\* phase: a deployment's publish. "uploaded": its upload is done and its ref key not written yet; "failed": it gave
\* up after uploading (an orphan unless another publish retains the artifact). versions: the bucket's versions of the
\* artifact; next names the next upload's. rev: the writer's revision, one per ref key written or deleted. seen and
\* seenrev: the ref keys the GC holder's copy has applied and at which revision. memo: the version the GC holder
\* recorded (0: none). pending: the publishes that had uploaded when it did. expired: the grace has ended, and settled
\* is the writer's revision then.
None == 0

Init == /\ phase = [d \in Deploys |-> "none"] /\ versions = {} /\ next = 1 /\ rev = 0
        /\ seen = {} /\ seenrev = 0 /\ memo = None /\ pending = {} /\ expired = FALSE /\ settled = 0

Refs == {d \in Deploys : phase[d] = "retained"}
Max(S) == CHOOSE v \in S : \A w \in S : w <= v

\* Publish, step 1: upload. Bug "create" stores nothing new when a version exists.
Upload(d) == /\ phase[d] = "none" /\ next <= MaxVersion
             /\ phase' = [phase EXCEPT ![d] = "uploaded"]
             /\ IF Bug = "create" /\ versions # {}
                   THEN UNCHANGED <<versions, next>>
                   ELSE /\ versions' = versions \cup {next} /\ next' = next + 1
             /\ UNCHANGED <<rev, seen, seenrev, memo, pending, expired, settled>>
\* Step 2: the ref key commits at the writer.
Retain(d) == /\ phase[d] = "uploaded" /\ phase' = [phase EXCEPT ![d] = "retained"] /\ rev' = rev + 1
             /\ UNCHANGED <<versions, next, seen, seenrev, memo, pending, expired, settled>>
Fail(d) == /\ phase[d] = "uploaded" /\ phase' = [phase EXCEPT ![d] = "failed"]
           /\ UNCHANGED <<versions, next, rev, seen, seenrev, memo, pending, expired, settled>>
Release(d) == /\ phase[d] = "retained" /\ phase' = [phase EXCEPT ![d] = "released"] /\ rev' = rev + 1
              /\ UNCHANGED <<versions, next, seen, seenrev, memo, pending, expired, settled>>
\* The GC holder's copy catches up with the writer, all at once or not at all (a stalled stream).
Apply == /\ seenrev < rev /\ seen' = Refs /\ seenrev' = rev
         /\ UNCHANGED <<phase, versions, next, rev, memo, pending, expired, settled>>
\* The holder's copy names no ref key: it records the version current now.
Record == /\ memo = None /\ seen = {} /\ versions # {}
          /\ memo' = Max(versions) /\ pending' = {d \in Deploys : phase[d] = "uploaded"} /\ expired' = FALSE
          /\ UNCHANGED <<phase, versions, next, rev, seen, seenrev, settled>>
\* The grace ends. Bug "no-grace" ends it while a publish that had uploaded is still running.
Expire == /\ memo # None /\ ~expired
          /\ Bug = "no-grace" \/ \A d \in pending : phase[d] # "uploaded"
          /\ expired' = TRUE /\ settled' = rev
          /\ UNCHANGED <<phase, versions, next, rev, seen, seenrev, memo, pending>>
\* The holder deletes the recorded version. Bug "stale" skips the freshness proof; "unversioned" deletes them all.
Delete == /\ memo # None /\ expired /\ seen = {}
          /\ Bug = "stale" \/ seenrev >= settled
          /\ versions' = IF Bug = "unversioned" THEN {} ELSE versions \ {memo}
          /\ memo' = None /\ pending' = {} /\ expired' = FALSE
          /\ UNCHANGED <<phase, next, rev, seen, seenrev, settled>>
\* A ref key reappeared, or the holder restarted or stopped owning the range: the memo goes.
Forget == /\ memo # None /\ memo' = None /\ pending' = {} /\ expired' = FALSE
          /\ UNCHANGED <<phase, versions, next, rev, seen, seenrev, settled>>

Next == \/ \E d \in Deploys : Upload(d) \/ Retain(d) \/ Fail(d) \/ Release(d)
        \/ Apply \/ Record \/ Expire \/ Delete \/ Forget
Spec == Init /\ [][Next]_vars

TypeOK == /\ phase \in [Deploys -> {"none", "uploaded", "retained", "failed", "released"}]
          /\ versions \subseteq 1..MaxVersion /\ next \in 1..MaxVersion + 1
          /\ seen \subseteq Deploys /\ memo \in 0..MaxVersion /\ pending \subseteq Deploys
\* S3 keeps the artifact while a ref key retains it or a publish has uploaded it and not yet written its ref key.
Kept == (\E d \in Deploys : phase[d] \in {"uploaded", "retained"}) => versions # {}
\* Reachability (scripts/tlc.sh expects each violated). Reclaims: the GC reclaims an artifact a deployment released, with
\* no publish that failed, so the orphan sweep cannot be what reclaimed it. Sweeps: it reclaims an orphan nothing ever
\* retained.
Reclaims == ~(versions = {} /\ (\E d \in Deploys : phase[d] = "released")
                            /\ \A e \in Deploys : phase[e] # "failed")
Sweeps == ~(versions = {} /\ next > 1 /\ \A d \in Deploys : phase[d] \in {"none", "failed"})
=============================================================================
