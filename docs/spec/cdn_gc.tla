------------------------------ MODULE cdn_gc ------------------------------
EXTENDS Naturals, FiniteSets
\* #92 / B-44: S3 garbage collection of one artifact (`cdn.md` §3), which is two S3 objects: its bytes and its chunk
\* manifest (#96 / B-49). Deployments publish it (put the manifest, put the bytes, then write their ref key) and release
\* it (delete the ref key). The bucket is versioned and every put makes a new version of its object. The GC holder, the
\* first ready owner of the artifact's range in the designated cell, follows the ref keys with lag, and collects each
\* object on its own: when it sees no ref key it records the version current at that moment (a memo). Once the grace has
\* passed it deletes that version alone, and only while its copy is proven fresh as of after the grace and still holds no
\* ref key. A publish that put the object after the memo made a newer version, which this delete never touches. Nothing
\* orders the two objects' deletes, so a crash between them, or a publish that died between its puts, leaves one object
\* that is collected like any other.
\* Grace is time, which the model does not have. Its assumption, which callers keep by bounding a publish well under
\* it, is that every publish that had put anything when the memo was taken has written its ref key or failed by the time
\* the grace ends (Expire). The orphan sweep is the same protocol: its memo is the current version once that version
\* is older than the orphan grace, which bounds every publish too. A memo survives a restart (the collector's local
\* store), which only restarts its grace; Forget still drops it when a ref key returns or the range moves.
\* Freshness is #140 / B-57b's proof: a relay's answer that the holder had applied the writer's head as of a moment
\* after the grace ended (`fresh`).
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
\* "create" puts the bytes without a new version when one exists (PutMode::Create), and "create-manifest" the manifest;
\* "unversioned" deletes every version (a delete marker); "no-grace" does not wait for in-flight publishes; "stale"
\* deletes without a fresh copy.
CONSTANTS Deploys, MaxVersion, Bug
VARIABLES phase, versions, next, rev, seen, seenrev, memo, pending, expired, settled
gc == <<memo, pending, expired, settled>>
vars == <<phase, versions, next, rev, seen, seenrev, gc>>
\* phase: a deployment's publish. "manifest": its manifest is put and its bytes are not; "uploaded": both are and its ref
\* key is not written yet; "failed": it gave up after putting something (an orphan unless another publish retains the
\* artifact). rev: the writer's revision, one per ref key written or deleted. seen and seenrev: the ref keys the GC
\* holder's copy has applied and at which revision. The rest is per object. versions: the bucket's versions of it; next
\* names the next put's. memo: the version the GC holder recorded (0: none). pending: the publishes in flight when it
\* did. expired: the grace has ended, and settled is the writer's revision then.
Objects == {"bytes", "manifest"}
None == 0

Init == /\ phase = [d \in Deploys |-> "none"]
        /\ versions = [o \in Objects |-> {}] /\ next = [o \in Objects |-> 1]
        /\ rev = 0 /\ seen = {} /\ seenrev = 0
        /\ memo = [o \in Objects |-> None] /\ pending = [o \in Objects |-> {}]
        /\ expired = [o \in Objects |-> FALSE] /\ settled = [o \in Objects |-> 0]

Refs == {d \in Deploys : phase[d] = "retained"}
InFlight == {d \in Deploys : phase[d] \in {"manifest", "uploaded"}}
Max(S) == CHOOSE v \in S : \A w \in S : w <= v

\* A put of `o`. Under its "create" bug it stores nothing new when a version exists.
Put(o, bug) == /\ next[o] <= MaxVersion
               /\ IF Bug = bug /\ versions[o] # {}
                     THEN UNCHANGED <<versions, next>>
                     ELSE /\ versions' = [versions EXCEPT ![o] = @ \cup {next[o]}]
                          /\ next' = [next EXCEPT ![o] = @ + 1]
               /\ UNCHANGED <<rev, seen, seenrev, gc>>
\* Publish, step 1: the manifest, so bytes are never stored without one.
PutManifest(d) == /\ phase[d] = "none" /\ phase' = [phase EXCEPT ![d] = "manifest"]
                  /\ Put("manifest", "create-manifest")
\* Step 2: the bytes.
Upload(d) == /\ phase[d] = "manifest" /\ phase' = [phase EXCEPT ![d] = "uploaded"]
             /\ Put("bytes", "create")
\* Step 3: the ref key commits at the writer.
Retain(d) == /\ phase[d] = "uploaded" /\ phase' = [phase EXCEPT ![d] = "retained"] /\ rev' = rev + 1
             /\ UNCHANGED <<versions, next, seen, seenrev, gc>>
Fail(d) == /\ d \in InFlight /\ phase' = [phase EXCEPT ![d] = "failed"]
           /\ UNCHANGED <<versions, next, rev, seen, seenrev, gc>>
Release(d) == /\ phase[d] = "retained" /\ phase' = [phase EXCEPT ![d] = "released"] /\ rev' = rev + 1
              /\ UNCHANGED <<versions, next, seen, seenrev, gc>>
\* The GC holder's copy catches up with the writer, all at once or not at all (a stalled stream).
Apply == /\ seenrev < rev /\ seen' = Refs /\ seenrev' = rev
         /\ UNCHANGED <<phase, versions, next, rev, gc>>
\* The holder's copy names no ref key: it records the version of `o` current now.
Record(o) == /\ memo[o] = None /\ seen = {} /\ versions[o] # {}
             /\ memo' = [memo EXCEPT ![o] = Max(versions[o])] /\ pending' = [pending EXCEPT ![o] = InFlight]
             /\ UNCHANGED <<phase, versions, next, rev, seen, seenrev, expired, settled>>
\* The grace ends. Bug "no-grace" ends it while a publish in flight then is still running.
Expire(o) == /\ memo[o] # None /\ ~expired[o]
             /\ Bug = "no-grace" \/ pending[o] \cap InFlight = {}
             /\ expired' = [expired EXCEPT ![o] = TRUE] /\ settled' = [settled EXCEPT ![o] = rev]
             /\ pending' = [pending EXCEPT ![o] = {}]
             /\ UNCHANGED <<phase, versions, next, rev, seen, seenrev, memo>>
Clear(o) == /\ memo' = [memo EXCEPT ![o] = None] /\ pending' = [pending EXCEPT ![o] = {}]
            /\ expired' = [expired EXCEPT ![o] = FALSE] /\ settled' = [settled EXCEPT ![o] = 0]
\* The holder deletes the recorded version. Bug "stale" skips the freshness proof; "unversioned" deletes them all.
Delete(o) == /\ memo[o] # None /\ expired[o] /\ seen = {}
             /\ Bug = "stale" \/ seenrev >= settled[o]
             /\ versions' = [versions EXCEPT ![o] = IF Bug = "unversioned" THEN {} ELSE @ \ {memo[o]}]
             /\ Clear(o)
             /\ UNCHANGED <<phase, next, rev, seen, seenrev>>
\* A ref key reappeared, or the holder stopped owning the range: the memo goes.
Forget(o) == /\ memo[o] # None /\ Clear(o)
             /\ UNCHANGED <<phase, versions, next, rev, seen, seenrev>>

Next == \/ \E d \in Deploys : PutManifest(d) \/ Upload(d) \/ Retain(d) \/ Fail(d) \/ Release(d)
        \/ Apply
        \/ \E o \in Objects : Record(o) \/ Expire(o) \/ Delete(o) \/ Forget(o)
Spec == Init /\ [][Next]_vars

TypeOK == /\ phase \in [Deploys -> {"none", "manifest", "uploaded", "retained", "failed", "released"}]
          /\ versions \in [Objects -> SUBSET (1..MaxVersion)] /\ next \in [Objects -> 1..MaxVersion + 1]
          /\ seen \subseteq Deploys /\ memo \in [Objects -> 0..MaxVersion] /\ pending \in [Objects -> SUBSET Deploys]
\* S3 keeps the artifact while a ref key retains it or a publish has uploaded it and not yet written its ref key.
Kept == (\E d \in Deploys : phase[d] \in {"uploaded", "retained"}) => versions["bytes"] # {}
\* And its manifest, from the moment a publish has put it.
ManifestKept == (\E d \in Deploys : phase[d] \in {"manifest", "uploaded", "retained"}) => versions["manifest"] # {}
\* Reachability (scripts/tlc.sh expects each violated). Reclaims: the GC reclaims both objects of an artifact a
\* deployment released, with no publish that failed, so the orphan sweep cannot be what reclaimed it. Sweeps: it reclaims
\* both objects of an orphan nothing ever retained. Strands: it reclaims the manifest of a publish that died before its
\* bytes.
Gone == \A o \in Objects : versions[o] = {}
Reclaims == ~(Gone /\ (\E d \in Deploys : phase[d] = "released")
                   /\ \A e \in Deploys : phase[e] # "failed")
Sweeps == ~(Gone /\ next["bytes"] > 1 /\ \A d \in Deploys : phase[d] \in {"none", "failed"})
Strands == ~(Gone /\ next["bytes"] = 1 /\ next["manifest"] > 1)
=============================================================================
