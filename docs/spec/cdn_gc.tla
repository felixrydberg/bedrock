------------------------------ MODULE cdn_gc ------------------------------
EXTENDS Naturals, FiniteSets, TLC
\* #92 / B-44: S3 garbage collection of one artifact (`cdn.md` §3), which is two S3 objects: its bytes and its chunk
\* manifest (#96 / B-49). Deployments publish it (put the manifest, put the bytes, write their ref key, and put both again
\* if that took too long) and release it (delete the ref key). The bucket is versioned and every put makes a new version
\* of its object. The GC holder, the first ready owner of the artifact's range in the designated cell, follows the ref
\* keys with lag, and collects each object on its own: when it sees no ref key it records the version current at that moment (a memo). Once the grace has
\* passed it deletes that version alone, and only while its copy is proven fresh as of after the grace and still holds no
\* ref key. A publish that put the object after the memo made a newer version, which this delete never touches. Nothing
\* orders the two objects' deletes, so a crash between them, or a publish that died between its puts, leaves one object
\* that is collected like any other.
\* Grace is time, which the model does not have. A publish may outlast it, and the publisher knows: it times each artifact
\* from before its first put until its ref key has committed, and one that took longer than a bound shorter than the grace
\* (late) is put again before the publish counts as done. Its ref key is there by then, so no later delete passes the
\* freshness check. Expire marks late every publish in flight whose puts the memo may have recorded. The orphan sweep is
\* the same protocol: it only records the memo later, once S3 has stored the object for the orphan grace. A memo survives a restart (the collector's local store), which only restarts its grace; Forget still drops it when a ref key returns or the range moves.
\* Freshness is #140 / B-57b's proof: a relay's answer that the holder had applied the writer's head as of a moment
\* after the grace ended (`fresh`).
\* The copy can also turn empty while it still looks current: a rebuild discards the range after quarantining it, and a
\* range handed to another node is dropped (view). The holder reads through the quarantine and checks that it still owns
\* the range before it deletes.
\* With Split, the checks before a delete are steps of their own, as in the collector (`Collector::releasable`): the
\* proof, then twice the health gate and a read of the ref keys, then ownership. A copy that changes under them fails a
\* later one, unless it is lost and whole again in between; the collector discards checks slow enough for that, so
\* Restore waits for them. Split also adds another holder, as two may both take themselves for the first ready owner: it
\* takes any version no publish needs, at any time, which Own shows is all this holder does either. Only the bytes are
\* collected then, since nothing orders the two objects. Without Split the checks and the delete are one step.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
\* "create" puts the bytes without a new version when one exists (PutMode::Create), and "create-manifest" the manifest;
\* "unversioned" deletes every version (a delete marker); "no-grace" ends the grace before the publisher's bound, which
\* then misses it; "no-refresh" never puts a late artifact again; "stale" deletes without a fresh copy; "ungated" reads a
\* rebuilding copy; "unowned" deletes without owning the range. With Split, "slow" lets the copy be lost and
\* whole again during the checks, and "one-read" reads the ref keys once.
CONSTANTS Deploys, MaxVersion, Split, Bug
VARIABLES phase, late, versions, next, seen, lag, view, memo, pending, expired, behind, chk, mine
gc == <<memo, pending, expired, behind, chk>>
copy == <<seen, lag, view>>
vars == <<phase, late, versions, next, mine, copy, gc>>
\* phase: a deployment's publish. "manifest": its manifest is put and its bytes are not; "uploaded": both are and its ref
\* key is not written yet; "refresh" and "remanifest": its ref key is written, but it is late and puts both again, with
\* neither or the manifest put so far; "retained": done; "failed": it gave up after putting something (an orphan unless
\* another publish retains the artifact). late: the publishes whose puts a grace has outlasted. seen: the ref keys the GC
\* holder's copy has applied. lag: the writer has written or deleted a ref key since. view: "ok"; "rebuilding":
\* quarantined, its range discarded; "moved": the range is another node's and was dropped. The rest is per object.
\* versions: the bucket's versions of it; next names the next put's. memo: the version the GC holder recorded (0: none).
\* pending: the publishes in flight when it did. expired: the grace has ended. behind: the copy has not yet applied
\* everything the writer had written by then, so no proof of it can be fresh. With Split, chk: how many of the five checks
\* before a delete have passed; mine: the version each publish last put.
Objects == {"bytes", "manifest"}
None == 0

Init == /\ phase = [d \in Deploys |-> "none"]
        /\ versions = [o \in Objects |-> {}] /\ next = [o \in Objects |-> 1]
        /\ late = {} /\ seen = {} /\ lag = FALSE /\ view = "ok"
        /\ memo = [o \in Objects |-> None] /\ pending = [o \in Objects |-> {}]
        /\ expired = [o \in Objects |-> FALSE] /\ behind = [o \in Objects |-> FALSE]
        /\ chk = [o \in Objects |-> 0] /\ mine = [d \in Deploys |-> [o \in Objects |-> None]]

Refs == {d \in Deploys : phase[d] \in {"refresh", "remanifest", "retained"}}
InFlight == {d \in Deploys : phase[d] \in {"manifest", "uploaded"}}
Max(S) == CHOOSE v \in S : \A w \in S : w <= v

\* A put of `o` by `d`. Under its "create" bug it stores nothing new when a version exists.
Put(d, o, bug) == /\ next[o] <= MaxVersion
                  /\ IF Bug = bug /\ versions[o] # {}
                        THEN UNCHANGED <<versions, next>>
                        ELSE /\ versions' = [versions EXCEPT ![o] = @ \cup {next[o]}]
                             /\ next' = [next EXCEPT ![o] = @ + 1]
                  /\ mine' = IF Split THEN [mine EXCEPT ![d][o] = next[o]] ELSE mine
                  /\ UNCHANGED <<late, copy, gc>>
\* Publish, step 1: the manifest, so bytes are never stored without one.
PutManifest(d) == /\ phase[d] = "none" /\ phase' = [phase EXCEPT ![d] = "manifest"]
                  /\ Put(d, "manifest", "create-manifest")
\* Step 2: the bytes.
Upload(d) == /\ phase[d] = "manifest" /\ phase' = [phase EXCEPT ![d] = "uploaded"]
             /\ Put(d, "bytes", "create")
\* Step 3: the ref key commits at the writer. A late publish then puts both again. Bug "no-refresh" does not.
Retain(d) == /\ phase[d] = "uploaded" /\ lag' = TRUE
             /\ phase' = [phase EXCEPT ![d] = IF d \in late /\ Bug # "no-refresh" THEN "refresh" ELSE "retained"]
             /\ UNCHANGED <<late, versions, next, mine, seen, view, gc>>
PutManifestAgain(d) == /\ phase[d] = "refresh" /\ phase' = [phase EXCEPT ![d] = "remanifest"]
                       /\ Put(d, "manifest", "create-manifest")
UploadAgain(d) == /\ phase[d] = "remanifest" /\ phase' = [phase EXCEPT ![d] = "retained"]
                  /\ Put(d, "bytes", "create")
Fail(d) == /\ d \in InFlight /\ phase' = [phase EXCEPT ![d] = "failed"]
           /\ UNCHANGED <<late, versions, next, mine, copy, gc>>
\* A publish that died after its ref key is released like any other.
Release(d) == /\ d \in Refs /\ phase' = [phase EXCEPT ![d] = "released"] /\ lag' = TRUE
              /\ UNCHANGED <<late, versions, next, mine, seen, view, gc>>
\* The GC holder's copy catches up with the writer, all at once or not at all (a stalled stream).
CatchUp == /\ seen' = Refs /\ lag' = FALSE /\ behind' = [o \in Objects |-> FALSE]
           /\ UNCHANGED <<phase, late, versions, next, mine, memo, pending, expired, chk>>
Apply == view = "ok" /\ lag /\ CatchUp /\ UNCHANGED view
\* A rebuild or a handoff empties the copy, whose revision still looks current; later it is whole again.
Lose(v) == /\ view = "ok" /\ view' = v /\ seen' = {}
           /\ UNCHANGED <<phase, late, versions, next, mine, lag, gc>>
Restore == /\ view # "ok" /\ view' = "ok" /\ CatchUp
           \* A quarantined copy fails the first gate, so it may be whole again before that.
           /\ Bug = "slow" \/ \A o \in Objects : chk[o] <= IF view = "moved" THEN 0 ELSE 1
\* The holder's copy names no ref key: it records the version of `o` current now.
Record(o) == /\ memo[o] = None /\ seen = {} /\ versions[o] # {}
             /\ memo' = [memo EXCEPT ![o] = Max(versions[o])] /\ pending' = [pending EXCEPT ![o] = InFlight]
             /\ UNCHANGED <<phase, late, versions, next, mine, copy, expired, behind, chk>>
\* The grace ends: the publishes still in flight are late. Bug "no-grace" ends it before they can tell.
Expire(o) == /\ memo[o] # None /\ ~expired[o]
             /\ late' = IF Bug = "no-grace" THEN late ELSE late \cup (pending[o] \cap InFlight)
             /\ expired' = [expired EXCEPT ![o] = TRUE] /\ behind' = [behind EXCEPT ![o] = lag]
             /\ pending' = [pending EXCEPT ![o] = {}]
             /\ UNCHANGED <<phase, versions, next, mine, copy, memo, chk>>
Clear(o) == /\ memo' = [memo EXCEPT ![o] = None] /\ pending' = [pending EXCEPT ![o] = {}]
            /\ expired' = [expired EXCEPT ![o] = FALSE] /\ behind' = [behind EXCEPT ![o] = FALSE]
\* Split's checks. 1 is the proof, 2 and 4 the health gate, 3 and 5 a read; ownership is Delete's. One that fails starts
\* over. Bug "one-read" skips 4 and 5.
Passes(o, n) == CASE n = 1 -> ~behind[o]
                  [] n \in {2, 4} -> view # "rebuilding"
                  [] n \in {3, 5} -> seen = {}
Check(o) == /\ Split /\ memo[o] # None /\ expired[o]
            /\ \/ /\ chk[o] < 5 /\ (chk[o] = 0 => Passes(o, 1))
                  /\ chk' = [chk EXCEPT ![o] = IF ~Passes(o, @ + 1) THEN 0
                                               ELSE IF @ = 2 /\ Bug = "one-read" THEN 5 ELSE @ + 1]
               \/ chk[o] = 5 /\ view = "moved" /\ chk' = [chk EXCEPT ![o] = 0]
            /\ UNCHANGED <<phase, late, versions, next, mine, copy, memo, pending, expired, behind>>
\* The holder deletes the recorded version. Bug "stale" skips the freshness proof; "unversioned" deletes them all.
Checked(o) == IF Split THEN chk[o] = 5 /\ view # "moved"
              ELSE /\ seen = {} /\ (Bug = "stale" \/ ~behind[o])
                   /\ view = "ok" \/ (view = "rebuilding" /\ Bug = "ungated") \/ (view = "moved" /\ Bug = "unowned")
Delete(o) == /\ memo[o] # None /\ expired[o] /\ Checked(o)
             /\ versions' = [versions EXCEPT ![o] = IF Bug = "unversioned" THEN {} ELSE @ \ {memo[o]}]
             /\ Clear(o) /\ chk' = [chk EXCEPT ![o] = 0]
             /\ UNCHANGED <<phase, late, next, mine, copy>>
\* Split's other holder takes a version no publish needs, or its grace outlasts a publish in flight.
Needs(d) == phase[d] = "retained" \/ (phase[d] = "uploaded" /\ d \notin late)
Other == /\ Split
         /\ \/ \E v \in versions["bytes"] : /\ \A d \in Deploys : Needs(d) => mine[d]["bytes"] # v
                                            /\ versions' = [versions EXCEPT !["bytes"] = @ \ {v}] /\ late' = late
            \/ \E d \in InFlight \ late : late' = late \cup {d} /\ versions' = versions
         /\ UNCHANGED <<phase, next, mine, copy, gc>>
\* A ref key reappeared, or the holder stopped owning the range: the memo goes.
Forget(o) == /\ memo[o] # None /\ chk[o] = 0 /\ Clear(o)
             /\ UNCHANGED <<phase, late, versions, next, mine, copy, chk>>

Next == \/ \E d \in Deploys : \/ PutManifest(d) \/ Upload(d) \/ Retain(d) \/ PutManifestAgain(d) \/ UploadAgain(d)
                               \/ Fail(d) \/ Release(d)
        \/ Apply \/ Lose("rebuilding") \/ Lose("moved") \/ Restore
        \/ \E o \in (IF Split THEN {"bytes"} ELSE Objects) : Record(o) \/ Expire(o) \/ Check(o) \/ Delete(o) \/ Forget(o)
        \/ Other
Spec == Init /\ [][Next]_vars
DeployPerms == Permutations(Deploys)

TypeOK == /\ phase \in [Deploys -> {"none", "manifest", "uploaded", "refresh", "remanifest", "retained", "failed",
                                   "released"}]
          /\ late \subseteq Deploys /\ view \in {"ok", "rebuilding", "moved"}
          /\ versions \in [Objects -> SUBSET (1..MaxVersion)] /\ next \in [Objects -> 1..MaxVersion + 1]
          /\ lag \in BOOLEAN /\ behind \in [Objects -> BOOLEAN] /\ expired \in [Objects -> BOOLEAN]
          /\ seen \subseteq Deploys /\ memo \in [Objects -> 0..MaxVersion] /\ pending \in [Objects -> SUBSET Deploys]
          /\ chk \in [Objects -> 0..5] /\ mine \in [Deploys -> [Objects -> 0..MaxVersion]]
\* S3 keeps the artifact while a publish that is done retains it, or one that is not late has uploaded it and not yet
\* written its ref key.
Kept == (\E d \in Deploys : \/ phase[d] = "retained"
                            \/ phase[d] = "uploaded" /\ d \notin late) => versions["bytes"] # {}
\* And its manifest, from the moment a publish has put it.
ManifestKept == (\E d \in Deploys : \/ phase[d] \in {"remanifest", "retained"}
                                    \/ phase[d] \in {"manifest", "uploaded"} /\ d \notin late) => versions["manifest"] # {}
\* Split: no delete takes a version a publish still needs, so no other holder's can make this one's unsafe.
Own == Split => \A d \in Deploys : Needs(d) => mine[d]["bytes"] \in versions["bytes"]
\* Reachability (scripts/tlc.sh expects each violated). Reclaims: the GC reclaims both objects of an artifact a
\* deployment released, with no publish that failed, so the orphan sweep cannot be what reclaimed it. Sweeps: it reclaims
\* both objects of an orphan nothing ever retained. Strands: it reclaims the manifest of a publish that died before its
\* bytes. Outlasts: a late publish finishes after the collector took what it had put.
\* Deletes, with Split: every check can pass.
Gone == \A o \in Objects : versions[o] = {}
Reclaims == ~(Gone /\ (\E d \in Deploys : phase[d] = "released")
                   /\ \A e \in Deploys : phase[e] # "failed")
Sweeps == ~(Gone /\ next["bytes"] > 1 /\ \A d \in Deploys : phase[d] \in {"none", "failed"})
Strands == ~(Gone /\ next["bytes"] = 1 /\ next["manifest"] > 1)
Outlasts == ~(\E d \in late : phase[d] = "retained" /\ versions["bytes"] = {next["bytes"] - 1}
                              /\ \A e \in Deploys \ {d} : phase[e] = "none")
Deletes == ~(\E o \in Objects : ENABLED Delete(o))
=============================================================================
