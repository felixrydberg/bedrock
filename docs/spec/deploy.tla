---------------------------- MODULE deploy ----------------------------
\* #97 / B-50: one deployment's record in Quicksilver and its files in the CDN, changed by concurrent deploys,
\* deletes and activations of the deploy control plane (crates/lib/src/deploy.rs). Each Quicksilver step is one
\* If-Match transaction on the namespace head (cell.tla, raft_writer.tla), so it is atomic here. CDN publishes and
\* releases are not: they land a file at a time, and a caller that stopped waiting can still be landing them. Any
\* caller can stop after any step (a kill); a rerun is another caller.
\*
\* The record is `pending` while its files may be publishing, `live` once they are all held, and `deleted` before
\* any release. `deleted` is final, so no release can run under a later deploy of the same ID.
\*
\* An activation (#303) first has a Compute host start the live deployment, without a request, and moves the active
\* pointer in a later transaction. A record never changes while it is live, so what a host found holds until then; the
\* record can still be deleted in between. Whether the script can start is the deployment's own property here: hosts of
\* different runtime versions are not modelled.
\*
\* Names (#305). Two tenants want one Worker name. A claim is one transaction over the plain name and the tenant's own
\* unique one: it returns the one the tenant holds, else takes the first that is free. The deployment is tenant 1's and
\* keeps the address `at` that its first transaction found claimed. Freeing a name is the last step of deleting a Worker,
\* refused while it has an active deployment. Every change of the active pointer, and every new claim, gives the claim a
\* fresh activation ID. The deployment's first transaction records the ID it found, and its deploy, however often it is
\* rerun, activates only while the ID is still that one. Only whether they differ matters, so no ID is modelled: `stale` is
\* whether the recorded one differs. An explicit activation (a rollback) reads the ID and activates in one step here.
\*
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
\* "redeploy" lets a deploy claim a deleted record; "unchecked" lets a deploy go live without its pending record;
\* "delete-active" deletes the active deployment; "activate-any" activates a record that is not live;
\* "activate-unstarted" activates without waiting for a host to start it; "remove" has a delete remove the record after
\* its release, so the ID can be deployed again while another delete still releases; "claim-blind" takes the plain name
\* without checking that it is still free; "claim-first-free" takes a free name before looking for the one held;
\* "activate-unowned" activates at an address another tenant may have claimed since; "free-active" frees the name of a
\* Worker with an active deployment; "reread" has a rerun record the activation ID it finds.
EXTENDS Naturals, FiniteSets
CONSTANTS Deployers, Deleters, Files, Bug
\* `marked` is history: some delete has marked the record deleted. `starts` is whether the script can start, and
\* `started` whether a host has started it.
\* `names` is what each tenant holds: "plain" is one name for both, "unique" the tenant's own. `picked` is a blind claim's
\* read, for its bug only. `moved` is history: the pointer or the claim changed since the deployment's first transaction,
\* and `replaced`: a deploy activated over such a change.
VARIABLES state, active, held, dpc, dsent, xpc, xsent, marked, starts, started,
          names, picked, at, stale, moved, replaced
claims == <<names, picked, at, stale, moved, replaced>>
vars == <<state, active, held, dpc, dsent, xpc, xsent, marked, starts, started, claims>>

Tenants == {1, 2}
Owned == at \in names[1]

Init == /\ state = "none" /\ active = FALSE /\ held = {}
        /\ dpc = [d \in Deployers |-> "claim"] /\ dsent = [d \in Deployers |-> {}]
        /\ xpc = [x \in Deleters |-> "mark"] /\ xsent = [x \in Deleters |-> {}]
        /\ marked = FALSE /\ starts \in BOOLEAN /\ started = FALSE
        /\ names = [t \in Tenants |-> {}] /\ picked = [t \in Tenants |-> FALSE] /\ at = "none"
        /\ stale = FALSE /\ moved = FALSE /\ replaced = FALSE

PlainFree == \A t \in Tenants : "plain" \notin names[t]
\* One transaction. A tenant that holds a name keeps it, also when the plain one is free again.
Name(t) == /\ names[t] = {} \/ Bug = "claim-first-free"
           /\ names' = [names EXCEPT ![t] = @ \cup {IF PlainFree THEN "plain" ELSE "unique"}]
           /\ UNCHANGED <<state, active, held, dpc, dsent, xpc, xsent, marked, starts, started, picked, at, stale, moved,
                          replaced>>
Pick(t) == /\ Bug = "claim-blind" /\ names[t] = {} /\ PlainFree /\ picked' = [picked EXCEPT ![t] = TRUE]
           /\ UNCHANGED <<state, active, held, dpc, dsent, xpc, xsent, marked, starts, started, names, at, stale, moved,
                          replaced>>
Take(t) == /\ picked[t] /\ picked' = [picked EXCEPT ![t] = FALSE] /\ names' = [names EXCEPT ![t] = {"plain"}]
           /\ UNCHANGED <<state, active, held, dpc, dsent, xpc, xsent, marked, starts, started, at, stale, moved, replaced>>
\* The last step of deleting a tenant's Worker. A later claim of the name gets a fresh activation ID.
Free(t) == /\ names[t] # {}
           /\ t # 1 \/ ~active \/ Bug = "free-active"
           /\ names' = [names EXCEPT ![t] = {}]
           /\ IF t = 1 /\ at # "none" THEN stale' = TRUE /\ moved' = TRUE ELSE UNCHANGED <<stale, moved>>
           /\ UNCHANGED <<state, active, held, dpc, dsent, xpc, xsent, marked, starts, started, picked, at, replaced>>

\* The deploy's first transaction: refused at an address the tenant does not hold and for a deleted record, and a live one
\* needs no publish. The first one records the address and the activation ID.
Claim(d) == /\ dpc[d] = "claim"
            /\ LET first == at = "none"
                   where == IF first /\ names[1] # {} THEN CHOOSE n \in names[1] : TRUE ELSE at
               IN IF where \notin names[1] \/ (state = "deleted" /\ Bug # "redeploy")
                     THEN dpc' = [dpc EXCEPT ![d] = "done"] /\ UNCHANGED <<state, claims>>
                     ELSE /\ at' = where
                          /\ stale' = (stale /\ Bug # "reread")
                          /\ IF state = "live"
                                THEN dpc' = [dpc EXCEPT ![d] = "finalize"] /\ UNCHANGED state
                                ELSE state' = "pending" /\ dpc' = [dpc EXCEPT ![d] = "publish"]
                          /\ UNCHANGED <<names, picked, moved, replaced>>
            /\ UNCHANGED <<active, held, dsent, xpc, xsent, marked, starts, started>>
Publish(d, f) == /\ dpc[d] = "publish" /\ f \notin dsent[d]
                 /\ held' = held \cup {f}
                 /\ dsent' = [dsent EXCEPT ![d] = @ \cup {f}]
                 /\ dpc' = [dpc EXCEPT ![d] = IF dsent'[d] = Files THEN "finalize" ELSE "publish"]
                 /\ UNCHANGED <<state, active, xpc, xsent, marked, starts, started, claims>>
\* The deploy makes the record live only from its own pending or live record. When asked, it then activates; one that was
\* not asked stops there (KillDeploy).
Finalize(d) == /\ dpc[d] = "finalize"
               /\ IF state \in {"pending", "live"} \/ Bug = "unchecked"
                     THEN state' = "live" /\ dpc' = [dpc EXCEPT ![d] = "activate"]
                     ELSE UNCHANGED state /\ dpc' = [dpc EXCEPT ![d] = "done"]
               /\ UNCHANGED <<active, held, dsent, xpc, xsent, marked, starts, started, claims>>

\* The delete's transaction: refused while the deployment is active, otherwise the record becomes deleted, also
\* when there was none yet.
Mark(x) == /\ xpc[x] = "mark"
           /\ IF active /\ Bug # "delete-active"
                 THEN xpc' = [xpc EXCEPT ![x] = "done"] /\ UNCHANGED state
                 ELSE state' = "deleted" /\ xpc' = [xpc EXCEPT ![x] = "release"]
           /\ marked' = (marked \/ state' = "deleted")
           /\ UNCHANGED <<active, held, dpc, dsent, xsent, starts, started, claims>>
Release(x, f) == /\ xpc[x] = "release" /\ f \notin xsent[x]
                 /\ held' = held \ {f}
                 /\ xsent' = [xsent EXCEPT ![x] = @ \cup {f}]
                 /\ xpc' = [xpc EXCEPT ![x] = IF xsent'[x] # Files THEN "release"
                                             ELSE IF Bug = "remove" THEN "remove" ELSE "done"]
                 /\ UNCHANGED <<state, active, dpc, dsent, marked, starts, started, claims>>
Remove(x) == /\ xpc[x] = "remove"
             /\ state' = "none" /\ xpc' = [xpc EXCEPT ![x] = "done"]
             /\ UNCHANGED <<active, held, dpc, dsent, xsent, marked, starts, started, claims>>

\* A host starts the live deployment. One whose script cannot start is never activated.
Start == /\ state = "live" /\ starts /\ started' = TRUE
         /\ UNCHANGED <<state, active, held, dpc, dsent, xpc, xsent, marked, starts, claims>>
CanActivate == /\ state = "live" \/ Bug = "activate-any"
               /\ Owned \/ (Bug = "activate-unowned" /\ at # "none")
\* The deploy's activation: refused once the activation ID changed, unless the deployment is the active one already.
DeployActivate(d) == /\ dpc[d] = "activate" /\ dpc' = [dpc EXCEPT ![d] = "done"]
                     /\ IF CanActivate /\ (active \/ ~stale)
                           THEN /\ started \/ Bug = "activate-unstarted"
                                /\ active' = TRUE /\ stale' = TRUE /\ moved' = TRUE
                                /\ replaced' = (replaced \/ (~active /\ moved))
                           ELSE UNCHANGED <<active, stale, moved, replaced>>
                     /\ UNCHANGED <<state, held, dsent, xpc, xsent, marked, starts, started, names, picked, at>>
\* A rollback moves the active pointer here. One of the Worker's other deployments, or deleting the Worker
\* (`delete_worker`, S-13), moves it away, also before this one was active.
Activate == /\ CanActivate
            /\ started \/ Bug = "activate-unstarted"
            /\ active' = TRUE /\ stale' = TRUE /\ moved' = TRUE
            /\ UNCHANGED <<state, held, dpc, dsent, xpc, xsent, marked, starts, started, names, picked, at, replaced>>
Move == /\ at # "none" /\ active' = FALSE /\ stale' = TRUE /\ moved' = TRUE
        /\ UNCHANGED <<state, held, dpc, dsent, xpc, xsent, marked, starts, started, names, picked, at, replaced>>

KillDeploy(d) == /\ dpc[d] # "done" /\ dpc' = [dpc EXCEPT ![d] = "done"]
                 /\ UNCHANGED <<state, active, held, dsent, xpc, xsent, marked, starts, started, claims>>
KillDelete(x) == /\ xpc[x] # "done" /\ xpc' = [xpc EXCEPT ![x] = "done"]
                 /\ UNCHANGED <<state, active, held, dpc, dsent, xsent, marked, starts, started, claims>>

Next == \/ \E d \in Deployers : Claim(d) \/ Finalize(d) \/ DeployActivate(d) \/ KillDeploy(d) \/ \E f \in Files : Publish(d, f)
        \/ \E x \in Deleters : Mark(x) \/ Remove(x) \/ KillDelete(x) \/ \E f \in Files : Release(x, f)
        \/ \E t \in Tenants : Name(t) \/ Pick(t) \/ Take(t) \/ Free(t)
        \/ Start \/ Activate \/ Move
Spec == Init /\ [][Next]_vars

TypeOK == /\ state \in {"none", "pending", "live", "deleted"} /\ active \in BOOLEAN /\ held \subseteq Files
          /\ marked \in BOOLEAN /\ starts \in BOOLEAN /\ started \in BOOLEAN
          /\ dpc \in [Deployers -> {"claim", "publish", "finalize", "activate", "done"}]
          /\ xpc \in [Deleters -> {"mark", "release", "remove", "done"}]
          /\ dsent \in [Deployers -> SUBSET Files] /\ xsent \in [Deleters -> SUBSET Files]
          /\ names \in [Tenants -> SUBSET {"plain", "unique"}] /\ picked \in [Tenants -> BOOLEAN]
          /\ at \in {"none", "plain", "unique"} /\ stale \in BOOLEAN /\ moved \in BOOLEAN /\ replaced \in BOOLEAN
\* Gateways serve only live records: every file of one is held.
LiveHeld == state = "live" => held = Files
\* The active pointer only names a live record.
ActiveLive == active => state = "live"
\* A deployment that cannot start never becomes active.
ActiveStarts == active => starts
\* A deleted record stays deleted.
DeletedFinal == marked => state = "deleted"
\* Two tenants never hold one address.
DistinctNames == \E t \in Tenants : "plain" \notin names[t]
\* A tenant's Worker has one address, so deploying again keeps it.
OneAddress == \A t \in Tenants : Cardinality(names[t]) <= 1
\* What serves at an address is its holder's.
ActiveOwned == active => Owned
\* A deploy, also a repeated one, never replaces what was activated since its first transaction.
NoReplace == ~replaced
\* Reachability (scripts/tlc.sh): a deployment does become active, and a second tenant gets a unique name.
NeverActive == ~active
NeverUnique == "unique" \notin names[2]
=============================================================================
