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
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
\* "redeploy" lets a deploy claim a deleted record; "unchecked" lets a deploy go live without its pending record;
\* "delete-active" deletes the active deployment; "activate-any" activates a record that is not live; "remove" has a
\* delete remove the record after its release, so the ID can be deployed again while another delete still releases.
EXTENDS FiniteSets
CONSTANTS Deployers, Deleters, Files, Bug
\* `marked` is history: some delete has marked the record deleted.
VARIABLES state, active, held, dpc, dsent, xpc, xsent, marked
vars == <<state, active, held, dpc, dsent, xpc, xsent, marked>>

Init == /\ state = "none" /\ active = FALSE /\ held = {}
        /\ dpc = [d \in Deployers |-> "claim"] /\ dsent = [d \in Deployers |-> {}]
        /\ xpc = [x \in Deleters |-> "mark"] /\ xsent = [x \in Deleters |-> {}]
        /\ marked = FALSE

\* The deploy's first transaction: a deleted record refuses it, a live one needs no publish.
Claim(d) == /\ dpc[d] = "claim"
            /\ IF state = "deleted" /\ Bug # "redeploy"
                  THEN dpc' = [dpc EXCEPT ![d] = "done"] /\ UNCHANGED state
               ELSE IF state = "live"
                  THEN dpc' = [dpc EXCEPT ![d] = "finalize"] /\ UNCHANGED state
               ELSE state' = "pending" /\ dpc' = [dpc EXCEPT ![d] = "publish"]
            /\ UNCHANGED <<active, held, dsent, xpc, xsent, marked>>
Publish(d, f) == /\ dpc[d] = "publish" /\ f \notin dsent[d]
                 /\ held' = held \cup {f}
                 /\ dsent' = [dsent EXCEPT ![d] = @ \cup {f}]
                 /\ dpc' = [dpc EXCEPT ![d] = IF dsent'[d] = Files THEN "finalize" ELSE "publish"]
                 /\ UNCHANGED <<state, active, xpc, xsent, marked>>
\* The deploy's last transaction: live only from its own pending or live record, and active when asked.
Finalize(d) == /\ dpc[d] = "finalize"
               /\ dpc' = [dpc EXCEPT ![d] = "done"]
               /\ IF state \in {"pending", "live"} \/ Bug = "unchecked"
                     THEN state' = "live" /\ \E activate \in BOOLEAN : active' = (active \/ activate)
                     ELSE UNCHANGED <<state, active>>
               /\ UNCHANGED <<held, dsent, xpc, xsent, marked>>

\* The delete's transaction: refused while the deployment is active, otherwise the record becomes deleted, also
\* when there was none yet.
Mark(x) == /\ xpc[x] = "mark"
           /\ IF active /\ Bug # "delete-active"
                 THEN xpc' = [xpc EXCEPT ![x] = "done"] /\ UNCHANGED state
                 ELSE state' = "deleted" /\ xpc' = [xpc EXCEPT ![x] = "release"]
           /\ marked' = (marked \/ state' = "deleted")
           /\ UNCHANGED <<active, held, dpc, dsent, xsent>>
Release(x, f) == /\ xpc[x] = "release" /\ f \notin xsent[x]
                 /\ held' = held \ {f}
                 /\ xsent' = [xsent EXCEPT ![x] = @ \cup {f}]
                 /\ xpc' = [xpc EXCEPT ![x] = IF xsent'[x] # Files THEN "release"
                                             ELSE IF Bug = "remove" THEN "remove" ELSE "done"]
                 /\ UNCHANGED <<state, active, dpc, dsent, marked>>
Remove(x) == /\ xpc[x] = "remove"
             /\ state' = "none" /\ xpc' = [xpc EXCEPT ![x] = "done"]
             /\ UNCHANGED <<active, held, dpc, dsent, xsent, marked>>

\* A rollback or a deploy of this Worker's other deployments moves the active pointer here or away, and deleting the
\* Worker (`delete_worker`, S-13) removes it.
Activate == /\ state = "live" \/ Bug = "activate-any"
            /\ active' = TRUE
            /\ UNCHANGED <<state, held, dpc, dsent, xpc, xsent, marked>>
Move == /\ active /\ active' = FALSE
        /\ UNCHANGED <<state, held, dpc, dsent, xpc, xsent, marked>>

KillDeploy(d) == /\ dpc[d] # "done" /\ dpc' = [dpc EXCEPT ![d] = "done"]
                 /\ UNCHANGED <<state, active, held, dsent, xpc, xsent, marked>>
KillDelete(x) == /\ xpc[x] # "done" /\ xpc' = [xpc EXCEPT ![x] = "done"]
                 /\ UNCHANGED <<state, active, held, dpc, dsent, xsent, marked>>

Next == \/ \E d \in Deployers : Claim(d) \/ Finalize(d) \/ KillDeploy(d) \/ \E f \in Files : Publish(d, f)
        \/ \E x \in Deleters : Mark(x) \/ Remove(x) \/ KillDelete(x) \/ \E f \in Files : Release(x, f)
        \/ Activate \/ Move
Spec == Init /\ [][Next]_vars

TypeOK == /\ state \in {"none", "pending", "live", "deleted"} /\ active \in BOOLEAN /\ held \subseteq Files
          /\ marked \in BOOLEAN
          /\ dpc \in [Deployers -> {"claim", "publish", "finalize", "done"}]
          /\ xpc \in [Deleters -> {"mark", "release", "remove", "done"}]
          /\ dsent \in [Deployers -> SUBSET Files] /\ xsent \in [Deleters -> SUBSET Files]
\* Gateways serve only live records: every file of one is held.
LiveHeld == state = "live" => held = Files
\* The active pointer only names a live record.
ActiveLive == active => state = "live"
\* A deleted record stays deleted.
DeletedFinal == marked => state = "deleted"
\* Reachability (scripts/tlc.sh): a deployment does become active.
NeverActive == ~active
=============================================================================
