------------------------------ MODULE relays ------------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
\* The single shared Relay.Session transport implements these transitions.
\* Removing the superseded B-10 wire service does not add a second delivery path.
\* The pushed range set and its directory revision come from the same atomic applied snapshot.
\* #22 / B-21: one stream per dataset and range carries every namespace of the dataset, each
\* with its own revisions. The relay pushes whether the subscriber owns the range; dropping it
\* is the revoke, and the subscriber deletes the range.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
CONSTANTS MaxRevision, QueueLimit, Namespaces, Bug
VARIABLES head, applied, queued, connected, cached, boundary, pinned, staging, retained, projected,
          pending, ready, assigned, frames, following, reported, lost, target, known, goal
vars == <<head, applied, queued, connected, cached, boundary, pinned, staging, retained, projected,
          pending, ready, assigned, frames, following, reported, lost, target, known, goal>>
\* #76 / B-09c: a revision is one event that may change many keys. Odd revisions change only keys outside the
\* range, so the range receives coverage alone; even ones are bulks that change keys on both sides. The relay sends
\* the range exactly its own operations of a revision, possibly none.
Ops(r) == IF r % 2 = 1 THEN {"out"} ELSE {"in", "out"}
Filtered(r) == IF Bug = "unfiltered" THEN Ops(r)
               ELSE IF Bug = "first-key" /\ Cardinality(Ops(r)) > 1 THEN {}
               ELSE Ops(r) \cap {"in"}
\* The range's operations a receiver at revision a has applied.
Expected(a) == {<<r, "in">> : r \in {s \in 1..a : "in" \in Ops(s)}}
\* pinned: the source holds valid recovery leases. pending: an installed baseline awaits the
\* source's recovered confirmation; it is persisted with the installed state.
\* assigned: what the relay last pushed. frames: pushes the subscriber has not processed.
\* following: the subscriber follows the range. reported: the relay told the publisher the
\* subscriber is ready, which the directory keeps until the range is revoked. lost: the subscriber
\* has no baseline of the range: it is new here, or local storage was recreated empty (#23 / B-22 rebuild) or replaced.
\* target: the head when the baseline installed. The source confirms recovery once the receiver applied
\* through it; later revisions are the ordinary live tail. Waiting for the live head instead never ends
\* while writes keep arriving faster than acknowledgements return, and the recovery holds its relay slot
\* meanwhile (#77 / B-58, VOPR seed 229).
\* known: whether the relay's head of the namespace came from the writer over its current upstream follow, and so
\* counts for readiness. Otherwise it holds at most a lower bound, such as the end of its replay log (#224).
\* goal: the relay's readiness target, the head it knew when it first counted this stream after its last baseline. It outlives
\* that knowledge: a subscriber that reaches it has everything the writer had committed then. NoGoal: none fixed yet.
NoGoal == MaxRevision + 1
Unset == [n \in Namespaces |-> NoGoal]
Caught == \A n \in Namespaces : applied[n] = head[n]
Sent(n) == applied[n] + Cardinality({i \in 1..Len(queued) : queued[i].ns = n})
Init == /\ head = [n \in Namespaces |-> 0] /\ applied = [n \in Namespaces |-> 0]
        /\ queued = <<>> /\ connected = TRUE
        /\ cached = [n \in Namespaces |-> {}] /\ retained = [n \in Namespaces |-> {}]
        /\ projected = [n \in Namespaces |-> {}]
        /\ boundary = [n \in Namespaces |-> 0] /\ pinned = FALSE /\ staging = FALSE
        /\ pending = FALSE /\ ready = FALSE
        /\ assigned = FALSE /\ frames = <<>> /\ following = FALSE /\ reported = FALSE
        /\ lost = FALSE /\ target = [n \in Namespaces |-> 0] /\ known = [n \in Namespaces |-> FALSE]
        /\ goal = Unset
Commit(n) == /\ head[n] < MaxRevision /\ head' = [head EXCEPT ![n] = @ + 1]
             /\ cached' = [cached EXCEPT ![n] = @ \cup {head[n] + 1}]
             /\ retained' = [retained EXCEPT ![n] = @ \cup {head[n] + 1}]
             /\ ready' = FALSE
             /\ UNCHANGED <<applied, queued, connected, boundary, pinned, staging, projected, pending,
                            assigned, frames, following, reported, lost, target, known, goal>>
\* Coverage of each namespace travels in order; namespaces interleave.
Send(n) == /\ connected /\ following /\ ~staging /\ Sent(n) < head[n]
           /\ Len(queued) < QueueLimit
           /\ Sent(n) + 1 \in cached[n] \cup retained[n]
           /\ LET r == Sent(n) + IF Bug = "skip" THEN 2 ELSE 1
              IN queued' = Append(queued, [ns |-> n, r |-> r, ops |-> Filtered(r)])
           /\ UNCHANGED <<head, applied, connected, cached, boundary, pinned, staging, retained, projected,
                          pending, ready, assigned, frames, following, reported, lost, target, known, goal>>
\* A receiver whose storage was lost drains coverage until a fresh baseline installs.
ApplyCoverage == LET q == Head(queued) IN
                 /\ ~lost /\ Len(queued) > 0 /\ q.r = applied[q.ns] + 1
                 /\ applied' = [applied EXCEPT ![q.ns] = q.r] /\ queued' = Tail(queued)
                 /\ projected' = IF Bug = "payload" THEN projected
                                 ELSE [projected EXCEPT ![q.ns] = @ \cup {<<q.r, k>> : k \in q.ops}]
                 /\ UNCHANGED <<head, connected, cached, boundary, pinned, staging, retained, pending, ready,
                                assigned, frames, following, reported, lost, target, known, goal>>
\* Disconnect aborts staging and releases the leases; an unconfirmed install stays pending.
\* Unprocessed pushes are lost; the next session starts with the full pushed set.
Disconnect == /\ connected /\ connected' = FALSE /\ queued' = <<>>
              /\ pinned' = FALSE /\ staging' = FALSE /\ ready' = FALSE /\ frames' = <<>> /\ goal' = Unset
              /\ UNCHANGED <<head, applied, cached, boundary, retained, projected, pending,
                             assigned, following, reported, lost, target, known>>
Reconnect == /\ ~connected /\ connected' = TRUE /\ frames' = <<assigned>>
             /\ UNCHANGED <<head, applied, queued, cached, boundary, pinned, staging, retained, projected,
                            pending, ready, assigned, following, reported, lost, target, known, goal>>
\* The leases expire without a disconnect; an unfinished transfer aborts.
ExpireLease == /\ pinned /\ pinned' = FALSE /\ staging' = (Bug = "lease" /\ staging)
               /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, retained, projected, pending,
                              ready, assigned, frames, following, reported, lost, target, known, goal>>
Evict(n) == /\ \E r \in cached[n] : cached' = [cached EXCEPT ![n] = @ \ {r}]
            /\ UNCHANGED <<head, applied, queued, connected, boundary, pinned, staging, retained, projected,
                           pending, ready, assigned, frames, following, reported, lost, target, known, goal>>
GC(n) == /\ \E r \in retained[n] : /\ (~pinned \/ r <= boundary[n] \/ Bug = "gc")
                                    /\ retained' = [retained EXCEPT ![n] = @ \ {r}]
         /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, pinned, staging, projected,
                        pending, ready, assigned, frames, following, reported, lost, target, known, goal>>
\* One transfer covers the range in every namespace, each at its own boundary.
BeginBootstrap == /\ connected /\ following /\ ~staging /\ boundary' = head
                  /\ staging' = TRUE /\ pinned' = TRUE /\ queued' = <<>> /\ ready' = FALSE
                  /\ goal' = Unset
                  /\ UNCHANGED <<head, applied, cached, retained, connected, projected, pending,
                                 assigned, frames, following, reported, lost, target, known>>
\* Validated atomic installation of every namespace. It does not confirm recovery.
InstallValidated == /\ staging /\ pinned /\ \A n \in Namespaces : boundary[n] >= applied[n]
                    /\ applied' = boundary /\ staging' = FALSE /\ pending' = TRUE /\ target' = head
                    /\ projected' = [n \in Namespaces |-> Expected(boundary[n])] /\ lost' = FALSE
                    /\ UNCHANGED <<head, queued, connected, cached, boundary, pinned, retained, ready,
                                   assigned, frames, following, reported, known, goal>>
\* The source's recovered Range: catch-up through the target was acknowledged under valid leases. Bug
\* "untargeted" confirms the baseline alone.
Confirm == /\ connected /\ pinned /\ pending /\ ~staging /\ ~lost
           /\ (\A n \in Namespaces : applied[n] >= target[n]) \/ Bug = "untargeted"
           /\ pending' = FALSE /\ pinned' = FALSE
           /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, staging, retained, projected, ready,
                          assigned, frames, following, reported, lost, target, known, goal>>
\* Local storage is recreated empty for a rebuild. The receiver keeps its cursors but abandons any transfer
\* and must install and confirm a fresh validated baseline before it is ready again.
LoseLocal == /\ lost' = TRUE /\ projected' = [n \in Namespaces |-> {}] /\ queued' = <<>>
             /\ staging' = FALSE /\ pending' = (Bug # "lost" \/ pending) /\ ready' = FALSE
             /\ goal' = Unset
             /\ UNCHANGED <<head, applied, connected, cached, boundary, pinned, retained,
                            assigned, frames, following, reported, target, known>>
\* The node restarts on an empty disk while the directory still lists it (#225). It cannot tell the range from a new one,
\* so both start with a recovery. Bug "fresh" opens a range without a stored position as valid at revision 0.
ReplaceDisk == /\ following /\ applied' = [n \in Namespaces |-> 0] /\ projected' = [n \in Namespaces |-> {}]
               /\ lost' = (Bug # "fresh") /\ pending' = (Bug # "fresh")
               /\ connected' = FALSE /\ queued' = <<>> /\ frames' = <<>> /\ pinned' = FALSE /\ staging' = FALSE
               /\ ready' = FALSE /\ goal' = Unset
               /\ UNCHANGED <<head, cached, boundary, retained, assigned, following, reported, target, known>>
\* The receiver's local readiness check.
BecomeReady == /\ connected /\ following /\ ~staging /\ (~pending \/ Bug = "unconfirmed") /\ Caught /\ ~ready /\ ready' = TRUE
               /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, pinned, staging, retained,
                              projected, pending, assigned, frames, following, reported, lost, target, known, goal>>
\* The relay pushes the range (the directory made the subscriber an owner) or drops it (the
\* directory removed it). Either clears the reported readiness of the earlier assignment.
Assign == /\ connected /\ ~assigned /\ Len(frames) < QueueLimit
          /\ assigned' = TRUE /\ frames' = Append(frames, TRUE) /\ reported' = FALSE
          /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, pinned, staging, retained,
                         projected, pending, ready, following, lost, target, known, goal>>
Revoke == /\ connected /\ assigned /\ Len(frames) < QueueLimit
          /\ assigned' = FALSE /\ frames' = Append(frames, FALSE) /\ reported' = (Bug = "report" /\ reported)
          /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, pinned, staging, retained,
                         projected, pending, ready, following, lost, target, known, goal>>
\* The subscriber processes pushes in order. A revoke (confirmed against its own directory
\* view, membership.tla) deletes the range. A range it does not follow yet starts with a recovery (#225).
Receive == /\ frames # <<>> /\ frames' = Tail(frames)
           /\ IF Head(frames)
              THEN /\ following' = TRUE
                   /\ lost' = (lost \/ (~following /\ Bug # "fresh"))
                   /\ pending' = (pending \/ (~following /\ Bug # "fresh"))
                   /\ UNCHANGED <<applied, queued, pinned, staging, projected, ready, target, goal>>
              ELSE /\ following' = FALSE /\ queued' = <<>>
                   /\ applied' = [n \in Namespaces |-> 0] /\ projected' = [n \in Namespaces |-> {}]
                   /\ pinned' = FALSE /\ staging' = FALSE /\ pending' = FALSE /\ ready' = FALSE
                   /\ lost' = FALSE /\ target' = [n \in Namespaces |-> 0] /\ goal' = Unset
           /\ UNCHANGED <<head, connected, cached, boundary, retained, assigned, reported, known>>
\* The directory re-cuts the range and the subscriber keeps this part (#219): its coverage only if that was validated.
\* An untrusted part stays untrusted and recovers. The old range's transfer is abandoned, and a part cut during one is
\* untrusted too. The relay still reports the subscriber, which owned the whole range. Bug "launder" takes an untrusted
\* part without data for a new range, valid at revision 0.
Split == LET launder == Bug = "launder" /\ (pending \/ lost) /\ \A n \in Namespaces : projected[n] = {} IN
         /\ connected /\ following /\ queued' = <<>> /\ staging' = FALSE /\ pinned' = FALSE /\ ready' = FALSE
         /\ goal' = Unset
         /\ IF launder THEN /\ applied' = [n \in Namespaces |-> 0] /\ pending' = FALSE /\ lost' = FALSE
                       ELSE pending' = (pending \/ staging) /\ UNCHANGED <<applied, lost>>
         /\ UNCHANGED <<head, connected, cached, boundary, retained, projected, assigned, frames, following,
                        reported, target, known>>
\* The relay restarts or loses its upstream: it no longer knows any head. A subscriber already reported stays so,
\* and a target already fixed stays. A restart also ends the session (Disconnect), and the target with it.
LoseSource == /\ known # [n \in Namespaces |-> FALSE] /\ known' = [n \in Namespaces |-> FALSE]
              /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, pinned, staging, retained,
                             projected, pending, ready, assigned, frames, following, reported, lost, target, goal>>
\* The upstream announces the writer's head, 0 for a namespace without writes; deliveries keep it current.
Hear(n) == /\ ~known[n] /\ known' = [known EXCEPT ![n] = TRUE]
           /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, pinned, staging, retained,
                          projected, pending, ready, assigned, frames, following, reported, lost, target, goal>>
\* The relay fixes the subscriber's target for a namespace once no push or baseline is open, and only from a head it knows.
\* Bug "unheard" takes an unknown head for 0, and "floor" takes the end of the relay's cache for it.
Floor(n) == IF cached[n] = {} THEN 0 ELSE CHOOSE r \in cached[n] : \A s \in cached[n] : s <= r
Counts == connected /\ assigned /\ frames = <<>> /\ ~staging /\ ~pending /\ ~reported
Fix(n) == /\ Counts /\ goal[n] = NoGoal /\ (known[n] \/ Bug \in {"unheard", "floor"})
          /\ goal' = [goal EXCEPT ![n] = IF known[n] THEN head[n] ELSE IF Bug = "unheard" THEN 0 ELSE Floor(n)]
          /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, pinned, staging, retained,
                         projected, pending, ready, assigned, frames, following, reported, lost, target, known>>
\* The relay's readiness, shared with the publisher: every target is fixed and reached, also after the relay lost its
\* upstream, counting only acknowledgements sent after the subscriber processed every push. Bug "early" does not wait for
\* the acknowledgements. A reported subscriber needs no target any more.
Report == /\ Counts /\ \A n \in Namespaces : applied[n] >= goal[n] \/ (Bug = "early" /\ goal[n] # NoGoal)
          /\ reported' = TRUE /\ goal' = Unset
          /\ UNCHANGED <<head, applied, queued, connected, cached, boundary, pinned, staging, retained,
                         projected, pending, ready, assigned, frames, following, lost, target, known>>
Next == \/ \E n \in Namespaces : Commit(n) \/ Send(n) \/ Evict(n) \/ GC(n) \/ Hear(n) \/ Fix(n)
        \/ ApplyCoverage \/ Disconnect \/ Reconnect \/ ExpireLease
        \/ BeginBootstrap \/ InstallValidated \/ Confirm \/ BecomeReady
        \/ Assign \/ Revoke \/ Receive \/ Report \/ LoseLocal \/ ReplaceDisk \/ Split \/ LoseSource
Spec == Init /\ [][Next]_vars
TypeOK == /\ \A n \in Namespaces : applied[n] \in 0..head[n] /\ head[n] \in 0..MaxRevision
                                   /\ cached[n] \subseteq 1..head[n]
          /\ Len(queued) <= QueueLimit /\ Len(frames) <= QueueLimit
          /\ known \in [Namespaces -> BOOLEAN] /\ goal \in [Namespaces -> 0..NoGoal]
          /\ pending \in BOOLEAN /\ ready \in BOOLEAN /\ reported \in BOOLEAN /\ lost \in BOOLEAN
OrderedCoverage == \A i \in 1..Len(queued) :
                    queued[i].r = applied[queued[i].ns]
                                  + Cardinality({j \in 1..i : queued[j].ns = queued[i].ns})
ProtectedBootstrap == staging => pinned
ProtectedTail == pinned => \A n \in Namespaces : (boundary[n]+1..head[n]) \subseteq retained[n]
\* Applied payload matches covered progress exactly: nothing missing, stale, resurrected or outside the range.
GapFreeApply == ~lost => \A n \in Namespaces : projected[n] = Expected(applied[n])
ReadyAfterConfirmation == ready => (connected /\ following /\ ~staging /\ ~pending /\ Caught)
\* A reported subscriber still follows the range it was assigned: it has not deleted it.
ReportedHolds == reported => (assigned /\ following)
\* Nothing is served from lost storage before its fresh baseline is installed and confirmed.
ReadyNotLost == ready => ~lost
\* A confirmed baseline released its leases only after the tail they protected was applied.
ConfirmedThroughTarget == (following /\ ~pending /\ ~lost) => \A n \in Namespaces : applied[n] >= target[n]
\* A target is the writer's head when it was fixed, and a subscriber becomes reported only once it applied every namespace
\* through its target (#224).
ReportedCaughtUp == [][/\ \A n \in Namespaces : (goal[n] = NoGoal /\ goal'[n] # NoGoal) => goal'[n] = head[n]
                       /\ (~reported /\ reported') => \A n \in Namespaces : applied[n] >= goal[n]]_vars
=============================================================================
