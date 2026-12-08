----------------------------- MODULE placement -----------------------------
EXTENDS Naturals, FiniteSets
\* #127 / S-19: which moves the relay's `assign` (crates/relay/src/placement.rs) starts from published load and flush
\* lag. membership.tla and handoff.tla let the assigner write any plan within their rules and check the handoff that
\* completes it; this model checks the choice: the cap on moving ranges, failure-domain spread, and that a range does
\* not come back to a member that gave it away while the published reports stay the same.
\*
\* Ranges are units no split can narrow (one hot actor, or a range one hash wide): the case where a move can overshoot.
\* Each has a published load w (what `RangeSize.load` sums to) and, possibly, a lag report from its maintainer (a ready
\* owner whose `RangeSize.lag_ms` is over FLUSH_LAG_MS). Reports change at any time, so a plan may act on stale ones.
\* Every member is eligible with the same capacity, so each target is Replicas * total / |Nodes|. Bands are percentages
\* (Fill < Trigger, B-15's FILL and TRIGGER) and comparisons are scaled to integers, so they are exact.
\*
\* One plan step is one of `assign`'s moves; the call makes several, and handoffs may complete between calls, so
\* interleaving steps with Ready and Drop covers both. Rebalance takes any member under its target as the recipient,
\* where `assign` takes the least loaded: a superset. Repair (missing owners, duplicated domains) is not modelled here.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
CONSTANTS Units, Replicas, MaxW, Changes, MaxMoving, Fill, Trigger, Bug
VARIABLES own, w, lag, left, changes
vars == <<own, w, lag, left, changes>>

Nodes == 1..3
\* Members 1 and 2 share a failure domain.
Domain(n) == IF n = 3 THEN "b" ELSE "a"
None == 0

Holders(r) == {n \in Nodes : own[r][n] \in {"ready", "populating"}}
Spread(S) == Cardinality({Domain(n) : n \in S})
Moving == {r \in Units : \E n \in Nodes : own[r][n] \in {"populating", "leaving"}}
AllReady(r) == \A n \in Nodes : own[r][n] \in {"ready", "none"}
Sum(f, S) == LET F[T \in SUBSET S] == IF T = {} THEN 0 ELSE LET x == CHOOSE x \in T : TRUE IN f[x] + F[T \ {x}]
             IN F[S]
\* A member's load counts what it holds and is taking, not what it is handing off (`holds` in placement.rs).
Load(n) == Sum([r \in Units |-> IF n \in Holders(r) THEN w[r] ELSE 0], Units)
\* load / target compared with pct / 100, scaled by 100 * total * Replicas.
Total == Replicas * Sum(w, Units)
Over(n, pct) == 100 * Cardinality(Nodes) * Load(n) > pct * Total
Under(n, pct) == 100 * Cardinality(Nodes) * Load(n) < pct * Total
Cap == Cardinality(Moving) < MaxMoving \/ Bug = "no-cap"

\* `donor_range`: d's ready range for u, taken whole only if it fits `piece`: u ends at most Fill over its target and d
\* at most Fill under. The code's piece is at least one weight unit; weights there are scaled by LOAD_SCALE (or are hash
\* spans), so that floor is a rounding, left out here where one unit is a whole range.
Fits(r, d, u) == LET s == 100 * Cardinality(Nodes) IN
                 /\ s * (Load(u) + w[r]) <= (100 + Fill) * Total
                 /\ s * (Load(d) - w[r]) >= (100 - Fill) * Total

Init == /\ own \in [Units -> {o \in [Nodes -> {"none", "ready"}] :
                                Cardinality({n \in Nodes : o[n] = "ready"}) = Replicas}]
        /\ w \in [Units -> 0..MaxW]
        /\ lag = [r \in Units |-> None]
        /\ left = [r \in Units |-> {}]
        /\ changes = 0

\* A new report: any range's load changes, at most Changes times so the state space stays finite. A member that gave
\* a range away may then take it back.
Report(r, x) == /\ changes < Changes /\ w[r] # x
                /\ w' = [w EXCEPT ![r] = x] /\ changes' = changes + 1
                /\ left' = [s \in Units |-> {}]
                /\ UNCHANGED <<own, lag>>
\* The maintainer of a ready range reports its flush lag over the bound. Any ready owner may be the maintainer.
Lag(r, n) == /\ AllReady(r) /\ own[r][n] = "ready" /\ lag[r] = None
             /\ lag' = [lag EXCEPT ![r] = n]
             /\ left' = [s \in Units |-> {}]
             /\ UNCHANGED <<own, w, changes>>

\* `rebalance`: d is over its target and u under, and one of them is past Trigger. The range must keep its spread.
Rebalance(r, d, u) ==
    /\ Cap /\ AllReady(r) /\ own[r][d] = "ready" /\ own[r][u] = "none" /\ w[r] > 0
    /\ Over(d, 100) /\ Under(u, 100) /\ (Under(u, 100 - Trigger) \/ Over(d, 100 + Trigger))
    /\ (Fits(r, d, u) \/ Bug = "whole")
    /\ Spread((Holders(r) \ {d}) \cup {u}) >= Spread(Holders(r))
    /\ own' = [own EXCEPT ![r][d] = "leaving", ![r][u] = "populating"]
    /\ left' = [left EXCEPT ![r] = @ \cup {d}]
    /\ UNCHANGED <<w, lag, changes>>

\* `relieve`: a lagging maintainer of an all-ready range hands it to the least-loaded non-owner that spreads it furthest,
\* never less than the maintainer did, if it fits the band as a rebalance move must (user decision 2026-12-05). Bug
\* "narrow" takes any non-owner (the code before 98cdc80); bug "unfit" moves it whatever it weighs, which lets the next
\* plan hand it back and the lag return (found by this model).
Moves(r, u) ==
    LET d == lag[r]
        others == Holders(r) \ {d}
        far == {v \in Nodes \ Holders(r) :
                    \A x \in Nodes \ Holders(r) : Spread(others \cup {v}) >= Spread(others \cup {x})}
        \* Of those, the least loaded (ties in either order).
        best == {v \in far : \A x \in far : Load(v) <= Load(x)}
    IN /\ \/ Bug = "narrow"
          \/ u \in best /\ Spread(others \cup {u}) >= Spread(Holders(r))
       /\ (Fits(r, d, u) \/ Bug = "unfit")
Relieve(r, u) ==
    LET d == lag[r] IN
    /\ Cap /\ d # None /\ AllReady(r) /\ own[r][d] = "ready" /\ own[r][u] = "none" /\ Moves(r, u)
    /\ own' = [own EXCEPT ![r][d] = "leaving", ![r][u] = "populating"]
    /\ lag' = [lag EXCEPT ![r] = None]
    /\ left' = [left EXCEPT ![r] = @ \cup {d}]
    /\ UNCHANGED <<w, changes>>
\* Otherwise nothing moves and the lag stays reported. A split in place would not help: `merges` rejoins neighbours with
\* the same owners on the next quiet pass. The units here cannot narrow, so a smaller part that fits is not modelled.

\* The handoff (handoff.tla) completes: a populating owner becomes ready; once none is populating, leaving ones go.
Ready(r, n) == /\ own[r][n] = "populating"
               /\ own' = [own EXCEPT ![r][n] = "ready"]
               /\ UNCHANGED <<w, lag, left, changes>>
Drop(r) == /\ \A n \in Nodes : own[r][n] # "populating"
           /\ \E n \in Nodes : own[r][n] = "leaving"
           /\ own' = [own EXCEPT ![r] = [n \in Nodes |-> IF @[n] = "leaving" THEN "none" ELSE @[n]]]
           /\ UNCHANGED <<w, lag, left, changes>>

Next == \/ \E r \in Units, x \in 0..MaxW : Report(r, x)
        \/ \E r \in Units, n \in Nodes : Lag(r, n) \/ Relieve(r, n) \/ Ready(r, n)
        \/ \E r \in Units, d, u \in Nodes : Rebalance(r, d, u)
        \/ \E r \in Units : Drop(r)
Spec == Init /\ [][Next]_vars

TypeOK == /\ own \in [Units -> [Nodes -> {"none", "populating", "ready", "leaving"}]]
          /\ w \in [Units -> 0..MaxW] /\ lag \in [Units -> Nodes \cup {None}]
          /\ left \in [Units -> SUBSET Nodes] /\ changes \in 0..Changes
\* At most MaxMoving ranges are in handoff at once, counting those already moving.
MovingCap == Cardinality(Moving) <= MaxMoving
\* Every range keeps its replicas.
Replicated == \A r \in Units : Cardinality(Holders(r)) = Replicas
\* No move narrows a range's failure domains.
SpreadKept == [][\A r \in Units : Spread(Holders(r)') >= Spread(Holders(r))]_vars
\* While the reports stay the same, no range goes back to a member that gave it away: no range moves twice in a row.
NoReturn == \A r \in Units : \A n \in left[r] : n \notin Holders(r)
=============================================================================
