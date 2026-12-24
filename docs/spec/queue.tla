---------------------------- MODULE queue ----------------------------
(* One queue actor and its deliveries (S-12, #120; crates/compute/src/builtin/queue.rs).

   The actor's rows are durable: a committed send, lease or report survives its holder. A delivery is a task outside the
   actor, lost with its host at any time. Time is abstract: a lease may expire at any time, and its delivery may
   still report afterwards, late. Retention, delays and batching by size are not modelled. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Messages, MaxRetries, MaxToken, Bug

VARIABLES
  status,    \* "unsent", "ready", "leased", "dead" or "gone" in the queue
  attempts,
  lease,     \* whether the current token's lease is held
  token,
  inflight,  \* deliveries that have not reported
  alarm,     \* whether an alarm is set
  consumed,  \* messages the consumer acknowledged
  moved      \* messages the dead-letter queue committed

vars == <<status, attempts, lease, token, inflight, alarm, consumed, moved>>

Init ==
  /\ status = [m \in Messages |-> "unsent"]
  /\ attempts = [m \in Messages |-> 0]
  /\ lease = FALSE /\ token = 0 /\ inflight = {} /\ alarm = FALSE
  /\ consumed = {} /\ moved = {}

In(s) == {m \in Messages : status[m] = s}

\* What the alarm is after a commit that left the queue with `st` and `l`.
Due(st, l) == l \/ \E m \in Messages : st[m] \in {"ready", "dead"}

Send(m) ==
  /\ status[m] = "unsent"
  /\ status' = [status EXCEPT ![m] = "ready"]
  /\ alarm' = TRUE
  /\ UNCHANGED <<attempts, lease, token, inflight, consumed, moved>>

Pick ==
  /\ alarm /\ ~lease /\ token < MaxToken
  /\ LET dead == In("dead") # {}
         batch == IF dead THEN In("dead") ELSE In("ready")
         next == IF (Bug = "delete-on-lease" /\ ~dead) \/ (Bug = "dlq-delete-first" /\ dead) THEN "gone"
                 ELSE "leased"
         st == [m \in Messages |-> IF m \in batch THEN next ELSE status[m]]
     IN /\ batch # {}
        /\ status' = st
        /\ attempts' = [m \in Messages |-> IF m \in batch /\ ~dead THEN attempts[m] + 1 ELSE attempts[m]]
        /\ lease' = TRUE /\ token' = token + 1
        /\ inflight' = inflight \cup {[token |-> token + 1, batch |-> batch, dead |-> dead, late |-> FALSE]}
        /\ alarm' = (Bug # "no-expiry-alarm")
  /\ UNCHANGED <<consumed, moved>>

\* A leased message that was not acknowledged.
Failed(m) == IF attempts[m] > MaxRetries THEN "dead" ELSE "ready"

\* Settles whatever is leased: `acked` goes, the rest failed.
Settle(acked) ==
  [m \in Messages |->
     IF status[m] # "leased" THEN status[m]
     ELSE IF m \in acked THEN "gone"
     ELSE Failed(m)]

\* A task answers. The dead-letter queue has committed a move before its source hears of it.
Report(d, acked) ==
  /\ d \in inflight
  /\ inflight' = inflight \ {d}
  /\ consumed' = IF d.dead THEN consumed ELSE consumed \cup acked
  /\ moved' = IF d.dead THEN moved \cup acked ELSE moved
  /\ IF (lease /\ d.token = token) \/ Bug = "stale-report-accepted"
     THEN /\ status' = Settle(acked) /\ lease' = FALSE /\ alarm' = Due(Settle(acked), FALSE)
     ELSE UNCHANGED <<status, lease, alarm>>
  /\ UNCHANGED <<attempts, token>>

\* A task's host dies, or its report never arrives.
Lose(d) ==
  /\ d \in inflight
  /\ inflight' = inflight \ {d}
  /\ UNCHANGED <<status, attempts, lease, token, alarm, consumed, moved>>

Expire ==
  /\ alarm /\ lease
  /\ inflight' = {IF d.token = token THEN [d EXCEPT !.late = TRUE] ELSE d : d \in inflight}
  /\ status' = Settle({}) /\ lease' = FALSE /\ alarm' = Due(Settle({}), FALSE)
  /\ UNCHANGED <<attempts, token, consumed, moved>>

Next ==
  \/ \E m \in Messages : Send(m)
  \/ Pick
  \/ Expire
  \/ \E d \in inflight : Lose(d) \/ \E acked \in SUBSET d.batch : Report(d, acked)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ status \in [Messages -> {"unsent", "ready", "leased", "dead", "gone"}]
  /\ lease \in BOOLEAN /\ alarm \in BOOLEAN /\ token \in 0..MaxToken

\* A committed send is still held, or the consumer acknowledged it, or the dead-letter queue has it.
NoneLost == \A m \in Messages : status[m] = "gone" => m \in consumed \cup moved

AttemptsBounded == \A m \in Messages : attempts[m] <= MaxRetries + 1

\* Only its own report or its expiry ends the current delivery's lease.
CurrentHoldsLease == \A d \in inflight : d.token = token /\ ~d.late => lease

\* Whatever there is to do, an alarm is set for it.
NeverForgotten == Due(status, lease) => alarm
=============================================================================
