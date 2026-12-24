---------------------------- MODULE queue ----------------------------
(* One queue actor and its deliveries (S-12, #120; crates/compute/src/builtin/queue.rs).

   The actor's rows are durable: a committed send, lease or report survives its holder. A delivery is a task outside the
   actor, lost with its host at any time. Time is abstract: a lease may expire at any time, and its delivery may
   still report afterwards, late. A dead-letter queue may send a message back, as two queues can be each other's.
   Not modelled: retention, delays and backoffs, batching by size, a consumer or dead-letter queue taken off the record
   (spent messages without a dead-letter queue are deleted), and what the dead-letter queue itself does. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Messages, MaxRetries, MaxToken, Bug

VARIABLES
  status,    \* "unsent", "ready", "leased", "dead", "moving" (dead and leased) or "gone" in the queue
  attempts,
  lease,     \* whether the current token's lease is held
  token,
  inflight,  \* deliveries that have not reported
  alarm,     \* whether an alarm is set
  consumed,  \* messages the consumer acknowledged
  moved      \* messages the dead-letter queue holds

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
                 ELSE IF dead THEN "moving" ELSE "leased"
         st == [m \in Messages |-> IF m \in batch THEN next ELSE status[m]]
     IN /\ batch # {}
        /\ status' = st
        /\ attempts' = [m \in Messages |-> IF m \in batch /\ ~dead THEN attempts[m] + 1 ELSE attempts[m]]
        /\ lease' = TRUE /\ token' = token + 1
        /\ inflight' = inflight \cup {[token |-> token + 1, batch |-> batch, dead |-> dead, done |-> FALSE, late |-> FALSE]}
        /\ alarm' = (Bug # "no-expiry-alarm")
  /\ UNCHANGED <<consumed, moved>>

\* A leased message that was not acknowledged.
Failed(m) == IF attempts[m] > MaxRetries THEN "dead" ELSE "ready"

\* Settles whatever is leased: `acked` goes, the rest failed.
Settle(acked) ==
  [m \in Messages |->
     IF status[m] \notin {"leased", "moving"} THEN status[m]
     ELSE IF m \in acked THEN "gone"
     ELSE Failed(m)]

\* The dead-letter queue commits a move, before its source hears of it.
Move(d) ==
  /\ d \in inflight /\ d.dead /\ ~d.done
  /\ inflight' = (inflight \ {d}) \cup {[d EXCEPT !.done = TRUE]}
  /\ moved' = moved \cup d.batch
  /\ UNCHANGED <<status, attempts, lease, token, alarm, consumed>>

\* The dead-letter queue sends `m` back, and forgets it once this queue committed that. A row still dead here, its
\* move's report outstanding, starts over as a new message.
Return(m) ==
  /\ m \in moved
  /\ moved' = moved \ {m}
  /\ LET fresh == status[m] = "gone" \/ (status[m] \in {"dead", "moving"} /\ Bug # "return-ignored")
         st == IF fresh THEN [status EXCEPT ![m] = "ready"] ELSE status
     IN /\ status' = st
        /\ attempts' = IF fresh THEN [attempts EXCEPT ![m] = 0] ELSE attempts
        /\ alarm' = Due(st, lease)
  /\ UNCHANGED <<lease, token, inflight, consumed>>

\* A task answers. A failed move acknowledges nothing.
Report(d, acked) ==
  /\ d \in inflight
  /\ d.dead => acked = IF d.done THEN d.batch ELSE {}
  /\ inflight' = inflight \ {d}
  /\ consumed' = IF d.dead THEN consumed ELSE consumed \cup acked
  /\ IF (lease /\ d.token = token) \/ Bug = "stale-report-accepted"
     THEN /\ status' = Settle(acked) /\ lease' = FALSE /\ alarm' = Due(Settle(acked), FALSE)
     ELSE UNCHANGED <<status, lease, alarm>>
  /\ UNCHANGED <<attempts, token, moved>>

\* A delivery that ran nothing answers: its messages keep their attempt.
Refuse(d) ==
  /\ d \in inflight /\ ~d.dead
  /\ inflight' = inflight \ {d}
  /\ IF lease /\ d.token = token
     THEN LET st == [m \in Messages |-> IF status[m] = "leased" THEN "ready" ELSE status[m]]
          IN /\ status' = st /\ lease' = FALSE /\ alarm' = Due(st, FALSE)
             /\ attempts' = [m \in Messages |-> IF status[m] = "leased" THEN attempts[m] - 1 ELSE attempts[m]]
     ELSE UNCHANGED <<status, attempts, lease, alarm>>
  /\ UNCHANGED <<token, consumed, moved>>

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
  \/ \E m \in Messages : Send(m) \/ Return(m)
  \/ Pick
  \/ Expire
  \/ \E d \in inflight : Lose(d) \/ Move(d) \/ Refuse(d) \/ \E acked \in SUBSET d.batch : Report(d, acked)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ status \in [Messages -> {"unsent", "ready", "leased", "dead", "moving", "gone"}]
  /\ attempts \in [Messages -> 0..(MaxRetries + 1)]
  /\ lease \in BOOLEAN /\ alarm \in BOOLEAN /\ token \in 0..MaxToken

\* A committed send is still held, or the consumer acknowledged it, or the dead-letter queue has it.
NoneLost == \A m \in Messages : status[m] = "gone" => m \in consumed \cup moved

AttemptsBounded == \A m \in Messages : attempts[m] <= MaxRetries + 1

\* Only its own report or its expiry ends the current delivery's lease.
CurrentHoldsLease == \A d \in inflight : d.token = token /\ ~d.late => lease

\* Whatever there is to do, an alarm is set for it.
NeverForgotten == Due(status, lease) => alarm
=============================================================================
