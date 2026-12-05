------------------------------ MODULE freshness ------------------------------
EXTENDS Naturals, Sequences, FiniteSets
\* #140 / B-57b, §4 decision 15: a Gateway proves its copy of a namespace current by asking its relay for the writer's
\* head. Each relay asks upward on demand, merges the asks that wait on it and reuses an answer for up to Reuse ticks;
\* each answer carries its age. An asker measures age from when it sent the ask the answer names, so a tier adds both
\* the time it held an answer and its round trip, and no clocks are compared. The Gateway accepts while some proof is
\* younger than Bound and it has applied that proof's head: then it holds every write the writer had committed Bound
\* ticks ago (FailClosed). A relay cut off from its parent, or any lost or delayed message, can only age the proofs out.
\* Levels: 0 is the writer, 1..N the relays (1 below the writer), N + 1 the Gateway. Freshness asks and answers never
\* advance applied state, like Tick: data flows down `data` on its own, possibly not at all.
\* Time is relative: every timestamp is an age that Tick advances, capped at Bound, where nothing counts any more. So the
\* state space is finite while behaviors run for ever. An ask is named by its age, which the answer echoes and which
\* ages with it; a message older than Bound is dropped, as are the asks it could answer, since no answer to them could
\* count. A message that never arrives is a lost one; no fairness is assumed.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
CONSTANTS N, MaxHead, Bound, Reuse, Bug
ASSUME Reuse < Bound
G == N + 1
Relays == 1..N
Askers == 1..G
Age == 0..Bound
None == Bound + 1
VARIABLES writes, data, asks, answers, waiting, outstanding, cache, proofs
vars == <<writes, data, asks, answers, waiting, outstanding, cache, proofs>>
\* writes[s]: how long ago the writer committed sequence s. data[l]: the head level l has received, data[0] the
\* writer's; data[G] is the Gateway's applied revision. asks: in flight from `from` to from - 1, `sent` ago. answers: in
\* flight to `to`, answering the ask sent `sent` ago with the writer's `head` and its `age` when the answer left.
\* waiting[r]: the newest ask from below that relay r answers when its own ask is answered, or None. outstanding[l]:
\* asks level l sent and has had no answer to, by age. cache[r]: a relay's latest answer, its age on arrival and how
\* long the relay has held it. proofs: the Gateway's answers, each with how long ago the writer's head can have been read.
Cap(x) == IF x > Bound THEN Bound ELSE x
Older(S) == {Cap(x + 1) : x \in S} \ {Bound}
Init == /\ writes = <<>> /\ data = [l \in 0..G |-> 0] /\ asks = {} /\ answers = {}
        /\ waiting = [r \in Relays |-> None] /\ outstanding = [l \in Askers |-> {}]
        /\ cache = [r \in Relays |-> [ok |-> FALSE, head |-> 0, age |-> 0, held |-> 0]]
        /\ proofs = {}
Tick == /\ writes' = [s \in DOMAIN writes |-> Cap(writes[s] + 1)]
        /\ asks' = {[a EXCEPT !.sent = @ + 1] : a \in {x \in asks : x.sent + 1 < Bound}}
        /\ answers' = {[m EXCEPT !.sent = @ + 1] : m \in {x \in answers : x.sent + 1 < Bound}}
        /\ waiting' = [r \in Relays |-> IF waiting[r] + 1 < Bound THEN waiting[r] + 1 ELSE None]
        /\ outstanding' = [l \in Askers |-> Older(outstanding[l])]
        /\ cache' = [r \in Relays |-> [cache[r] EXCEPT !.held = IF @ < Reuse THEN @ + 1 ELSE Reuse]]
        /\ proofs' = {[p EXCEPT !.age = @ + 1] : p \in {x \in proofs : x.age + 1 < Bound}}
        /\ UNCHANGED data
Write == /\ Len(writes) < MaxHead /\ writes' = Append(writes, 0)
         /\ data' = [data EXCEPT ![0] = Len(writes) + 1]
         /\ UNCHANGED <<asks, answers, waiting, outstanding, cache, proofs>>
\* Level l receives the next event from its parent's copy.
Flow(l) == /\ data[l] < data[l - 1] /\ data' = [data EXCEPT ![l] = data[l] + 1]
           /\ UNCHANGED <<writes, asks, answers, waiting, outstanding, cache, proofs>>
\* The Gateway polls, at most once a tick.
Poll == /\ 0 \notin outstanding[G]
        /\ asks' = asks \cup {[from |-> G, sent |-> 0]}
        /\ outstanding' = [outstanding EXCEPT ![G] = @ \cup {0}]
        /\ UNCHANGED <<writes, data, answers, waiting, cache, proofs>>
Answer(to, sent, head, age) == [to |-> to, sent |-> sent, head |-> head, age |-> Cap(age)]
\* The writer answers from its live head.
Writer == /\ \E a \in asks :
                /\ a.from = 1
                /\ asks' = asks \ {a}
                /\ answers' = answers \cup {Answer(1, a.sent, Len(writes), 0)}
          /\ UNCHANGED <<writes, data, waiting, outstanding, cache, proofs>>
\* Relay r receives an ask from below. It reuses an answer held less than Reuse, adding the time it held it; otherwise
\* the newest ask waits, and an ask goes upward unless one went less than Reuse ago. Never its own head, which cannot
\* reveal a stopped parent.
Ask(r) == \E a \in asks :
            /\ a.from = r + 1
            /\ asks' = (asks \ {a}) \cup
                 IF Bug # "own-head" /\ ~(cache[r].ok /\ cache[r].held < Reuse)
                    /\ ~\E i \in outstanding[r] : i < Reuse
                 THEN {[from |-> r, sent |-> 0]} ELSE {}
            /\ IF Bug = "own-head"
                 THEN /\ answers' = answers \cup {Answer(r + 1, a.sent, data[r], 0)}
                      /\ UNCHANGED <<waiting, outstanding>>
               ELSE IF cache[r].ok /\ cache[r].held < Reuse
                 THEN /\ answers' = answers \cup {Answer(r + 1, a.sent, cache[r].head,
                                        cache[r].age + IF Bug = "no-age" THEN 0 ELSE cache[r].held)}
                      /\ UNCHANGED <<waiting, outstanding>>
               ELSE /\ waiting' = [waiting EXCEPT ![r] = IF a.sent < @ THEN a.sent ELSE @]
                    /\ outstanding' = [outstanding EXCEPT ![r] =
                         IF \E i \in @ : i < Reuse THEN @ ELSE @ \cup {0}]
                    /\ UNCHANGED answers
            /\ UNCHANGED <<writes, data, cache, proofs>>
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
\* An answer's age on arrival at level l: its age when sent, plus the round trip since its ask left.
Arrived(m, l) == Cap(m.age + IF Bug = "no-rtt" THEN 0
                             ELSE IF Bug = "no-id" THEN Min(outstanding[l]) ELSE m.sent)
\* Relay r receives an answer to one of its asks, caches it and answers the ask waiting on it.
Receive(r) == \E m \in answers :
                /\ m.to = r /\ m.sent \in outstanding[r]
                /\ LET age == Arrived(m, r) IN
                   /\ cache' = [cache EXCEPT ![r] = [ok |-> TRUE, head |-> m.head, age |-> age, held |-> 0]]
                   /\ answers' = (answers \ {m}) \cup
                        IF waiting[r] = None THEN {} ELSE {Answer(r + 1, waiting[r], m.head, age)}
                /\ waiting' = [waiting EXCEPT ![r] = None]
                /\ outstanding' = [outstanding EXCEPT ![r] = @ \ {m.sent}]
                /\ UNCHANGED <<writes, data, asks, proofs>>
\* The Gateway receives an answer: the writer's head was m.head no longer ago than its age on arrival.
Prove == \E m \in answers :
            /\ m.to = G /\ m.sent \in outstanding[G]
            /\ proofs' = IF Arrived(m, G) < Bound
                           THEN proofs \cup {[head |-> m.head, age |-> Arrived(m, G)]} ELSE proofs
            /\ answers' = answers \ {m}
            /\ outstanding' = [outstanding EXCEPT ![G] = @ \ {m.sent}]
            /\ UNCHANGED <<writes, data, asks, waiting, cache>>
Next == \/ Tick \/ Write \/ Poll \/ Writer \/ Prove
        \/ \E l \in 1..G : Flow(l)
        \/ \E r \in Relays : Ask(r) \/ Receive(r)
Spec == Init /\ [][Next]_vars
\* The Gateway accepts keys: a proof younger than Bound whose head it has applied.
Fresh == \E p \in proofs : p.head <= data[G] \/ Bug = "head-only"
TypeOK == /\ writes \in Seq(Age) /\ Len(writes) <= MaxHead /\ data \in [0..G -> 0..MaxHead]
          /\ \A a \in asks : a.from \in Askers /\ a.sent \in Age
          /\ \A m \in answers : m.to \in Askers /\ m.sent \in Age /\ m.head \in 0..MaxHead /\ m.age \in Age
          /\ \A l \in Askers : outstanding[l] \subseteq Age
          /\ waiting \in [Relays -> Age \cup {None}]
          /\ \A p \in proofs : p.head \in 0..MaxHead /\ p.age < Bound
\* Copies only trail their parents, whatever freshness does.
Trails == \A l \in 1..G : data[l] <= data[l - 1]
\* An accepting Gateway holds every write the writer had committed Bound ticks ago (a proof of age a is a head read
\* during the tick a ticks ago, so it covers the writes of earlier ticks).
FailClosed == Fresh => data[G] >= Cardinality({s \in DOMAIN writes : writes[s] = Bound})
\* Reachability: a Gateway can be fresh after a write (TLC must find this violated, so FailClosed is not vacuous).
NeverFreshAfterWrite == ~(Fresh /\ data[G] > 0)
=============================================================================
