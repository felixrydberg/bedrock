------------------------------ MODULE cdn_idle ------------------------------
EXTENDS Naturals
\* #92 / B-44: when the holders of an artifact's range drop a retained artifact nobody uses, and when they fetch it
\* again (`cdn.md` §3). Each holder records its own uses. One that has none within the window asks the others; the
\* artifact goes idle there only when every other holder answers and none used it within the window. A restarted holder
\* has lost its record: until it has been up for a window it answers "unsure", which keeps what the asker holds and
\* brings nothing back. What it misses itself it fetches when the others cannot answer (Repair), as it may
\* have lost its cache. Once out, an artifact stays out until a use or a restart of that holder. Time is Pass: a window goes by for everyone.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol. "no-ask" drops
\* without asking; "silent" takes an unreachable holder for agreement; "forget" takes an unsure answer for agreement;
\* "refetch" takes an unsure or missing answer for a use.
CONSTANTS Nodes, MaxRestarts, Bug
VARIABLES record, held, out, up, restarts, dropped, refetched
vars == <<record, held, out, up, restarts, dropped, refetched>>
\* record: what a holder knows of its own uses: "recent", "old" (none within the window) or "unsure" (restarted within
\* it). held: the holders with the bytes. out: those that found it idle. up: the reachable holders. dropped: the holder
\* that last dropped it had a peer with a use within the window it could have asked. refetched: one fetched an idle
\* artifact although nobody used it since. lost uses (a holder that used it and then restarted) count as used.
Init == /\ record = [n \in Nodes |-> [own |-> "recent", real |-> "recent"]]
        /\ held = Nodes /\ out = {} /\ up = Nodes /\ restarts = 0 /\ dropped = FALSE /\ refetched = FALSE

Own(n) == record[n].own
\* A read or a new ref key at `n`: it is in use here, and fetched if missing. real is the same without the loss of a
\* restart, for the invariants only.
Use(n) == /\ n \in up /\ record' = [record EXCEPT ![n] = [own |-> "recent", real |-> "recent"]]
          /\ out' = out \ {n} /\ held' = held \cup {n}
          /\ UNCHANGED <<up, restarts, dropped, refetched>>
Pass == /\ record' = [n \in Nodes |-> [own |-> "old", real |-> "old"]]
        /\ UNCHANGED <<held, out, up, restarts, dropped, refetched>>
\* A restart keeps the cache and forgets the record and what was out.
Restart(n) == /\ restarts < MaxRestarts /\ restarts' = restarts + 1
              /\ record' = [record EXCEPT ![n].own = "unsure"] /\ out' = out \ {n}
              /\ UNCHANGED <<held, up, dropped, refetched>>
Reach(n) == /\ up' = IF n \in up THEN up \ {n} ELSE up \cup {n}
            /\ UNCHANGED <<record, held, out, restarts, dropped, refetched>>

Others(n) == Nodes \ {n}
Asks(n) == IF Bug = "no-ask" THEN {} ELSE Others(n) \cap up
Silent(n) == Bug \notin {"no-ask", "silent"} /\ Others(n) \ up # {}
Unsure(n) == \E m \in Asks(n) : Own(m) = "unsure"
Used(n) == \E m \in Asks(n) : Own(m) = "recent"
\* An unsure holder asks only about what it does not hold: what it holds stays for a window.
Candidate(n) == n \in up /\ (Own(n) = "old" \/ (Own(n) = "unsure" /\ n \notin held))
\* Everyone agrees: the artifact is out here, and the record says so from now on. The answers and the eviction are one
\* step, which the code's are not: a peer may use the artifact after it answered, and the asker then drops its copy of an
\* artifact in use until its next ask (a quarter of the window, a minute at most) learns of the use and fetches it again.
\* InUse does not cover that gap.
Agree(n) == /\ Candidate(n) /\ ~Used(n) /\ ~Silent(n) /\ (~Unsure(n) \/ Bug = "forget")
            /\ n \notin out \/ n \in held
            /\ out' = out \cup {n} /\ held' = held \ {n}
            /\ record' = [record EXCEPT ![n].own = "old"]
            /\ dropped' = (dropped \/ (n \in held /\ \E m \in Others(n) : record[m].real = "recent"))
            /\ UNCHANGED <<up, restarts, refetched>>
\* Another holder used it: it is in use here too.
Learn(n) == /\ Candidate(n) /\ Used(n) /\ record' = [record EXCEPT ![n] = [own |-> "recent", real |-> "recent"]]
            /\ out' = out \ {n} /\ held' = held \cup {n}
            /\ UNCHANGED <<up, restarts, dropped, refetched>>
\* A restarted holder without an answer fetches what it misses (#91 / B-43).
Repair(n) == /\ n \in up /\ Own(n) = "unsure" /\ n \notin held \cup out /\ ~Used(n) /\ (Unsure(n) \/ Silent(n))
             /\ held' = held \cup {n}
             /\ UNCHANGED <<record, out, up, restarts, dropped, refetched>>
\* Bug "refetch": anything short of agreement brings it back.
Refetch(n) == /\ Bug = "refetch" /\ Candidate(n) /\ n \in out /\ ~Used(n) /\ (Unsure(n) \/ Silent(n))
              /\ out' = out \ {n} /\ held' = held \cup {n} /\ refetched' = TRUE
              /\ UNCHANGED <<record, up, restarts, dropped>>

Next == Pass \/ \E n \in Nodes : Use(n) \/ Restart(n) \/ Reach(n) \/ Agree(n) \/ Learn(n) \/ Repair(n) \/ Refetch(n)
Spec == Init /\ [][Next]_vars

TypeOK == /\ record \in [Nodes -> [own : {"recent", "old", "unsure"}, real : {"recent", "old"}]]
          /\ held \subseteq Nodes /\ out \subseteq Nodes /\ up \subseteq Nodes /\ restarts \in 0..MaxRestarts
          /\ dropped \in BOOLEAN /\ refetched \in BOOLEAN
\* No holder drops an artifact another used within the window, even one whose restart lost that use.
InUse == ~dropped
\* A holder that found an artifact idle does not fetch it again until someone uses it or that holder restarts.
StaysOut == ~refetched
Apart == out \cap held = {}
\* Reachability (scripts/tlc.sh expects it violated): after a restart of one holder the artifact is idle everywhere again.
Settles == ~(restarts > 0 /\ out = Nodes)
=============================================================================
