---------------------------- MODULE raft_writer ----------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
\* #75 / B-09b: the write API as a Raft group over B-11 namespace databases. Voters are fixed here; changing them
\* by operator command (#108 / B-67) is checked in raft_members.tla.
\* Like cell.tla this abstracts Raft's voting and log matching (the embedded library) into one
\* chosen log with leader completeness, and checks Bedrock's side of the boundary:
\* - a write commits once a majority has fsynced it; Mode "quorum" acknowledges after the leader
\*   applied it, Mode "durable" also waits for its namespace database to be remote-durable;
\* - a newly elected leader rebuilds every namespace from its remote-durable database, then applies
\*   the log after the truncation cutoff in order, skipping entries a database already represents;
\*   it assigns namespace revisions and answers retries from durable records plus the retained tail.
\*   Followers only keep the log;
\* - only a node that believes it leads opens namespace databases. Opening fences the previous
\*   handle (SlateDB's single writer), and a write never moves a database's represented Raft
\*   position backwards, so a deposed leader that reopens cannot publish older state;
\* - the log is truncated only through a cutoff that a verified checkpoint of every namespace the
\*   prefix touched covers, whether or not that namespace's database is open.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
CONSTANTS Nodes, NoNode, Namespaces, Limit, MaxTerm, MaxEpoch, Mode, Bug
VARIABLES chosen, log, pending, up, term, current, leads, applied, sm, epoch, handle, buffered,
          durable, checkpoint, cut, acked
vars == <<chosen, log, pending, up, term, current, leads, applied, sm, epoch, handle, buffered,
          durable, checkpoint, cut, acked>>

\* A write: its namespace and its idempotency key ("r") or none.
Commands == [ns : Namespaces, key : {"r", "none"}]
\* A namespace's state: revision, live retry keys, and the last log index it represents.
Empty == [rev |-> 0, keys |-> {}, pos |-> 0]
Prefix(a, b) == Len(a) <= Len(b) /\ SubSeq(b, 1, Len(a)) = a
Quorum(q) == q \subseteq Nodes /\ 2 * Cardinality(q) > Cardinality(Nodes)
Max(a, b) == IF a > b THEN a ELSE b

\* Applying entry e at index k. A retry of a live key answers its original revision and assigns none.
Step(s, e, k, keys) ==
    IF e.key # "none" /\ e.key \in keys THEN [s EXCEPT !.pos = k]
    ELSE [rev |-> s.rev + 1, keys |-> s.keys \cup (IF e.key = "none" THEN {} ELSE {e.key}), pos |-> k]
\* The reference: namespace ns after the first k chosen entries, applied once each.
RECURSIVE Oracle(_, _)
Oracle(ns, k) == IF k = 0 THEN Empty
                 ELSE LET s == Oracle(ns, k - 1) IN
                      IF chosen[k].ns # ns THEN s ELSE Step(s, chosen[k], k, s.keys)
\* The last index at or before k that touches ns, 0 if none.
Last(ns, k) == LET is == {i \in 1..k : chosen[i].ns = ns} IN
               IF is = {} THEN 0 ELSE CHOOSE i \in is : \A j \in is : j <= i

Init == /\ chosen = <<>> /\ acked = {} /\ cut = 0 /\ term = 0 /\ current = NoNode
        /\ log = [n \in Nodes |-> <<>>] /\ pending = [n \in Nodes |-> <<>>]
        /\ up = Nodes /\ leads = [n \in Nodes |-> FALSE] /\ applied = [n \in Nodes |-> 0]
        /\ sm = [n \in Nodes |-> [ns \in Namespaces |-> Empty]]
        /\ epoch = [ns \in Namespaces |-> 0] /\ handle = [n \in Nodes |-> [ns \in Namespaces |-> 0]]
        /\ buffered = [n \in Nodes |-> [ns \in Namespaces |-> Empty]]
        /\ durable = [ns \in Namespaces |-> Empty] /\ checkpoint = [ns \in Namespaces |-> 0]

Raft == <<chosen, log, pending, term, current>>
Store == <<epoch, handle, buffered, durable, checkpoint>>

\* A node holding the committed log wins a new term and rebuilds from the durable databases. The
\* deposed leader still believes it leads until it crashes: it cannot tell its term is old.
Elect(n) == /\ n \in up /\ term < MaxTerm /\ Prefix(chosen, log[n])
            /\ \E q \in SUBSET up : Quorum(q) /\ n \in q
            /\ term' = term + 1 /\ current' = n /\ leads' = [leads EXCEPT ![n] = TRUE]
            /\ sm' = [sm EXCEPT ![n] = durable] /\ applied' = [applied EXCEPT ![n] = cut]
            /\ handle' = [handle EXCEPT ![n] = [ns \in Namespaces |-> 0]]
            /\ UNCHANGED <<chosen, log, pending, up, epoch, buffered, durable, checkpoint, cut, acked>>
\* The current leader sends the committed prefix plus one proposal; it may replace an unchosen
\* suffix, never the chosen prefix.
Replicate(r, c) == /\ r \in up /\ current \in up /\ leads[current] /\ Len(chosen) < Limit
                   /\ pending' = [pending EXCEPT ![r] = Append(chosen, c)]
                   /\ UNCHANGED <<chosen, log, up, term, current, leads, applied, sm, Store, cut, acked>>
Sync(r) == /\ r \in up /\ pending[r] # log[r] /\ Prefix(chosen, pending[r])
           /\ log' = [log EXCEPT ![r] = pending[r]]
           /\ UNCHANGED <<chosen, pending, up, term, current, leads, applied, sm, Store, cut, acked>>
Choose(c, q) == LET next == Append(chosen, c) IN
                /\ current \in up /\ leads[current] /\ Len(chosen) < Limit
                /\ Quorum(q) /\ q \subseteq up
                /\ \A r \in q : Prefix(next, IF Bug = "buffered" THEN pending[r] ELSE log[r])
                /\ chosen' = next
                /\ UNCHANGED <<log, pending, up, term, current, leads, applied, sm, Store, cut, acked>>
\* A leader applies the committed log it holds, in order.
Apply(n) == LET k == applied[n] + 1
                e == chosen[k]
                s == sm[n][e.ns]
                keys == IF Bug = "retry-tail" THEN durable[e.ns].keys ELSE s.keys
            IN /\ n \in up /\ leads[n] /\ k <= Len(chosen) /\ k <= Len(log[n]) /\ log[n][k] = e
               /\ sm' = [sm EXCEPT ![n][e.ns] =
                           IF k <= s.pos /\ Bug # "replay" THEN s ELSE Step(s, e, k, keys)]
               /\ applied' = [applied EXCEPT ![n] = k]
               /\ UNCHANGED <<Raft, up, leads, Store, cut, acked>>
\* A node that believes it leads answers the write at index i.
Ack(n, i) == /\ n \in up /\ leads[n] /\ i \in 1..Len(log[n])
             /\ Bug = "uncommitted" \/ i <= applied[n]
             /\ Mode = "quorum" \/ Bug = "early" \/ durable[log[n][i].ns].pos >= i
             /\ acked' = acked \cup {[i |-> i, e |-> log[n][i]]}
             /\ UNCHANGED <<Raft, up, leads, applied, sm, Store, cut>>

\* Opening a namespace database fences the handle before it. A deposed leader can open too.
Open(n, ns) == /\ n \in up /\ leads[n] /\ epoch[ns] < MaxEpoch
               /\ epoch' = [epoch EXCEPT ![ns] = @ + 1]
               /\ handle' = [handle EXCEPT ![n][ns] = epoch[ns] + 1]
               /\ buffered' = [buffered EXCEPT ![n][ns] = durable[ns]]
               /\ UNCHANGED <<Raft, up, leads, applied, sm, durable, checkpoint, cut, acked>>
\* `Materialized::persist`: one atomic batch with the represented position, which never regresses.
Persist(n, ns) == /\ n \in up /\ handle[n][ns] # 0 /\ sm[n][ns] # buffered[n][ns]
                  /\ Bug = "regress" \/ sm[n][ns].pos > buffered[n][ns].pos
                  /\ buffered' = [buffered EXCEPT ![n][ns] = sm[n][ns]]
                  /\ UNCHANGED <<Raft, up, leads, applied, sm, epoch, handle, durable, checkpoint, cut, acked>>
\* The remote-durable flush; a fenced handle cannot publish.
Flush(n, ns) == /\ n \in up /\ handle[n][ns] # 0 /\ buffered[n][ns] # durable[ns]
                /\ Bug = "unfenced" \/ handle[n][ns] = epoch[ns]
                /\ durable' = [durable EXCEPT ![ns] = buffered[n][ns]]
                /\ UNCHANGED <<Raft, up, leads, applied, sm, epoch, handle, buffered, checkpoint, cut, acked>>
\* A verified native checkpoint of the remote-durable database, separate from its progress record.
Checkpoint(n, ns) == /\ n \in up /\ handle[n][ns] # 0 /\ handle[n][ns] = epoch[ns]
                     /\ checkpoint[ns] < durable[ns].pos
                     /\ checkpoint' = [checkpoint EXCEPT ![ns] = durable[ns].pos]
                     /\ UNCHANGED <<Raft, up, leads, applied, sm, epoch, handle, buffered, durable, cut, acked>>
\* The current leader commits a truncation record at cutoff c (index, term and voters).
Covered(n, ns, c) == LET need == Last(ns, c) IN
                     IF Bug = "progress" THEN buffered[n][ns].pos >= need ELSE checkpoint[ns] >= need
Truncate(n, c) == /\ n = current /\ n \in up /\ leads[n] /\ cut < c /\ c <= applied[n]
                  /\ \A ns \in Namespaces : (Bug = "closed" /\ handle[n][ns] = 0) \/ Covered(n, ns, c)
                  /\ cut' = c
                  /\ UNCHANGED <<Raft, up, leads, applied, sm, Store, acked>>

\* A crash keeps fsynced logs and remote-durable databases and loses everything else.
Crash(n) == /\ n \in up /\ up' = up \ {n}
            /\ pending' = [pending EXCEPT ![n] = log[n]]
            /\ leads' = [leads EXCEPT ![n] = FALSE]
            /\ applied' = [applied EXCEPT ![n] = 0]
            /\ sm' = [sm EXCEPT ![n] = [ns \in Namespaces |-> Empty]]
            /\ handle' = [handle EXCEPT ![n] = [ns \in Namespaces |-> 0]]
            /\ buffered' = [buffered EXCEPT ![n] = [ns \in Namespaces |-> Empty]]
            /\ UNCHANGED <<chosen, log, term, current, epoch, durable, checkpoint, cut, acked>>
Restart(n) == /\ n \notin up /\ up' = up \cup {n}
              /\ UNCHANGED <<Raft, leads, applied, sm, Store, cut, acked>>

Next == \/ \E n \in Nodes : Elect(n) \/ Sync(n) \/ Apply(n) \/ Crash(n) \/ Restart(n)
        \/ \E n \in Nodes, c \in Commands : Replicate(n, c)
        \/ \E c \in Commands, q \in SUBSET Nodes : Choose(c, q)
        \/ \E n \in Nodes, i \in 1..Limit : Ack(n, i) \/ Truncate(n, i)
        \/ \E n \in Nodes, ns \in Namespaces :
              Open(n, ns) \/ Persist(n, ns) \/ Flush(n, ns) \/ Checkpoint(n, ns)
Spec == Init /\ [][Next]_vars
Perms == Permutations(Nodes)

TypeOK == /\ Len(chosen) <= Limit /\ cut \in 0..Limit /\ term \in 0..MaxTerm
          /\ up \subseteq Nodes /\ applied \in [Nodes -> 0..Limit]
          /\ epoch \in [Namespaces -> 0..MaxEpoch]

\* A committed entry stays on a majority's fsynced log after the cutoff, or in its namespace's
\* remote-durable database.
Recoverable(i) == \/ durable[chosen[i].ns].pos >= i
                  \/ /\ i > cut
                     /\ \E q \in SUBSET Nodes :
                          Quorum(q) /\ \A r \in q : Len(log[r]) >= i /\ log[r][i] = chosen[i]
CommittedRecoverable == \A i \in 1..Len(chosen) : Recoverable(i)
\* Only committed entries are acknowledged.
NoLostAck == \A a \in acked : a.i <= Len(chosen) /\ chosen[a.i] = a.e
\* In durable mode an acknowledged entry is already in its remote-durable database.
DurableAck == Mode = "durable" => \A a \in acked : durable[a.e.ns].pos >= a.i
\* A leader's namespace state is the reference state: each revision assigned once, none skipped,
\* retries answered rather than applied again.
ConsistentApply == \A n \in up, ns \in Namespaces :
                     leads[n] => LET s == sm[n][ns] o == Oracle(ns, Max(applied[n], s.pos))
                                 IN s.rev = o.rev /\ s.keys = o.keys
\* A remote-durable database holds exactly the committed prefix it claims to represent.
StoreMatches == \A ns \in Namespaces : LET o == Oracle(ns, durable[ns].pos)
                                       IN durable[ns].rev = o.rev /\ durable[ns].keys = o.keys
\* No process, stale or current, publishes an older database state.
NoRegression == [][\A ns \in Namespaces : durable'[ns].pos >= durable[ns].pos]_vars
=============================================================================
