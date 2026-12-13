------------------------- MODULE appointed_writer -------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
\* #105 / B-64: one writer group's log with an appointed sequencer, controlled by a root log.
\* The root (the B-09b Raft group, checked in raft_writer.tla) is abstracted as one linearizable
\* record with compare-and-swap: the group's term and sequencer. The group's own log has no timers,
\* heartbeats or elections:
\* - Seal. For term T = root term + 1 the controller seals replicas: a seal raises the replica's
\*   fence to T and reports its log. Several failover attempts may seal for the same T at once.
\* - Appoint. With a majority of answers for T, the controller appoints one of the most up-to-date
\*   answers (last entry term first, then length) by CAS on the root. Its log is the reported one.
\* - Append. A sequencer sends a prefix of its log (messages may arrive late); a replica accepts
\*   only at or above its fence, raises the fence, and keeps its log when the message is a prefix
\*   of it (Raft's append rule). The answer is the matched length, counted over time.
\* - Commit. The commit point moves to the highest position a majority matched, only when that
\*   position holds an entry of the sequencer's own term; a new term's first entry is a no-op.
\* - Read. A read of the latest state needs an own-term commit, captures the commit point, then
\*   confirms with a majority that their fence still equals its term.
\* - Publish. The B-11 publisher fence is the appointed term: opening the namespace database is
\*   refused below the highest term that opened it, opening fences earlier handles, a fenced handle
\*   cannot flush, and the represented position never moves backwards (raft_writer.tla's rules).
\* - Replica sets. The root holds the group's old and new replica sets, equal when stable. A change
\*   is an appointment that names a new set and leaves the root joint; while joint, a failover
\*   seals a majority of both sets. Commits and reads count a majority of the sequencer's new set.
\*   The sequencer drops the old set on the root once it committed an entry of its own term.
\* A deposed sequencer keeps believing it is appointed; nothing tells it. Entries carry only their
\* term: one sequencer per term makes (index, term) name one entry.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
CONSTANTS Nodes, Initial, Sets, NoNode, Limit, MaxTerm, Bug
VARIABLES root, fence, log, answers, seq, sconf, slog, match, commit, committed, rd, pub, handle, buf
vars == <<root, fence, log, answers, seq, sconf, slog, match, commit, committed, rd, pub, handle, buf>>

QuorumOf(q, s) == q \subseteq s /\ 2 * Cardinality(q) > Cardinality(s)
Prefix(a, b) == Len(a) <= Len(b) /\ SubSeq(b, 1, Len(a)) = a
Max(a, b) == IF a > b THEN a ELSE b
LastTerm(l) == IF l = <<>> THEN 0 ELSE l[Len(l)]
AtLeast(a, b) == LastTerm(a) > LastTerm(b) \/ (LastTerm(a) = LastTerm(b) /\ Len(a) >= Len(b))
\* Raft's append rule: keep the log when the message is a prefix of it, otherwise take the message
\* (a conflict deletes the entry and everything after it).
Merge(l, m) == IF Prefix(m, l) /\ Bug # "truncate" THEN l ELSE m
MaxCommitted == LET is == {c.i : c \in committed} IN
                IF is = {} THEN 0 ELSE CHOOSE i \in is : \A j \in is : j <= i
NoRead == [on |-> FALSE, t |-> 0, s |-> {}, got |-> 0, need |-> 0, conf |-> {}]

Init == /\ root = [term |-> 0, seq |-> NoNode, old |-> Initial, new |-> Initial]
        /\ fence = [r \in Nodes |-> 0] /\ log = [r \in Nodes |-> <<>>] /\ answers = {}
        /\ seq = [n \in Nodes |-> 0] /\ sconf = [n \in Nodes |-> {}] /\ slog = [n \in Nodes |-> <<>>]
        /\ match = [n \in Nodes |-> [r \in Nodes |-> 0]] /\ commit = [n \in Nodes |-> 0]
        /\ committed = {} /\ rd = NoRead /\ pub = [term |-> 0, len |-> 0]
        /\ handle = [n \in Nodes |-> 0] /\ buf = [n \in Nodes |-> 0]

Reads == <<rd>>
Publishing == <<pub, handle, buf>>

\* The controller seals replica r for the next term and records where its log ends.
Seal(r) == LET t == root.term + 1 IN
           /\ t <= MaxTerm /\ r \in root.old \cup root.new /\ fence[r] < t
           /\ fence' = [fence EXCEPT ![r] = t]
           /\ answers' = answers \cup {[t |-> t, r |-> r, log |-> log[r]]}
           /\ UNCHANGED <<root, log, seq, sconf, slog, match, commit, committed, Reads, Publishing>>
\* The controller appoints n by CAS on the root once q answered for the next term, with replica
\* set c: the current new set, or another one when the root is stable (starting a change).
Sealed(q, s) == QuorumOf(q \cap s, s)
Appoint(n, q, c) ==
    LET t == root.term + 1
        ans == {a \in answers : a.t = t /\ a.r \in q}
        own == CHOOSE a \in ans : a.r = n
    IN /\ q \subseteq {a.r : a \in {x \in answers : x.t = t}} /\ n \in q
       /\ c \in Sets /\ n \in c /\ (root.old = root.new \/ c = root.new)
       /\ CASE Bug = "minority" -> TRUE
              [] Bug = "old-only" -> Sealed(q, root.old)
              [] Bug = "new-only" -> Sealed(q, root.new)
              [] OTHER -> Sealed(q, root.old) /\ Sealed(q, root.new)
       /\ Bug = "any" \/ \A a \in ans : AtLeast(own.log, a.log)
       /\ root' = [term |-> t, seq |-> n, old |-> root.old, new |-> c]
       /\ seq' = [seq EXCEPT ![n] = t] /\ sconf' = [sconf EXCEPT ![n] = c] /\ slog' = [slog EXCEPT ![n] = own.log]
       /\ match' = [match EXCEPT ![n] = [r \in Nodes |-> 0]] /\ commit' = [commit EXCEPT ![n] = 0]
       /\ answers' = {}
       /\ UNCHANGED <<fence, log, committed, Reads, Publishing>>
\* A sequencer adds an entry of its term (the first of a term is the no-op).
Propose(n) == /\ seq[n] # 0 /\ Len(slog[n]) < Limit
              /\ slog' = [slog EXCEPT ![n] = Append(@, seq[n])]
              /\ UNCHANGED <<root, fence, log, answers, seq, sconf, match, commit, committed, Reads, Publishing>>
\* The current sequencer ends a change on the root once it committed an entry of its own term.
Complete(n) == /\ root.seq = n /\ seq[n] = root.term /\ root.old # root.new
               /\ Bug = "early-complete" \/ (commit[n] > 0 /\ slog[n][commit[n]] = seq[n])
               /\ root' = [root EXCEPT !.old = root.new]
               /\ UNCHANGED <<fence, log, answers, seq, sconf, slog, match, commit, committed, Reads, Publishing>>
\* Replica r accepts the first k entries of n's log, possibly a late message.
Accept(n, r, k) == LET t == seq[n] m == SubSeq(slog[n], 1, k) IN
                   /\ t # 0 /\ r \in sconf[n] /\ k \in 1..Len(slog[n])
                   /\ Bug = "unfenced-append" \/ fence[r] <= t
                   /\ fence' = [fence EXCEPT ![r] = Max(@, t)]
                   /\ log' = [log EXCEPT ![r] = Merge(@, m)]
                   /\ match' = [match EXCEPT ![n][r] = Max(@, k)]
                   /\ UNCHANGED <<root, answers, seq, sconf, slog, commit, committed, Reads, Publishing>>
\* The commit point moves to k once a majority matched it, only onto an entry of n's own term.
Commit(n, k) == /\ seq[n] # 0 /\ k \in (commit[n] + 1)..Len(slog[n])
                /\ QuorumOf({r \in sconf[n] : match[n][r] >= k}, sconf[n])
                /\ Bug = "old-term" \/ slog[n][k] = seq[n]
                /\ commit' = [commit EXCEPT ![n] = k]
                /\ committed' = committed \cup {[i |-> i, t |-> slog[n][i]] : i \in 1..k}
                /\ UNCHANGED <<root, fence, log, answers, seq, sconf, slog, match, Reads, Publishing>>

\* A read of the latest state, once n committed an entry of its own term; need is everything
\* committed anywhere when the read began. One read is in flight at a time.
ReadStart(n) == /\ seq[n] # 0 /\ ~rd.on /\ commit[n] > 0 /\ slog[n][commit[n]] = seq[n]
                /\ rd' = [on |-> TRUE, t |-> seq[n], s |-> sconf[n], got |-> commit[n], need |-> MaxCommitted, conf |-> {}]
                /\ UNCHANGED <<root, fence, log, answers, seq, sconf, slog, match, commit, committed, Publishing>>
ReadConfirm(r) == /\ rd.on /\ r \in rd.s \ rd.conf /\ fence[r] = rd.t
                  /\ rd' = [rd EXCEPT !.conf = @ \cup {r}]
                  /\ UNCHANGED <<root, fence, log, answers, seq, sconf, slog, match, commit, committed, Publishing>>
\* The read is answered.
ReadDone == /\ rd.on /\ (Bug = "unconfirmed" \/ QuorumOf(rd.conf, rd.s))
            /\ rd' = NoRead
            /\ UNCHANGED <<root, fence, log, answers, seq, sconf, slog, match, commit, committed, Publishing>>

\* Opening the namespace database is refused below the highest term that opened it (the publisher
\* fence is the appointed term); it fences every earlier handle and starts from the durable state.
Open(n) == /\ seq[n] # 0 /\ handle[n] # seq[n] /\ seq[n] >= pub.term
           /\ pub' = [pub EXCEPT !.term = seq[n]]
           /\ handle' = [handle EXCEPT ![n] = seq[n]] /\ buf' = [buf EXCEPT ![n] = pub.len]
           /\ UNCHANGED <<root, fence, log, answers, seq, sconf, slog, match, commit, committed, Reads>>
\* `Materialized::persist`: buffer the committed prefix; the represented position never regresses.
Persist(n) == /\ handle[n] # 0 /\ handle[n] = seq[n] /\ commit[n] > buf[n]
              /\ buf' = [buf EXCEPT ![n] = commit[n]]
              /\ UNCHANGED <<root, fence, log, answers, seq, sconf, slog, match, commit, committed, Reads, pub, handle>>
\* The remote-durable flush; a fenced handle cannot publish.
Flush(n) == /\ handle[n] # 0 /\ buf[n] # pub.len
            /\ Bug = "unfenced" \/ handle[n] = pub.term
            /\ pub' = [pub EXCEPT !.len = buf[n]]
            /\ UNCHANGED <<root, fence, log, answers, seq, sconf, slog, match, commit, committed, Reads, handle, buf>>

Next == \/ \E r \in Nodes : Seal(r)
        \/ \E n \in Nodes, q \in SUBSET Nodes, c \in Sets : Appoint(n, q, c)
        \/ \E n \in Nodes : Propose(n) \/ ReadStart(n) \/ Complete(n)
              \/ Open(n) \/ Persist(n) \/ Flush(n)
        \/ ReadDone \/ \E r \in Nodes : ReadConfirm(r)
        \/ \E n, r \in Nodes, k \in 1..Limit : Accept(n, r, k)
        \/ \E n \in Nodes, k \in 1..Limit : Commit(n, k)
Spec == Init /\ [][Next]_vars
Perms == Permutations(Nodes)

TypeOK == /\ root.term \in 0..MaxTerm /\ root.old \in Sets /\ root.new \in Sets /\ fence \in [Nodes -> 0..MaxTerm]
          /\ \A r \in Nodes : Len(log[r]) <= Limit /\ Len(slog[r]) <= Limit
          /\ commit \in [Nodes -> 0..Limit] /\ pub.len \in 0..Limit /\ buf \in [Nodes -> 0..Limit]
\* The root's CAS appoints one sequencer per term.
OneSequencer == \A n, m \in Nodes : n # m /\ seq[n] = seq[m] => seq[n] = 0
\* Committed entries agree, and each stays on a majority of the old or the new replica set.
Agreement == \A c, d \in committed : c.i = d.i => c.t = d.t
Holds(c, s) == QuorumOf({r \in s : Len(log[r]) >= c.i /\ log[r][c.i] = c.t}, s)
CommittedKept == \A c \in committed : Holds(c, root.old) \/ Holds(c, root.new)
\* The current sequencer holds every committed entry.
SequencerComplete == root.seq # NoNode /\ seq[root.seq] = root.term =>
                       \A c \in committed : Len(slog[root.seq]) >= c.i /\ slog[root.seq][c.i] = c.t
\* A completed read reflects everything committed before it began.
FreshRead == [][rd.on /\ ~rd'.on => rd.got >= rd.need]_vars
\* No sequencer, stale or current, publishes an older state.
NoRegression == [][pub'.len >= pub.len /\ pub'.term >= pub.term]_vars
\* Reachability (scripts/tlc.sh "reach"): a read in a later term is confirmed and must reflect a commit.
NoLaterRead == ~(rd.on /\ QuorumOf(rd.conf, rd.s) /\ rd.t >= 2 /\ rd.need >= 1)
=============================================================================
