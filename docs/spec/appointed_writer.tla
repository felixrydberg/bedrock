------------------------- MODULE appointed_writer -------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
\* #105 / B-64: one writer group's log with an appointed sequencer, controlled by a root log.
\* The root (the B-09b Raft group, checked in raft_writer.tla) is abstracted as one linearizable
\* record with compare-and-swap: the group's term, sequencer and replica set. The group's own log has
\* no timers, heartbeats or elections:
\* - Seal. For term T = root term + 1 the controller seals replicas: a seal raises the replica's
\*   fence to T and reports its log. A replica answers a repeated seal for T again, so an attempt
\*   whose controller died can be retried. Its log cannot change between two answers for T: only
\*   T's sequencer could append, and once T is appointed the compare-and-swap refuses the attempt.
\*   Attempts for the same T therefore get equal answers and share one set here; Lose drops it.
\* - Appoint. With a majority of answers for T, the controller appoints one of the most up-to-date
\*   answers (last entry term first, then length) by CAS on the root. The sequencer starts from the
\*   log it reported. It may learn this late, which is the same as taking its first step late.
\* - Restart. A restarted sequencer never resumes, even while the root names it: it must be
\*   appointed again at a new term. Replica logs and fences are durable.
\* - Append. A sequencer sends a prefix of its log (messages may arrive late); a replica accepts
\*   only at or above its fence, raises the fence, and keeps its log when the message is a prefix
\*   of it (Raft's append rule). The answer is the matched length and its term, counted over time.
\* - Commit. The commit point moves to the highest position a majority matched, only when that
\*   position holds an entry of the sequencer's own term; a new term's first entry is a no-op.
\* - Replica sets. New replicas receive appends without counting. A change is an appointment that
\*   names a new set: it seals a majority of the old set and needs a majority of the new set to hold
\*   exactly the appointed log. Otherwise the controller appoints with the old set.
\* - Read. A read of the latest state needs an own-term commit, captures the commit point, then
\*   confirms with a majority that their fence still equals its term.
\* - Publish. raft_writer.tla's rules: the last opener of the namespace database fences earlier
\*   handles, a deposed sequencer can open too, a fenced handle cannot flush, and the represented
\*   position never moves backwards.
\* A deposed sequencer keeps believing it is appointed; nothing tells it. An entry is its term and the
\* sequencer's run in that term. The run only distinguishes entries for the checks: it stays 0 unless
\* a bug resumes a term, and replicas compare terms only.
\* Clients turns reads and publishing on. No log action reads their state, so a check without them
\* covers the log's rules fully.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
CONSTANTS Nodes, Initial, Sets, NoNode, Limit, MaxTerm, Clients, Bug
VARIABLES root, fence, log, answers, seq, run, sconf, slog, match, commit, committed, rd, pub, handle, buf
vars == <<root, fence, log, answers, seq, run, sconf, slog, match, commit, committed, rd, pub, handle, buf>>

QuorumOf(q, s) == q \subseteq s /\ 2 * Cardinality(q) > Cardinality(s)
Max(a, b) == IF a > b THEN a ELSE b
TermAt(l, i) == l[i][1]
LastTerm(l) == IF l = <<>> THEN 0 ELSE TermAt(l, Len(l))
AtLeast(a, b) == LastTerm(a) > LastTerm(b) \/ (LastTerm(a) = LastTerm(b) /\ Len(a) >= Len(b))
Matches(l, m, k) == k <= Len(l) /\ \A i \in 1..k : TermAt(l, i) = TermAt(m, i)
\* Raft's append rule: keep the log when the message is a prefix of it, otherwise replace it from the
\* first entry whose term differs.
Merge(l, m) == IF Matches(l, m, Len(m)) /\ Bug # "truncate" THEN l
               ELSE [i \in 1..Len(m) |-> IF Matches(l, m, i) THEN l[i] ELSE m[i]]
MaxCommitted == LET is == {c.i : c \in committed} IN
                IF is = {} THEN 0 ELSE CHOOSE i \in is : \A j \in is : j <= i
NoRead == [on |-> FALSE, t |-> 0, s |-> {}, got |-> 0, need |-> 0, conf |-> {}]

Init == /\ root = [term |-> 0, seq |-> NoNode, set |-> Initial]
        /\ fence = [r \in Nodes |-> 0] /\ log = [r \in Nodes |-> <<>>] /\ answers = {}
        /\ seq = [n \in Nodes |-> 0] /\ run = [n \in Nodes |-> 0]
        /\ sconf = [n \in Nodes |-> {}] /\ slog = [n \in Nodes |-> <<>>]
        /\ match = [n \in Nodes |-> [r \in Nodes |-> 0]] /\ commit = [n \in Nodes |-> 0]
        /\ committed = {} /\ rd = NoRead /\ pub = [owner |-> NoNode, len |-> 0]
        /\ handle = [n \in Nodes |-> FALSE] /\ buf = [n \in Nodes |-> 0]

Sequencers == <<seq, run, sconf, slog, match, commit>>
Publishing == <<pub, handle, buf>>

\* The controller seals replica r for the next term and records its log.
Answered(r) == \E a \in answers : a.t = root.term + 1 /\ a.r = r
CanSeal(r) == IF Bug = "seal-once" THEN fence[r] < root.term + 1 ELSE fence[r] <= root.term + 1
Seal(r) == LET t == root.term + 1 IN
           /\ t <= MaxTerm /\ ~Answered(r) /\ CanSeal(r)
           /\ fence' = [fence EXCEPT ![r] = t]
           /\ answers' = answers \cup {[t |-> t, r |-> r, log |-> log[r]]}
           /\ UNCHANGED <<root, log, Sequencers, committed, rd, Publishing>>
\* The controller dies and its answers with it.
Lose == /\ answers # {} /\ answers' = {}
        /\ UNCHANGED <<root, fence, log, Sequencers, committed, rd, Publishing>>
\* The controller appoints n by CAS on the root once q answered for the next term, with replica set c.
\* level is the replicas that hold exactly the appointed log.
Sealed(q, s) == QuorumOf(q \cap s, s)
Appoint(n, q, c, t) ==
    LET ans == {a \in answers : a.t = t /\ a.r \in q}
        own == CHOOSE a \in ans : a.r = n
        level == {a.r : a \in {x \in ans : x.log = own.log}}
    IN /\ t = root.term + 1 \/ Bug = "no-cas"
       /\ q \subseteq {a.r : a \in {x \in answers : x.t = t}} /\ n \in q /\ n \in c
       /\ Bug = "minority" \/ (Bug = "new-only" /\ c # root.set) \/ Sealed(q, root.set)
       /\ c = root.set \/ Bug = "empty" \/ Sealed(level, c)
       /\ Bug = "any" \/ \A a \in ans : AtLeast(own.log, a.log)
       /\ root' = [term |-> t, seq |-> n, set |-> c]
       /\ seq' = [seq EXCEPT ![n] = t] /\ run' = [run EXCEPT ![n] = 0]
       /\ sconf' = [sconf EXCEPT ![n] = c] /\ slog' = [slog EXCEPT ![n] = own.log]
       /\ match' = IF Bug = "late-answer" THEN match ELSE [match EXCEPT ![n] = [r \in Nodes |-> 0]]
       /\ commit' = [commit EXCEPT ![n] = 0]
       /\ answers' = IF Bug = "no-cas" THEN answers ELSE {}
       /\ UNCHANGED <<fence, log, committed, rd, Publishing>>
\* Sequencer n crashes and returns with its durable log and fence, without its role.
Restart(n) == /\ seq[n] # 0
              /\ IF Bug = "resume"
                 THEN /\ run[n] = 0 /\ run' = [run EXCEPT ![n] = 1] /\ slog' = [slog EXCEPT ![n] = log[n]]
                      /\ UNCHANGED <<seq, sconf>>
                 ELSE /\ seq' = [seq EXCEPT ![n] = 0] /\ slog' = [slog EXCEPT ![n] = <<>>]
                      /\ sconf' = [sconf EXCEPT ![n] = {}] /\ UNCHANGED run
              /\ match' = [match EXCEPT ![n] = [r \in Nodes |-> 0]] /\ commit' = [commit EXCEPT ![n] = 0]
              /\ handle' = [handle EXCEPT ![n] = FALSE] /\ buf' = [buf EXCEPT ![n] = 0]
              /\ UNCHANGED <<root, fence, log, answers, committed, rd, pub>>
\* A sequencer adds an entry of its term (the first of a term is the no-op).
Propose(n) == /\ seq[n] # 0 /\ Len(slog[n]) < Limit
              /\ slog' = [slog EXCEPT ![n] = Append(@, <<seq[n], run[n]>>)]
              /\ UNCHANGED <<root, fence, log, answers, seq, run, sconf, match, commit, committed, rd, Publishing>>
\* Replica r accepts the first k entries of n's log, possibly a late message. Only members count.
Accept(n, r, k) == LET t == seq[n] m == SubSeq(slog[n], 1, k) IN
                   /\ t # 0 /\ k \in 1..Len(slog[n])
                   /\ Bug = "unfenced-append" \/ fence[r] <= t
                   /\ fence' = [fence EXCEPT ![r] = Max(@, t)]
                   /\ log' = [log EXCEPT ![r] = Merge(@, m)]
                   /\ match' = IF r \in sconf[n] THEN [match EXCEPT ![n][r] = Max(@, k)] ELSE match
                   /\ UNCHANGED <<root, answers, seq, run, sconf, slog, commit, committed, rd, Publishing>>
\* The commit point moves to k once a majority matched it, only onto an entry of n's own term.
OwnCommit(n) == commit[n] > 0 /\ TermAt(slog[n], commit[n]) = seq[n]
Commit(n, k) == /\ seq[n] # 0 /\ k \in (commit[n] + 1)..Len(slog[n])
                /\ QuorumOf({r \in sconf[n] : match[n][r] >= k}, sconf[n])
                /\ Bug = "old-term" \/ TermAt(slog[n], k) = seq[n]
                /\ commit' = [commit EXCEPT ![n] = k]
                /\ committed' = committed \cup {[i |-> i, e |-> slog[n][i]] : i \in 1..k}
                /\ UNCHANGED <<root, fence, log, answers, seq, run, sconf, slog, match, rd, Publishing>>

\* A read of the latest state; need is everything committed anywhere when it began. One read is in
\* flight at a time.
ReadStart(n) == /\ seq[n] # 0 /\ ~rd.on /\ OwnCommit(n)
                /\ rd' = [on |-> TRUE, t |-> seq[n], s |-> sconf[n], got |-> commit[n], need |-> MaxCommitted, conf |-> {}]
                /\ UNCHANGED <<root, fence, log, answers, Sequencers, committed, Publishing>>
ReadConfirm(r) == /\ rd.on /\ r \in rd.s \ rd.conf /\ fence[r] = rd.t
                  /\ rd' = [rd EXCEPT !.conf = @ \cup {r}]
                  /\ UNCHANGED <<root, fence, log, answers, Sequencers, committed, Publishing>>
\* The read is answered.
ReadDone == /\ rd.on /\ (Bug = "unconfirmed" \/ QuorumOf(rd.conf, rd.s))
            /\ rd' = NoRead
            /\ UNCHANGED <<root, fence, log, answers, Sequencers, committed, Publishing>>

\* Opening the namespace database fences the handle before it and starts from the durable state.
Owns(n) == handle[n] /\ pub.owner = n
Open(n) == /\ seq[n] # 0 /\ ~Owns(n)
           /\ pub' = [pub EXCEPT !.owner = n]
           /\ handle' = [handle EXCEPT ![n] = TRUE] /\ buf' = [buf EXCEPT ![n] = pub.len]
           /\ UNCHANGED <<root, fence, log, answers, Sequencers, committed, rd>>
\* `Materialized::persist`: buffer the committed prefix; the represented position never regresses.
Persist(n) == /\ handle[n] /\ commit[n] # 0
              /\ IF Bug = "regress" THEN commit[n] # buf[n] ELSE commit[n] > buf[n]
              /\ buf' = [buf EXCEPT ![n] = commit[n]]
              /\ UNCHANGED <<root, fence, log, answers, Sequencers, committed, rd, pub, handle>>
\* The remote-durable flush; a fenced handle cannot publish.
Flush(n) == /\ handle[n] /\ buf[n] # pub.len
            /\ Bug = "unfenced" \/ Owns(n)
            /\ pub' = [pub EXCEPT !.len = buf[n]]
            /\ UNCHANGED <<root, fence, log, answers, Sequencers, committed, rd, handle, buf>>

Next == \/ \E r \in Nodes : Seal(r)
        \/ Lose
        \/ \E n \in Nodes, q \in SUBSET Nodes, c \in Sets, t \in {a.t : a \in answers} : Appoint(n, q, c, t)
        \/ \E n \in Nodes : Propose(n) \/ Restart(n)
        \/ \E n, r \in Nodes, k \in 1..Limit : Accept(n, r, k)
        \/ \E n \in Nodes, k \in 1..Limit : Commit(n, k)
        \/ Clients /\ \/ \E n \in Nodes : ReadStart(n) \/ ReadConfirm(n) \/ Open(n) \/ Persist(n) \/ Flush(n)
                      \/ ReadDone
Spec == Init /\ [][Next]_vars
Perms == Permutations(Nodes)
\* The nodes every replica set contains are interchangeable.
Shared == Permutations({n \in Nodes : \A s \in Sets : n \in s})

TypeOK == /\ root.term \in 0..MaxTerm /\ root.set \in Sets /\ fence \in [Nodes -> 0..MaxTerm]
          /\ \A r \in Nodes : Len(log[r]) <= Limit /\ Len(slog[r]) <= Limit
          /\ commit \in [Nodes -> 0..Limit] /\ pub.len \in 0..Limit /\ buf \in [Nodes -> 0..Limit]
\* The root's CAS appoints one sequencer per term.
OneSequencer == \A n, m \in Nodes : n # m /\ seq[n] = seq[m] => seq[n] = 0
\* Committed entries agree, and each stays on a majority of the root's replica set.
Agreement == \A c, d \in committed : c.i = d.i => c.e = d.e
Holds(c, s) == QuorumOf({r \in s : Len(log[r]) >= c.i /\ log[r][c.i] = c.e}, s)
CommittedKept == \A c \in committed : Holds(c, root.set)
\* The current sequencer holds every committed entry.
SequencerComplete == root.seq # NoNode /\ seq[root.seq] = root.term =>
                       \A c \in committed : Len(slog[root.seq]) >= c.i /\ slog[root.seq][c.i] = c.e
\* Every replica has answered for the next term or still can, whatever earlier attempts did.
CanFailOver == root.term < MaxTerm => \A r \in Nodes : Answered(r) \/ CanSeal(r)
\* A completed read reflects everything committed before it began.
FreshRead == [][rd.on /\ ~rd'.on => rd.got >= rd.need]_vars
\* No sequencer, stale or current, publishes an older state.
NoRegression == [][pub'.len >= pub.len]_vars
\* Reachability (scripts/tlc.sh "reach"): a confirmed read, a publish and a commit after a replica-set
\* change, each in a later term than an earlier commit it must include.
EarlierCommit(t) == \E m \in Nodes : seq[m] \in 1..(t - 1) /\ commit[m] > 0
NoLaterRead == ~(rd.on /\ QuorumOf(rd.conf, rd.s) /\ EarlierCommit(rd.t))
NoLaterPublish == ~\E n \in Nodes : Owns(n) /\ pub.len = 1 /\ buf[n] = 2 /\ commit[n] = 2 /\ TermAt(slog[n], 1) < seq[n]
NoMovedCommit == ~\E n \in Nodes : root.set # Initial /\ seq[n] = root.term /\ OwnCommit(n) /\ EarlierCommit(root.term)
=============================================================================
