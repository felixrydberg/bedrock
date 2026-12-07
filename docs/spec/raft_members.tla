---------------------------- MODULE raft_members ----------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
\* #108 / B-67: membership of the write API's Raft group (raft_writer.tla) changes only by an explicit operator
\* command. raft_writer.tla abstracts voting into one chosen log over fixed voters; here votes, log copies and
\* commits are explicit, each decided by the deciding node's own latest configuration, which is what makes
\* membership changes unsafe when done wrong. Namespace databases are left to raft_writer.tla.
\* - A configuration is its voters, learners and drained voters; the latest one in a node's log is in force there,
\*   committed or not. Changes are single-node: add a learner, promote it, drain a voter, remove a voter.
\* - A leader proposes a change of voters or learners only after committing its own term's first entry and every
\*   earlier such change. Draining is a plain entry that only marks a voter.
\* - A learner is promoted only once its log holds the leader's committed log.
\* - A removal keeps at least MinVoters voters and never removes the leader; it needs the target drained or
\*   unreachable, and must not leave one failure domain holding a majority unless one already did. Force overrides
\*   the last two and is recorded.
\* - Only members of a node's configuration may send it Raft traffic, and a node outside its own voters never
\*   campaigns, so a removed voter that restarts cannot lead.
\* - Nothing changes the configuration on its own: crashes and partitions only stop writes.
\* MaxTerm, MaxLog and MaxCommands (operator commands across all leaders) bound the state space.
\* Bug names a deliberate bug for the check that must catch it (scripts/tlc.sh); "none" is the protocol.
CONSTANTS Nodes, Initial, Domains, MinVoters, MaxTerm, MaxLog, MaxCommands, Bug
VARIABLES term, leads, log, commit, up, chosen, commands
vars == <<term, leads, log, commit, up, chosen, commands>>

Config == [voters : SUBSET Nodes, learners : SUBSET Nodes, drained : SUBSET Nodes]
NoConfig == [voters |-> {}, learners |-> {}, drained |-> {}]
Start == [voters |-> Initial, learners |-> {}, drained |-> {}]
\* An entry: its term and the configuration it sets, or none for a write or a leader's first entry.
Entry(t, c) == [term |-> t, conf |-> c, set |-> c # NoConfig]

Max(s) == CHOOSE m \in s : \A x \in s : x <= m
Prefix(a, b) == Len(a) <= Len(b) /\ SubSeq(b, 1, Len(a)) = a
Last(l) == IF l = <<>> THEN 0 ELSE l[Len(l)].term
\* The latest configuration in a log, committed or not. A node that has never held a log is in none.
Conf(l) == LET is == {i \in 1..Len(l) : l[i].set} IN
           IF is = {} THEN (IF l = <<>> THEN NoConfig ELSE Start)
           ELSE l[CHOOSE i \in is : \A j \in is : j <= i].conf
Members(c) == c.voters \cup c.learners
Quorum(q, c) == q \subseteq c.voters /\ 2 * Cardinality(q) > Cardinality(c.voters)
\* Some failure domain holds a majority of the voters, so losing it stops writes.
\* Domains partitions Nodes into failure domains (node.location.failure_domain).
Lopsided(vs) == \E d \in Domains : 2 * Cardinality(vs \cap d) > Cardinality(vs)
UpToDate(a, b) == Last(a) > Last(b) \/ (Last(a) = Last(b) /\ Len(a) >= Len(b))

\* The initial voters start with the group's first entry; a joining node starts empty.
Init == /\ term = [n \in Nodes |-> 0] /\ leads = [n \in Nodes |-> FALSE]
        /\ log = [n \in Nodes |-> IF n \in Initial THEN <<Entry(0, Start)>> ELSE <<>>]
        /\ commit = [n \in Nodes |-> IF n \in Initial THEN 1 ELSE 0]
        /\ up = Nodes /\ chosen = <<Entry(0, Start)>> /\ commands = {}

\* A voter of its own configuration wins a quorum of it. Each voter grants once per term, to an up-to-date
\* candidate that its own configuration lists. The candidate campaigns in a term above any it or the quorum has
\* seen (failed campaigns are folded in). The leader's first entry starts its term.
Elect(n, q) == LET t == 1 + Max({term[v] : v \in q \cup {n}}) c == Conf(log[n]) IN
               /\ n \in up /\ t <= MaxTerm /\ Len(log[n]) < MaxLog
               /\ Quorum(q, c) /\ (n \in q \/ Bug = "stray") /\ q \subseteq up
               /\ \A v \in q : term[v] < t /\ UpToDate(log[n], log[v])
                               /\ (Bug = "stray" \/ n \in Members(Conf(log[v])))
               /\ term' = [v \in Nodes |-> IF v \in q \cup {n} THEN t ELSE term[v]]
               /\ leads' = [v \in Nodes |-> IF v = n THEN TRUE ELSE IF v \in q THEN FALSE ELSE leads[v]]
               /\ log' = [log EXCEPT ![n] = Append(@, Entry(t, NoConfig))]
               /\ UNCHANGED <<commit, up, chosen, commands>>

\* Writes are left out: they commit like any entry, and the leader's first entry of each term stands in for them.
Leading(n) == n \in up /\ leads[n] /\ Len(log[n]) < MaxLog

\* Entry i of l changes the voters or learners.
Changes(l, i) == LET p == Conf(SubSeq(l, 1, i - 1)) IN
                 l[i].set /\ i > 1 /\ (l[i].conf.voters # p.voters \/ l[i].conf.learners # p.learners)
\* Whether leader n may change voters or learners now: raft-rs's pending configuration index.
Settled(n) == LET l == log[n] IN
              /\ Bug = "two" \/ \A i \in 1..Len(l) : Changes(l, i) => i <= commit[n]
              /\ Bug = "term" \/ \E i \in 1..commit[n] : l[i].term = term[n]
Propose(n, c, kind, force) ==
    /\ Leading(n) /\ (kind = "drain" \/ Settled(n)) /\ Cardinality(commands) < MaxCommands
    /\ log' = [log EXCEPT ![n] = Append(@, Entry(term[n], c))]
    /\ commands' = commands \cup {[conf |-> c, prev |-> Conf(log[n]), kind |-> kind, force |-> force,
                                    held |-> \A x \in c.voters \ Conf(log[n]).voters :
                                               Prefix(SubSeq(log[n], 1, commit[n]), log[x])]}
    /\ UNCHANGED <<term, leads, commit, up, chosen>>

AddLearner(n, x) == LET c == Conf(log[n]) IN
                    /\ x \notin Members(c) /\ log[x] = <<>>
                    /\ Propose(n, [c EXCEPT !.learners = @ \cup {x}], "add", FALSE)
Promote(n, x) == LET c == Conf(log[n]) IN
                 /\ x \in c.learners
                 /\ Bug = "early" \/ Prefix(SubSeq(log[n], 1, commit[n]), log[x])
                 /\ Propose(n, [c EXCEPT !.voters = @ \cup {x}, !.learners = @ \ {x}], "promote", FALSE)
Drain(n, x) == LET c == Conf(log[n]) IN
               /\ x \in c.voters \ c.drained
               /\ Propose(n, [c EXCEPT !.drained = @ \cup {x}], "drain", FALSE)
Remove(n, x, force) ==
    LET c == Conf(log[n]) vs == c.voters \ {x} IN
    /\ x \in c.voters /\ x # n
    /\ Bug = "min" \/ Cardinality(vs) >= MinVoters
    /\ force \/ x \in c.drained \/ x \notin up
    /\ force \/ Bug = "domain" \/ ~Lopsided(vs) \/ Lopsided(c.voters)
    /\ Propose(n, [c EXCEPT !.voters = vs, !.drained = @ \ {x}], "remove", force)
\* The rejected alternative: a leader drops a voter it cannot reach, with no command.
AutoRemove(n, x) == LET c == Conf(log[n]) IN
                    /\ Bug = "auto" /\ Leading(n) /\ x \in c.voters /\ x # n /\ x \notin up
                    /\ log' = [log EXCEPT ![n] = Append(@, Entry(term[n], [c EXCEPT !.voters = @ \ {x}]))]
                    /\ UNCHANGED <<term, leads, commit, up, chosen, commands>>

\* The leader sends the first k entries of its log to a member of its latest or its committed configuration (raft-rs
\* keeps sending to a removed member until the removal applies). A follower keeps a longer log that already extends them.
Replicate(n, f, k) ==
    LET sent == SubSeq(log[n], 1, k) IN
    /\ n \in up /\ leads[n] /\ f \in up /\ f # n
    /\ f \in Members(Conf(log[n])) \cup Members(Conf(SubSeq(log[n], 1, commit[n])))
    /\ term[f] <= term[n] /\ k <= Len(log[n])
    /\ log' = [log EXCEPT ![f] = IF Prefix(sent, @) THEN @ ELSE sent]
    /\ commit' = [commit EXCEPT ![f] = IF k < commit[n] THEN @ ELSE commit[n]]
    /\ term' = [term EXCEPT ![f] = term[n]]
    /\ leads' = [leads EXCEPT ![f] = FALSE]
    /\ UNCHANGED <<up, chosen, commands>>

\* An entry of the leader's term commits on a quorum of the leader's latest configuration.
Commit(n, i) == /\ n \in up /\ leads[n] /\ commit[n] < i /\ i <= Len(log[n]) /\ log[n][i].term = term[n]
                /\ \E q \in SUBSET Nodes : Quorum(q, Conf(log[n]))
                                           /\ \A v \in q : Prefix(SubSeq(log[n], 1, i), log[v])
                /\ commit' = [commit EXCEPT ![n] = i]
                /\ chosen' = IF i > Len(chosen) THEN SubSeq(log[n], 1, i) ELSE chosen
                /\ UNCHANGED <<term, leads, log, up, commands>>

\* A crash or partition keeps the fsynced log and term. Neither touches the configuration.
Crash(n) == /\ n \in up /\ up' = up \ {n} /\ leads' = [leads EXCEPT ![n] = FALSE]
            /\ UNCHANGED <<term, log, commit, chosen, commands>>
Restart(n) == /\ n \notin up /\ up' = up \cup {n}
              /\ UNCHANGED <<term, leads, log, commit, chosen, commands>>

Next == \/ \E n \in Nodes : Crash(n) \/ Restart(n)
        \/ \E n \in Nodes, q \in SUBSET Nodes : Elect(n, q)
        \/ \E n, x \in Nodes : AddLearner(n, x) \/ Promote(n, x) \/ Drain(n, x) \/ AutoRemove(n, x)
                               \/ \E force \in BOOLEAN : Remove(n, x, force)
        \/ \E n, f \in Nodes, k \in 1..MaxLog : Replicate(n, f, k)
        \/ \E n \in Nodes, i \in 1..MaxLog : Commit(n, i)
Spec == Init /\ [][Next]_vars
\* A state constraint for configs that leave crashes to the others, so deeper traces fit (raft_members-four.cfg).
NoCrash == up = Nodes
\* One node down at a time, the most a group of three or four voters survives (raft_members.cfg).
OneDown == Cardinality(Nodes \ up) <= 1

TypeOK == /\ term \in [Nodes -> 0..MaxTerm] /\ up \subseteq Nodes /\ commit \in [Nodes -> 0..MaxLog]
          /\ \A n \in Nodes : Len(log[n]) <= MaxLog

Configs == {log[n][i].conf : n \in Nodes, i \in 1..MaxLog} \ {NoConfig}
SetIn(n) == {i \in 1..Len(log[n]) : log[n][i].set}
\* Every configuration in any log is the initial one or an operator's command.
OnlyCommanded == \A n \in Nodes : \A i \in SetIn(n) :
                   log[n][i].conf = Start \/ \E r \in commands : r.conf = log[n][i].conf
\* At most one leader per term.
OneLeader == \A a, b \in Nodes : leads[a] /\ leads[b] /\ term[a] = term[b] => a = b
\* Every node's committed log agrees with the chosen log: one consistent membership history.
Agree == \A n \in Nodes : Prefix(SubSeq(log[n], 1, commit[n]), chosen)
\* The chosen log only grows.
Chosen == [][Prefix(chosen, chosen')]_vars
\* No configuration has fewer than MinVoters voters.
MinKept == \A n \in Nodes : \A i \in SetIn(n) : Cardinality(log[n][i].conf.voters) >= MinVoters
\* A removal that leaves one failure domain with a majority, where none had it, was forced.
DomainsKept == \A r \in commands : r.kind = "remove" /\ Lopsided(r.conf.voters) /\ ~Lopsided(r.prev.voters)
                                     => r.force
\* A learner is promoted only once it holds the leader's committed log, so promoting it never leaves a quorum
\* that must wait for it to catch up.
CaughtUp == \A r \in commands : r.held
\* A node that its own latest configuration leaves out of the voters never leads.
NoStrayLeader == \A n \in Nodes : leads[n] /\ n \in up => n \in Conf(log[n]).voters
\* Not properties of the protocol: TLC must find them violated, so a removal and a promotion commit and the other
\* invariants are not vacuous (scripts/tlc.sh checks them as bug "reach").
NeverRemoved == \A i \in 1..Len(chosen) : chosen[i].set => Initial \subseteq chosen[i].conf.voters
NeverPromoted == \A i \in 1..Len(chosen) : chosen[i].set => chosen[i].conf.voters \subseteq Initial
=============================================================================
