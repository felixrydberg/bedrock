# Write API Raft membership model (#108 / B-67)

`raft_members.tla` checks how the write API's Raft group ([`raft_writer.tla`](raft_writer.md)) changes its voters. A
node that is down looks the same as one that is gone, and a voter may hold committed entries that no namespace database
has yet, so voters change only by an operator's command and only past safety checks. The code is
`crates/lib/src/replication/quorum.rs` (`Actor::member`, `removable`, `admit`, `Joining`) and the control routes in
`crates/api/src/lib.rs`.

`raft_writer.tla` folds voting into one chosen log over fixed voters. Here votes, log copies and commits are explicit,
and each is decided by the deciding node's own configuration, which is what goes wrong when membership changes are
unsafe. Namespace databases are left to `raft_writer.tla`.

## Protocol

- **Configuration.** The voters, learners and drained voters. The latest configuration in a node's log is the one in
  force there. The founding voters' configuration is the group's first entry; a joining node starts with an empty log.
- **One change at a time.** Add a learner, promote it, or remove a member. A leader proposes one only after it has
  committed its own term's first entry and every earlier change (raft-rs's pending-configuration index, which the code
  checks itself, since raft-rs would otherwise turn the second change into an empty entry). Draining is a plain entry
  that only marks a voter.
- **Promotion.** Only a learner whose log holds the leader's committed log is promoted.
- **Removal.** At least `MinVoters` voters stay, even when forced. A group founded with fewer may grow, and then
  never shrinks below `MinVoters`. The leader is never removed while it leads: the code
  first hands leadership to a caught-up voter, and the operator retries on it. Unless forced, the target must be drained
  or unreachable, and the removal must not leave one failure domain holding a majority of the voters unless one already
  did. A forced removal is recorded (logged in the code).
- **Traffic.** A node only campaigns while its own configuration lists it as a voter, and a voter grants its vote only
  to a member of its own configuration. In the code a node refuses every packet from an ID below its next unused ID that
  is no longer a member (`admit`), so a removed voter that restarts, even one that never learned of its removal, cannot
  disturb the group.
- **No automatic change.** Crashes and partitions never change a configuration; writes stop without a majority.

## Invariants

| Invariant | Checks |
|---|---|
| `OnlyCommanded` | Every configuration in any log is the founding one or an operator's command |
| `OneLeader` | At most one leader per term |
| `Agree` | Every node's committed log is a prefix of the chosen log: one membership history |
| `Chosen` | The chosen log only grows (action property) |
| `MinKept` | No configuration has fewer than `MinVoters` voters |
| `DomainsKept` | A removal that leaves one failure domain with a majority, where none had it, was forced |
| `CaughtUp` | A promoted learner held the leader's committed log |
| `NoStrayLeader` | A node that its own configuration leaves out of the voters never leads |

## Deliberate bugs

| Bug | What it breaks | Config | Caught by |
|---|---|---|---|
| `stray` | a node outside its own voters campaigns, and voters accept a non-member | small | `NoStrayLeader` |
| `two` | a change is proposed before the previous one committed: {n1, n2, n3} to {n1, n2} to {n1} gives the disjoint quorums {n2, n3} and {n1} | two | `Agree` |
| `term` | a leader changes the voters before its term's first entry commits, so an older leader's uncommitted change wins a later election | four | `Chosen` |
| `auto` | a leader drops an unreachable voter without a command (the rejected alternative) | small | `OnlyCommanded` |
| `min` | a removal goes below `MinVoters` | small | `MinKept` |
| `domain` | the failure-domain check is skipped | four | `DomainsKept` |
| `early` | a learner is promoted before it holds the committed log | small | `CaughtUp` |
| `reach` (not a bug) | `NeverRemoved` and `NeverPromoted` must be violated, so removals and promotions commit | small | |

## Configs

`MaxCommands` bounds the operator commands across all leaders. Run times are at 2 TLC workers.

| Config | Nodes | Founding voters | Domains | `MinVoters` | `MaxTerm` | `MaxLog` | `MaxCommands` | Crashes | States | Use |
|---|---|---|---|---|---|---|---|---|---|---|
| `raft_members.cfg` | 4 | n1–n3 | {n1, n4}, {n2}, {n3} | 3 | 2 | 5 | 2 | one node at a time (`OneDown`) | 7.2M, 30 min | a fourth node joins and is promoted |
| `raft_members-small.cfg` | 3 | n1, n2 | {n1, n3}, {n2} | 2 | 2 | 6 | 5 | any | 2.6M, 9 min | join, promote and remove; most bugs |
| `raft_members-two.cfg` | 3 | n1–n3 | one each | 1 | 2 | 4 | 3 | any | 2.9M, 8 min | removals down to one voter; `two` |
| `raft_members-four.cfg` | 4 | n1–n4 | {n1, n4}, {n2}, {n3} | 3 | 3 | 4 | 2 | none (`NoCrash`) | 6.4M, 43 min | removals among four voters over three terms; `term`, `domain` |

A candidate campaigns one term above the highest term it or its quorum has seen, which folds failed campaigns into one
step. Each four-node config gives up something to finish: `raft_members.cfg` crashes one node at a time and stops after
the join and promotion, and `raft_members-four.cfg` has no crashes so the nine-step `term` trace is reached. The
three-node configs crash and restart every node.

## Limits

- raft-rs decides with the configuration it has applied, and checks the pending-configuration index before a change;
  the model uses the latest configuration in the log (Raft's single-server rule). They differ from the change entry
  until it is applied: while a promotion of a fourth voter is pending, the model needs three of the four voters for it
  and for every entry after it, while raft-rs, until `apply_conf_change`, commits the promotion and the writes behind it
  with two of the three old voters. With one change at a time and a leader that waits for its own term's first entry,
  either rule keeps the quorums of consecutive configurations overlapping, but the model does not check raft-rs's
  applied-configuration rule itself.
- A restarted node campaigns on its own only when the latest configuration in its log, applied or not, makes it the
  only voter (`alone`), which matches the model's rule.
- In the code the snapshot carries the membership as of the last applied entry, which may be past the snapshot's
  index, and a replay skips changes the membership already reflects (each ID only goes learner, voter, removed). The
  model has no snapshots.
- The join handshake is not modelled: a joining node takes its member ID only from a leader's invitation, which goes
  only to a learner the leader holds no progress for, so a blank disk at a current member's address cannot take that
  member's ID and vote again.
- Reachability and drains only decide whether a non-forced removal is allowed; the model checks the resulting
  configurations, not the timing of the leader's reachability window.
- Writes are left out: they commit like any entry, and each leader's first entry stands in for them. No fairness or
  liveness is checked.
