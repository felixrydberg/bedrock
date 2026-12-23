# Write API Raft group model (#75 / B-09b)

`raft_writer.tla` checks the write API as a Raft group over the B-11 namespace databases, with its voters fixed. Like
`cell.tla`, it abstracts Raft's voting and log matching, which the embedded `raft` library implements, into one chosen
log with leader completeness. It checks Bedrock's side of that boundary, following
`crates/lib/src/replication/{quorum,writer}.rs`.

## Protocol

- **Commit.** A proposal commits once a majority has fsynced it (`Choose` requires the entry in a quorum's durable
  `log`, not its buffered `pending`). `Mode = "quorum"` acknowledges after the leader applied the entry;
  `Mode = "durable"` also waits until its namespace database represents it. Relays see what is acknowledged.
- **Apply.** Only a leader applies. On election it rebuilds every namespace from its remote-durable database
  (`sm = durable`) and replays the log after the truncation cutoff in order, skipping entries a database already
  represents (`k <= s.pos`). Applying assigns the namespace revision; a retry of a live idempotency key answers its
  original revision, and the lookup covers the durable retry records plus the retained tail (`s.keys`). Followers only
  keep the log.
- **Publish.** Any node that believes it leads may open a namespace database; a deposed leader cannot tell it is
  stale. Opening fences the previous handle (SlateDB's single writer, `epoch`), a fenced handle cannot flush, and a
  persist never moves the represented Raft position backwards. So a stale leader that reopens a database cannot
  publish older state.
- **Truncate.** The current leader truncates through a cutoff only when a native checkpoint of every namespace the
  truncated prefix touched covers that namespace's last entry in it. The checkpoint is taken from remote-durable state
  and is not the progress record; namespaces with no open handle count too. The record holds the cutoff index, term and
  voters, and becomes the Raft snapshot.
- **Crash.** A crash keeps fsynced logs and remote-durable databases and loses everything else: buffered log entries,
  applied state, open handles and their buffered batches.

## Invariants

| Invariant | Checks |
|---|---|
| `CommittedRecoverable` | Every committed entry is on a majority's fsynced log after the cutoff, or in its namespace's durable database |
| `NoLostAck` | Only committed entries are acknowledged |
| `DurableAck` | In durable mode an acknowledged entry is already in its durable database |
| `ConsistentApply` | A leader's namespace state equals the reference: each revision assigned once, none skipped, retries not reapplied |
| `StoreMatches` | A durable database holds exactly the committed prefix it represents |
| `NoRegression` | No process, stale or current, publishes an older database state (action property) |

## Deliberate bugs

| Bug | What it breaks | Caught by |
|---|---|---|
| `buffered` | commits on buffered, not fsynced, log entries | `CommittedRecoverable` |
| `uncommitted` | acknowledges an entry in the leader's log before it commits | `NoLostAck` |
| `retry-tail` | answers retries from durable records only, missing the retained tail | `ConsistentApply` |
| `replay` | replays entries a database already represents | `ConsistentApply` |
| `regress` | lets a persist move the represented position backwards | `NoRegression` |
| `unfenced` | lets a fenced handle flush | `NoRegression` |
| `progress` | truncates on a buffered progress record instead of a checkpoint | `CommittedRecoverable` |
| `closed` | leaves namespaces without an open handle out of truncation coverage | `CommittedRecoverable` |
| `early` (durable config) | acknowledges before the database is durable | `DurableAck` |

## Configs

All three use two namespaces, one idempotency key, `MaxTerm = 2` and `MaxEpoch = 2`.

| Config | Voters | Log length | Mode | Use |
|---|---|---|---|---|
| `raft_writer.cfg` | 3 | 2 | quorum | full check and the bugs |
| `raft_writer-durable.cfg` | 3 | 2 | durable | full check and `early` |
| `raft_writer-small.cfg` | 2 | 2 | quorum | quicker local run |

## Checks run on 2026-11-30

TLC 2.19 (tools jar v1.8.0), Java 24, `-Xmx4g`.

- `raft_writer-small.cfg`, 2 workers: no error; 140,259,707 states generated, 12,641,862 distinct, depth 33, in
  12 min 46 s.
- Every deliberate bug, 4 workers, each with its invariant alone, against the full configs: all nine caught (the
  largest needed about 155,000 distinct states).
- The full `raft_writer.cfg` and `raft_writer-durable.cfg` runs are recorded in the #75 report.

## Limits

The model covers one group and starts from empty databases. Groups on one node share a log store but no key of it (#106 /
B-65), so each is an instance of the model: a batch buffered with another group's is lost or kept whole, as here.

The model never loses a fsynced log, so the log store may not either. A torn tail, cut off in the middle of its last
record, holds nothing a sync covered and is dropped. A record that fails its checksum stops the log from opening, and a
failed sync stops every group's writes until a restart. A power cut that left an unsynced tail out of order can fail a
checksum and is refused too. Synced writes can still go unnoticed where RocksDB cannot tell damage from a torn tail: a
disk that drops the end of the log, zeroes part of it, or garbles a record's length near the end. An entry missing
between others is caught when its group's log opens.

### A refused log

A node refuses to start on a damaged log, and on one written before B-65, which has no group ID in its keys. The log is
the `raft` folder in the node's `data_dir`. Never delete the namespace databases: a new log starts from them.

- **Group of one that never added a member:** stop the node, delete the folder and start it again. In durable mode (the
  default) this loses no acknowledged write. In quorum mode it loses what the databases did not hold yet, and stopping
  the node does not write that out. Before an upgrade, stop the writes and wait until
  `bedrock_writer_persistence_lag_entries` stays at 0.
- **Any other voter:** remove the member, delete the folder, set `raft.join` and add it again as a new member (B-67).
  For an upgrade, do this one voter at a time. A removal must leave `raft.min_voters` voters, so a group at that minimum
  adds a new member first.

### A new log

In the code, a voter of a group creates an empty log only while `raft.bootstrap` is set, which is for the group's first
start: set it back to false once every voter has created its log. With it off, a voter that kept its disk restarts as
usual, and one with an empty replacement disk
refuses to start rather than vote again or lead without the committed entries it lost; it rejoins as a new member
with `raft.join` (B-67). While `raft.bootstrap` stays on, nothing stops a replaced disk from starting a new log. A group of one creates
its log over existing databases after the highest Raft position any of them represents, as if truncated there; in
durable mode that loses nothing, and in quorum mode a lost log loses what was committed but not yet persisted (the
issue's known limit). Two groups of one on one bucket, such as a replacement started while the old writer still runs,
share no log, so only the store's fence separates them. In durable mode neither loses an acknowledged write: the old
writer stops when it sees its last handle fenced, and one that reopens first displaces the replacement but finds
everything it acknowledged. In quorum mode both can acknowledge the same revision until one sees the other's fence, and
the writes the stopped one had not persisted are lost (#85 / B-59). Stop the old writer first.

A leader that finds another writer holds one of its namespaces stops serving every namespace, whichever path finds it:
persisting, a freshness read, cleanup, a recovery, a truncation checkpoint, a first load or a reopen. The API's `/ready`
answers 503 until that leadership ends (#205): a group of one restarts, while a voter of a larger group may also step
down, and is then as ready as any follower because it holds no database. In a group of one a fence counts only on the last handle the leader
opened, because its own reopen fences the earlier ones; in a larger group the reopened store decides. A fenced
leadership also drops the entries it has yet to apply, starts no open or truncation and gives up those under way, so
the entries stay in the log for a replay. What it applied before, it still persists and answers through the handles it
has: a store accepts that only while this leader owns it, so the next owner finds it. The model covers neither this
classification nor readiness.

This does not fully protect the replacement. Until the old leader finds the fence it may reopen a lost handle, and
SlateDB takes ownership inside the open: once the request that raises the manifest's writer epoch is sent, giving up the
open does not recall it. An open given up after that owns the store without a handle to close, and its background tasks
run until another writer opens the namespace or the process exits. Either way the replacement loses that namespace and turns unready in turn.

Route traffic by `/ready`; restart on it only once the other writer is stopped. A group of one opens every namespace as
it starts, which fences the other writer, so two writers restarted by their probes would fence each other for ever.

No fairness or liveness is checked. The model does not prove raft-rs's voting, SlateDB's fencing implementation or
checkpoint internals, retry expiry (`materialized.tla` checks it), multi-key values, bulk atomicity (also
`materialized.tla`), relay streams, or membership changes: [`raft_members.tla`](raft_members.md) checks those (#108 /
B-67). Restoring a namespace from its checkpoint is not
automated: the live database always covers its checkpoint, and the checkpoint is what keeps a truncated prefix
recoverable if the live database must be rolled back.
