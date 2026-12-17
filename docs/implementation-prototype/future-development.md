# Future development

These are possible directions for later work, not accepted scope or implemented features. Existing issue requirements,
the feature draft and recorded decisions remain authoritative until explicitly amended.

## Horizontally scaled API writers

B-09b starts with one Raft group for the core region. A future multi-group API could distribute write ordering and
materialization across API nodes while keeping KV nodes focused on reads. This is a scaling direction to evaluate after
the single-group protocol is implemented and hardened, not a prerequisite for the current B-11 or B-23 work.

Use a bounded number of writer shards and assign each `(dataset, namespace)` to one shard. The shard design was
decided in #105 / B-64 ([`appointed_writer.md`](../spec/appointed_writer.md)): each shard's log has an appointed
sequencer and no election of its own, and the B-09b group is the root that appoints sequencers, fails them over,
changes replica sets and owns the namespace-to-shard assignment. Nothing is built until a measured need; since S-18,
customer-KV writers run as kv actors on `bedrock-volume`, leaving the B-09b group only the system datasets.
Different shards can have sequencers on different API nodes, and each namespace keeps its own SlateDB database. A group
can serve many namespaces, avoiding the cost of a separate consensus group for every idle namespace. Group count,
placement and the need for dedicated groups for hot namespaces require measurement. One hot namespace still has a
single ordered writer; splitting a namespace is a separate design.

The design must address:

- **Routing and ownership:** route all mutations for a namespace to its current group leader. Membership changes or
  a stale routing view cannot authorize a second group to write the namespace. Namespace-to-group routing is distinct
  from `(namespace, key)` cache affinity for KV reads.
- **Failover and durability:** acknowledge only after the group's configured durable quorum commits the write. Recover
  acknowledged but not yet SlateDB-durable entries, namespace revisions and retry records before serving as required.
  A group without a quorum cannot commit writes.
- **Storage fencing:** fence stale SlateDB publishers across leadership changes; Raft terms alone do not fence object
  storage. Preserve atomic state, revision and retry persistence and the separate committed, durable and reader-visible
  positions. Minimum-revision reads still require a sufficiently current view or coherent recent-state path.
- **Rebalancing:** moving a namespace between groups needs an ordered handoff, a single-authority cutover, fencing and
  recovery. Changing a hash or adding an API node alone does not safely move ownership. Define log truncation and
  checkpoint rules for namespaces shared by a group, including closed namespaces.
- **Scope and validation:** define batch/transaction guarantees across namespaces and groups explicitly; independent
  groups do not provide cross-group atomicity. Specify resource budgets, isolation, placement and failure domains.
  Update the TLA+ protocol before implementation and rerun the applicable B-23 checks and nightly history.

The shared interfaces may eventually need a group identity and routing contract, but their design is not a requirement
to add speculative multi-group machinery to the initial single-group implementation.

## Cloudflare Pages compatibility API

Decision 17 makes a deployment one kind: a Worker with static assets. A Pages-compatible API can sit on top as a
translation layer at publish time, added once Workers with assets work end to end:

- `_redirects` and `_headers` parse into the deployment's routing config.
- A `functions/` directory compiles into a Worker bundle, as wrangler does; `_routes.json` becomes the run-the-Worker-first
  rules.
- Pages-only features (preview deployments per git branch, project aliases) map onto deployment records and host names.

Nothing Pages-specific exists in the backend after publish.
