# Graph Report - mystifying-satoshi-0d2cb7  (2026-12-13)

## Corpus Check
- 389 files · ~513,750 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 89 file(s) not represented in the graph (top: .cfg 49, .tla 23, .toml 6)

## Summary
- 10151 nodes · 28293 edges · 343 communities (302 shown, 41 thin omitted)
- Extraction: 93% EXTRACTED · 7% INFERRED · 0% AMBIGUOUS · INFERRED: 1937 edges (avg confidence: 0.74)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `6661f0eb`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- StorageResult
- unit/store.rs
- relay/tests/unit/placement.rs
- slot.rs
- Store
- vopr.rs
- cold.rs
- task/mod.rs
- NodeId
- NodeConfig
- Handle
- actor_workload.rs
- unit/client.rs
- sleep.rs
- db.rs
- StorageHealth
- Storage
- lib/tests/relays.rs
- src/relays/introspection.rs
- lib/src/cdn.rs
- cold/mod.rs
- volume_repair.rs
- TcpStream
- src/storage/rocksdb.rs
- src/artifact_transfer.rs
- SocketAddr
- kv/src/operations.rs
- builtin.rs
- gateway/src/lib.rs
- src/transport/tls.rs
- src/serve.rs
- unit/relays/client.rs
- src/replication/materialized.rs
- tests/membership.rs
- actors/host.rs
- support/websockets.rs
- unit/reconciliation/rebuild.rs
- vopr/kv.rs
- src/retention.rs
- SimEngine
- src/storage/slate.rs
- crash/src/operations.rs
- tests/history.rs
- NamespaceFactory
- crash/src/cdn.rs
- StreamKey
- GlobalRng
- Run
- materialized_writer.rs
- relay/src/membership.rs
- Stream
- src/node.rs
- tests/artifact_transfer.rs
- unit/artifact_transfer.rs
- unit/health/protection.rs
- kv_actor.rs
- subscriptions.rs
- src/relays.rs
- lib/src/membership.rs
- src/replication/quorum.rs
- lib/src/actors.rs
- Actor
- crash/src/kv.rs
- volume_cell.rs
- arc
- raft_members.rs
- super
- Artifacts
- types.rs
- disk.rs
- sim/tests/gateway.rs
- src/relays/siblings.rs
- unit/replication/writer.rs
- crash/src/lib.rs
- Instance
- Consumer
- unit/repair.rs
- unit/artifact_storage.rs
- actors/sockets.rs
- Error
- Peers
- lib/src/kv.rs
- src/relays/client.rs
- unit/relays/siblings.rs
- unit/health/storage.rs
- unit/storage/slate.rs
- control/server.rs
- std/net/rpc.rs
- Client
- src/health/fallback.rs
- Drain
- src/relays/replay.rs
- raft.rs
- StorageResult
- actor_routing.rs
- compute_binary.rs
- unit/datasets.rs
- Writer
- BEDROCK_ADMIN_LISTEN
- Admin
- relay/tests/unit/membership.rs
- Actor
- Health
- MemoryEngine
- Spans
- api/src/lib.rs
- thread_rng
- tests/operations.rs
- unit/storage/rocksdb.rs
- kv/src/namespaces.rs
- Directory
- unit/relays/server.rs
- unit/membership/control.rs
- network.rs
- sim/fs.rs
- src/volume.rs
- tests/volume.rs
- gateway/src/actors.rs
- cache.rs
- actor_cells.rs
- actor_host.rs
- src/repair.rs
- x-cdn
- Unified Distributed Metadata & KV Architecture
- actor_alarms.rs
- btreemap
- tests/actors.rs
- Status
- reviews
- Sockets
- unit/actors.rs
- leader.rs
- failover.rs
- 3. Drafts
- addr.rs
- src/reconciliation.rs
- l2_span
- KeyRange
- unit/cdn.rs
- Database
- l2_key
- actor_history.rs
- tcp.rs
- harness.rs
- src/health/protection.rs
- Hub
- sim/tests/relays.rs
- NodeHandle
- Garble
- cdn_gc.rs
- unit/transport/tls.rs
- cdn_holders.rs
- socket_callbacks.rs
- AbortHandle
- unix/stream.rs
- unit/health/fallback.rs
- pb
- src/alarms.rs
- sim/src/storage.rs
- src/gc.rs
- Writer
- src/auth.rs
- cdn_l2.rs
- tests/websockets.rs
- SweepTests
- Kind
- unit/sockets.rs
- foyer.rs
- src/http.rs
- kv/src/storage.rs
- unit/transport.rs
- src/relays/fresh.rs
- relay_load.rs
- Assumptions
- src/relays/server.rs
- unit/relays/sources.rs
- Watched
- kv-eu-1
- Stateful compute on Bedrock — plan v2
- actor_dc_change.rs
- unit/alarms.rs
- ucx.rs
- ToSocketAddrs
- tests/namespaces.rs
- handoff.rs
- storage_contract.rs
- actor_dc_restore.rs
- volume_cold.rs
- btreeset
- Endpoint
- src/reads.rs
- Range
- unit/health/scrub.rs
- unit/reconciliation.rs
- unit/replication/quorum.rs
- Fingerprint
- services
- steps
- .check
- writes.rs
- actors/serve.rs
- unit/reconciliation/drain.rs
- driver.rs
- unit/relays/replay.rs
- Placement
- Memory
- writer/namespace.rs
- s3_contract.rs
- src/websockets.rs
- tests/tls.rs
- full_replica.rs
- net/erpc.rs
- IpVirtualServer
- src/cells.rs
- actor.rs
- 5. GitHub issue compatibility audit — 2026-10-29
- vopr.sh
- kv/tests/unit/storage.rs
- actors/cells.rs
- hash_of
- intake.rs
- markers.rs
- unit/s3/object.rs
- Verified
- Disk
- Audit — #138 Implement compute actor host with SQLite storage and execution seam
- MemoryDatabase
- src/sockets.rs
- src/datasets/capabilities.rs
- Caller
- UdpSocket
- Error
- Audit — #139 Repair volume slots and enhance node reporting for readiness
- spec/README.md
- Bedrock agent instructions
- src/s3/object.rs
- kv/tests/unit/namespaces.rs
- Audit — #134 volume client in Compute (S-04)
- Actor volume protocol model (S-02 / #110, S-02b / #131)
- RecvMsg
- Input
- allocations.rs
- api
- Hibernatable WebSockets (#123 / S-15)
- bedrock-lib
- .get
- .fetch
- MemberError
- N — Shared platform infrastructure (future)
- 15. Storage-Agnostic Fault Tolerance
- Mode
- compute/tests/unit/storage.rs
- Lru<K, V>
- unit/health.rs
- unit/node.rs
- Cell membership (#15 / B-12), L2 placement directory (#19 / B-16), storage health (#13 / B-14) and range handoff (#22 / B-21)
- lib/tests/unit/membership.rs
- args
- relay
- Node security: mutual TLS, certificates and private networking
- CDN Implementation Plan
- H — First KV implementation
- Relay protocol (#14 / B-17, #16 / B-18)
- src/relays/sources.rs
- src/s3.rs
- generation
- cdn
- kv
- cdn-eu-1
- cdn-eu-2
- cdn-eu-3
- cdn-us-2
- cdn-us-3
- kv-eu-2
- kv-eu-3
- kv-us-1
- kv-us-2
- kv-us-3
- quicksilver-eu-1
- quicksilver-eu-2
- quicksilver-eu-3
- quicksilver-us-1
- quicksilver-us-2
- relay-eu-1
- relay-eu-2
- relay-us-1
- relay-us-2
- quicksilver
- G — Shared core: reconciliation, recovery and hardening
- Service
- Keyspace
- PR #153 — Rebuild only the damaged ranges of a quarantined engine (#103 / B-62)
- C — Shared core: replication
- J — KV refinements
- K — CDN refinements
- Future development
- 19. Implementation Phases
- Write API Raft group model (#75 / B-09b)
- crash.sh
- streamext
- StoreFault
- run
- services
- 3. CDN-Specific Implementation
- L — Compute and deploy control plane (future)
- 10. Regional Relays
- Write API Raft membership model (#108 / B-67)
- Storage recovery model (#11 / B-11)
- path
- Fault
- MadSim
- F — Shared core: relays
- tlc.sh
- Signalling
- NoArtifacts
- lagging
- lib/src/lib.rs
- S-20b / #148 validation
- B-11 atomic namespace persistence safety model
- main
- main
- main
- main
- main
- main
- main
- .fmt
- Leading<'_, Key, Value>

## God Nodes (most connected - your core abstractions)
1. `StorageResult` - 555 edges
2. `StorageEngine` - 178 edges
3. `Admin` - 132 edges
4. `Peers` - 124 edges
5. `StorageError` - 105 edges
6. `Actor` - 96 edges
7. `KeyRange` - 93 edges
8. `MemoryEngine` - 87 edges
9. `Writer` - 86 edges
10. `NodeId` - 84 edges

## Surprising Connections (you probably didn't know these)
- `drive()` --calls--> `coalesced()`  [INFERRED]
  tests/crash/src/cdn.rs → crates/cdn/src/artifact_transfer.rs
- `scenario()` --calls--> `retained()`  [INFERRED]
  tests/sim/tests/cdn_retention.rs → crates/cdn/src/retention.rs
- `delete()` --calls--> `slot_nodes()`  [INFERRED]
  tests/sim/tests/actor_workload.rs → crates/compute/src/actors/volume/slot.rs
- `slots()` --calls--> `slot_nodes()`  [INFERRED]
  tests/sim/tests/volume_cell.rs → crates/compute/src/actors/volume/slot.rs
- `an_unknown_refusal_code_counts_for_no_quorum()` --calls--> `counts()`  [INFERRED]
  crates/compute/tests/unit/volume.rs → tests/sim/tests/volume_repair.rs

## Import Cycles
- 1-file cycle: `crates/lib/src/cdn.rs -> crates/lib/src/cdn.rs`
- 1-file cycle: `crates/relay/src/membership/control/disk.rs -> crates/relay/src/membership/control/disk.rs`
- 1-file cycle: `crates/lib/src/transport.rs -> crates/lib/src/transport.rs`
- 1-file cycle: `crates/quicksilver/src/lib.rs -> crates/quicksilver/src/lib.rs`
- 1-file cycle: `tests/crash/src/lib.rs -> tests/crash/src/lib.rs`
- 1-file cycle: `crates/lib/src/transport/tls.rs -> crates/lib/src/transport/tls.rs`
- 1-file cycle: `tests/crash/src/volume.rs -> tests/crash/src/volume.rs`
- 1-file cycle: `crates/volume/src/cold/db.rs -> crates/volume/src/cold/db.rs`
- 1-file cycle: `crates/lib/tests/support/s3_contract.rs -> crates/lib/tests/support/s3_contract.rs`
- 1-file cycle: `crates/lib/tests/support/storage_contract.rs -> crates/lib/tests/support/storage_contract.rs`
- 1-file cycle: `vendor/madsim/src/sim/rand.rs -> vendor/madsim/src/sim/rand.rs`
- 2-file cycle: `crates/lib/src/replication/writer.rs -> crates/lib/src/replication/writer/leader.rs -> crates/lib/src/replication/writer.rs`
- 2-file cycle: `crates/lib/src/replication/writer.rs -> crates/lib/src/replication/writer/leadership.rs -> crates/lib/src/replication/writer.rs`
- 2-file cycle: `vendor/madsim/src/sim/net/tcp/listener.rs -> vendor/madsim/src/std/net/tcp.rs -> vendor/madsim/src/sim/net/tcp/listener.rs`
- 2-file cycle: `crates/cdn/src/artifact_storage.rs -> crates/cdn/src/artifact_storage/filesystem.rs -> crates/cdn/src/artifact_storage.rs`
- 2-file cycle: `crates/cdn/src/artifact_storage.rs -> crates/cdn/src/artifact_storage/foyer.rs -> crates/cdn/src/artifact_storage.rs`
- 2-file cycle: `crates/cdn/src/artifact_storage.rs -> crates/cdn/tests/support/memory.rs -> crates/cdn/src/artifact_storage.rs`
- 2-file cycle: `crates/cdn/src/artifact_storage.rs -> crates/cdn/src/artifact_storage/l1.rs -> crates/cdn/src/artifact_storage.rs`
- 2-file cycle: `crates/relay/src/membership/control/disk.rs -> tests/crash/src/lib.rs -> crates/relay/src/membership/control/disk.rs`
- 2-file cycle: `crates/cdn/src/artifact_transfer.rs -> crates/cdn/src/retention.rs -> crates/cdn/src/artifact_transfer.rs`

## Communities (343 total, 41 thin omitted)

### Community 0 - "StorageResult"
Cohesion: 0.03
Nodes (26): L1, BYTES_PER_SECOND, PAUSE, ranges(), SLICES, start(), verify(), Names (+18 more)

### Community 1 - "unit/store.rs"
Cohesion: 0.07
Nodes (104): a_join_guard_leaves_the_heartbeat_set_when_dropped(), a_lost_slots_stale_acknowledgement_commits_nothing(), a_waiter_woken_by_a_late_acknowledgement_after_the_fence_fails(), a_writer_left_with_one_voting_slot_stops_serving(), a_writer_with_fewer_than_two_slots_taking_appends_stops_serving(), alarms_follow_the_commit_point_and_survive_log_pruning(), an_unknown_refusal_code_counts_for_no_quorum(), an_unreachable_cell_with_one_slot_is_placed_as_a_slot_that_fails() (+96 more)

### Community 2 - "relay/tests/unit/placement.rs"
Cohesion: 0.05
Nodes (75): sub_bucket(), assign(), below(), By, Bytes, Hash, Load, EMPTY (+67 more)

### Community 3 - "slot.rs"
Cohesion: 0.06
Nodes (51): handover(), HANDOVER_FLUSH, import(), importable(), moved(), Host, Joined, Node (+43 more)

### Community 4 - "Store"
Cohesion: 0.04
Nodes (38): WriteBatch, AlarmCandidate, AlarmSummary, answer(), bad_alarm_key(), buried(), endings(), lease_ended() (+30 more)

### Community 5 - "vopr.rs"
Cohesion: 0.03
Nodes (77): a_restart_keeps_acknowledged_data(), ALL, ALLOCATOR, api(), API, BULK_KEYS, BULKS, CDNS (+69 more)

### Community 6 - "cold.rs"
Cohesion: 0.08
Nodes (61): merge(), a_bounded_flush_continues_after_an_overwrite_prefix(), a_crash_between_flush_and_truncation_applies_nothing_twice(), a_deleted_actor_is_purged_in_the_normal_flush_batch(), a_deleted_actor_keeps_its_keys_during_the_grace_period(), a_fenced_maintainer_stops_writing_and_waits(), a_first_slot_move_copies_the_actor_into_the_new_cell(), a_handoff_copies_nothing_and_closing_a_reader_deletes_nothing() (+53 more)

### Community 7 - "task/mod.rs"
Cohesion: 0.05
Nodes (41): current_task(), enter_task(), MSG, TaskEnterGuard, try_current_task(), init_logger(), Builder, Builder<'a> (+33 more)

### Community 8 - "NodeId"
Cohesion: 0.05
Nodes (28): RpcFuture, bounce(), draw(), hook(), partition(), pause(), RpcFault, Delay (+20 more)

### Community 9 - "NodeConfig"
Cohesion: 0.04
Nodes (43): artifacts(), CACHE_MEMORY_MB, CacheEngine, Filesystem, Foyer, CdnConfig, DATASETS, default_cache_mb() (+35 more)

### Community 10 - "Handle"
Cohesion: 0.04
Nodes (17): enter(), EnterGuard, try_current(), RuntimeMetrics, Handle, NodeBuilder, NodeBuilder<'a>, panic_with_info() (+9 more)

### Community 11 - "actor_workload.rs"
Cohesion: 0.05
Nodes (64): actor(), ACTORS, addresses(), ALARM_IN, all_heartbeats(), API, Bug, DroppedAlarm (+56 more)

### Community 12 - "unit/client.rs"
Cohesion: 0.05
Nodes (40): a_deeper_level_that_fails_keeps_the_cells_found(), cells(), concurrent_refreshes_share_one_walk_and_a_failure_is_reused_until_min_refresh(), Frames, Relay, get_artifact(), a_behind_holder_passes_the_read_to_the_next_owner(), a_list_merges_ranges_in_key_order_and_pages() (+32 more)

### Community 13 - "sleep.rs"
Cohesion: 0.05
Nodes (24): current(), internal_interval_at(), Interval, interval(), interval_at(), MissedTickBehavior, Burst, Delay (+16 more)

### Community 14 - "db.rs"
Cohesion: 0.06
Nodes (24): Entry, Bucket, Catalog, catalog_path(), collect(), collect_page(), context(), decode_version() (+16 more)

### Community 15 - "StorageHealth"
Cohesion: 0.06
Nodes (23): ErrorLabels, list(), LISTED, listed(), merged(), Monitored, MonitoredSnapshot, NARROWED (+15 more)

### Community 16 - "Storage"
Cohesion: 0.06
Nodes (15): Barrier, Db, File, FILES, Inner, lock(), PAGE, page_of() (+7 more)

### Community 17 - "lib/tests/relays.rs"
Cohesion: 0.08
Nodes (55): content(), a_bulk_across_two_ranges_reaches_each_range_with_exactly_its_own_keys(), admin_get(), caught_up(), commit(), DEADLINE, empty_authoritative_bootstrap_is_confirmed_through_relays_before_readiness(), failed_auth_recovery_does_not_starve_quicksilver_on_the_same_connection() (+47 more)

### Community 18 - "src/relays/introspection.rs"
Cohesion: 0.06
Nodes (35): Item, Reply, candidates(), Collector, counters(), Dataset, decode(), DISCONNECTS_KEPT (+27 more)

### Community 19 - "lib/src/cdn.rs"
Cohesion: 0.07
Nodes (34): API_TIMEOUT, Arc<Writer>, ATTEMPTS, Bulks, Changes, DEADLINE, deployment(), Error (+26 more)

### Community 20 - "cold/mod.rs"
Cohesion: 0.08
Nodes (36): database(), Generation, add(), BEHIND_WAIT, close(), Cold, copy(), COPY_ATTEMPTS (+28 more)

### Community 21 - "volume_repair.rs"
Cohesion: 0.08
Nodes (38): A, a_deleted_actor_never_opens_again_through_appends_wipe_and_handoff_and_seeds_replay(), a_new_owner_copies_only_from_a_sealed_leaving_owner(), a_populating_owner_takes_no_reservation(), a_repaired_slot_does_not_vote_before_a_newer_claim_commits(), a_repaired_slot_keeps_the_reservations_it_copied_as_its_floor(), a_wiped_slot_repairs_and_hands_off_without_losing_commits_and_seeds_replay(), actor() (+30 more)

### Community 22 - "TcpStream"
Cohesion: 0.04
Nodes (9): get(), introspection_and_labelled_metrics_respond(), metrics_health_and_readiness_respond(), pump(), TcpListener, disconnect_and_recovery(), Payload, TcpStream (+1 more)

### Community 23 - "src/storage/rocksdb.rs"
Cohesion: 0.06
Nodes (17): current(), DATA, data_key(), Db, ENGINE, error(), file_in(), KEY_END (+9 more)

### Community 24 - "src/artifact_transfer.rs"
Cohesion: 0.08
Nodes (23): answer(), AsPeers, Cache, CHUNK, coalesced(), Flow, found(), FromS3 (+15 more)

### Community 25 - "SocketAddr"
Cohesion: 0.07
Nodes (20): SocketAddr, bind(), connect_send_recv(), Endpoint, EndpointSocket, localhost(), Mailbox, Message (+12 more)

### Community 26 - "kv/src/operations.rs"
Cohesion: 0.10
Nodes (32): bulk_delete(), bulk_get(), bulk_put(), bulk_size(), BulkGet, BulkPair, decode(), delete_value() (+24 more)

### Community 27 - "builtin.rs"
Cohesion: 0.08
Nodes (39): answer(), change(), CLEAN_PAGE, corrupt(), DATA, decode_retained(), decode_row(), EVENT (+31 more)

### Community 28 - "gateway/src/lib.rs"
Cohesion: 0.06
Nodes (19): auth_engine(), DATASET, Gateway, GatewayConfig, INTERNAL_LIMIT, join_keys(), keys(), KEYS (+11 more)

### Community 29 - "src/transport/tls.rs"
Cohesion: 0.06
Nodes (20): TlsConfig, Io, parse_identity(), server(), T, Connector, HANDSHAKE_TIMEOUT, Identity (+12 more)

### Community 30 - "src/serve.rs"
Cohesion: 0.09
Nodes (17): blocking(), check(), COMPUTE, ENDING_BUDGET, GAP_LOOKUP, GAP_WAIT, holder(), KindLabel (+9 more)

### Community 31 - "unit/relays/client.rs"
Cohesion: 0.10
Nodes (50): a_commit_retires_cursors_an_unknown_split_left_on_parts_of_its_range(), a_held_range_is_forgotten_only_once_the_view_confirms_the_drop(), a_quarantined_scope_asks_for_no_recovery_until_its_rebuild(), a_range_consumer_marks_its_namespace_so_a_restart_resumes_it(), a_range_rebuild_recovers_only_the_overlapping_scopes(), a_range_takes_its_share_of_a_bulk_and_refuses_one_holding_other_keys(), a_replayed_bulk_never_brings_back_keys_a_later_revision_deleted(), a_retried_split_retires_progress_an_earlier_attempt_left_on_a_part() (+42 more)

### Community 32 - "src/replication/materialized.rs"
Cohesion: 0.09
Nodes (26): checkpoint_position(), Committed, context(), decode_state(), DEFAULT_RETENTION_MS, FORMAT_VERSION, key(), Materialized (+18 more)

### Community 33 - "tests/membership.rs"
Cohesion: 0.09
Nodes (47): default_replicas(), api(), API, autonomous_cell(), CELL_RELAYS, check_data(), control_write(), drain_state() (+39 more)

### Community 34 - "actors/host.rs"
Cohesion: 0.08
Nodes (20): ActorHost, alarms(), AlarmTimer, Awake, Busy, Cell, cleanup(), IDLE (+12 more)

### Community 35 - "support/websockets.rs"
Cohesion: 0.07
Nodes (14): Executor, actor(), ComputeEndpoint, Control, Durability, DurabilityState, Fixed, Fixture (+6 more)

### Community 36 - "unit/reconciliation/rebuild.rs"
Cohesion: 0.07
Nodes (27): a_restart_during_a_range_rebuild_still_refuses_the_range(), a_retry_waits_for_an_abandoned_verification_pass(), a_span_inside_its_held_range_counts_once_towards_the_width(), Blocked, corruption(), damage_in_one_range_rebuilds_only_that_range_while_the_rest_serves(), failed_rebuild_stays_quarantined_and_retries_until_validated(), Gated (+19 more)

### Community 37 - "vopr/kv.rs"
Cohesion: 0.10
Nodes (46): adopt(), answered(), Arrival, BULK_KEYS, bulk_read(), client(), CLIENTS, converge() (+38 more)

### Community 38 - "src/retention.rs"
Cohesion: 0.07
Nodes (25): Absent, Action, Evict, Fetch, ASK_EVERY, Error, Busy, Failed (+17 more)

### Community 39 - "SimEngine"
Cohesion: 0.08
Nodes (8): block_name(), block_of(), Damage, SimEngine, SimSnapshot, Undo, Batch, Whole

### Community 40 - "src/storage/slate.rs"
Cohesion: 0.07
Nodes (19): NamespaceReader, NamespaceScan, valid_identity(), cache_scope(), checkpoint_id(), context(), DEFAULT_READER_CACHE_BYTES, engine_error() (+11 more)

### Community 41 - "crash/src/operations.rs"
Cohesion: 0.12
Nodes (33): checks_fire(), drive(), driver(), followed_prefix(), healthy(), inspect(), liveness(), Outcome (+25 more)

### Community 42 - "tests/history.rs"
Cohesion: 0.10
Nodes (50): check_handoff(), OwnerState, Leaving, Populating, Ready, a_bootstrap_cannot_overrule_an_acknowledged_write(), a_bootstrap_leaves_its_gap_unknown_until_it_settles(), a_bulk_changes_every_key_at_one_revision_and_half_of_it_is_caught() (+42 more)

### Community 43 - "NamespaceFactory"
Cohesion: 0.07
Nodes (34): around(), engine(), EngineOpener, Hooks, hooks(), install(), namespaces(), rpc() (+26 more)

### Community 44 - "crash/src/cdn.rs"
Cohesion: 0.10
Nodes (31): File, Attempt, Broke, Waiting, back(), broke(), BULK_MAX_BYTES, cdn_nodes() (+23 more)

### Community 45 - "StreamKey"
Cohesion: 0.09
Nodes (12): reports_holdings(), key(), span(), Held, Interest, MemberKey, Hub, Hub (+4 more)

### Community 46 - "GlobalRng"
Cohesion: 0.06
Nodes (13): Simulator, simulator(), CCRandomGenerateBytes(), getentropy(), getrandom(), GlobalRng, init_std_random_state(), Inner (+5 more)

### Community 47 - "Run"
Cohesion: 0.13
Nodes (36): Acknowledged, Arrival, check_samples(), claim(), copies(), crash(), damage(), drive() (+28 more)

### Community 48 - "materialized_writer.rs"
Cohesion: 0.09
Nodes (36): a_handle_closed_by_a_failed_flush_is_reopened(), a_handle_closed_by_a_failed_freshness_read_is_reopened(), a_replayed_retry_keeps_its_original_revision_after_cleanup(), a_stale_writer_that_finds_another_writers_commits_fences_itself(), a_write_planned_from_an_old_revision_is_refused(), a_writer_that_held_a_namespace_empty_fences_itself_on_reopen(), a_writer_that_held_a_namespace_fences_itself_after_the_other_writers_commits_are_pruned(), bootstrap_settles_a_failed_flush_without_a_later_commit() (+28 more)

### Community 49 - "relay/src/membership.rs"
Cohesion: 0.07
Nodes (27): full_replica(), ranged_datasets(), Generations, MembershipSettings, relay_capabilities_keep_delivery_placement_and_fixed_namespaces_distinct(), Cell, Change, Delete (+19 more)

### Community 50 - "Stream"
Cohesion: 0.14
Nodes (23): Change, check_coverage(), check_handoff_by(), check_held(), check_routing(), end(), Gap, History (+15 more)

### Community 51 - "src/node.rs"
Cohesion: 0.05
Nodes (26): config(), hosts_no_datasets(), ApiConfig, DEFAULT_BULK_MAX_BYTES, load(), Location, as_node!, RaftConfig (+18 more)

### Community 52 - "tests/artifact_transfer.rs"
Cohesion: 0.08
Nodes (17): a_trickling_peer_is_abandoned_at_the_deadline(), artifact(), node(), Ping, ping(), router(), TIMEOUT, transfer() (+9 more)

### Community 53 - "unit/artifact_transfer.rs"
Cohesion: 0.13
Nodes (27): Chunks, a_cold_artifact_warms_its_holder_and_a_missing_one_is_not_found(), a_damaged_holder_copy_is_never_returned(), a_held_only_miss_is_not_found_and_a_failed_cache_unavailable(), a_peers_copy_is_streamed_verified_and_cached(), a_set_is_ready_only_when_both_owners_hold_every_artifact_verified(), a_truncated_transfer_is_rejected(), artifact() (+19 more)

### Community 54 - "unit/health/protection.rs"
Cohesion: 0.11
Nodes (25): a_cancelled_leader_hands_over_to_a_waiter(), a_cancelled_queued_request_gives_up_its_place(), a_cell_at_ten_times_its_miss_rate_is_throttled_and_others_keep_their_latency(), a_failed_fetch_is_shared_rather_than_repeated_by_every_waiter(), a_range_move_warming_a_new_owner_stays_bounded_and_shares_fetches_with_readers(), a_stricter_read_failing_does_not_fail_a_waiter_that_needs_less(), a_thousand_concurrent_misses_share_one_fetch_and_one_fill(), a_waiter_never_takes_an_answer_older_than_its_minimum_revision() (+17 more)

### Community 55 - "kv_actor.rs"
Cohesion: 0.07
Nodes (39): addresses(), API, CACHES, call(), CELL, client(), compute(), compute_name() (+31 more)

### Community 56 - "subscriptions.rs"
Cohesion: 0.08
Nodes (18): caught_up(), dataset(), expired_cursor_bootstraps_then_resumes_after_materialized_boundary(), materialized_recovery_scenario(), open_writer(), peers(), Recorded, Rng (+10 more)

### Community 57 - "src/relays.rs"
Cohesion: 0.07
Nodes (15): Frames, IDLE, Inner, Key, LocalControlSource, not_leader(), queued_events(), range() (+7 more)

### Community 58 - "lib/src/membership.rs"
Cohesion: 0.10
Nodes (24): Assignments, DATASET, decode(), Directories, member(), namespace(), parse(), parse_generations() (+16 more)

### Community 59 - "src/replication/quorum.rs"
Cohesion: 0.08
Nodes (22): alone(), Applied, create(), ENTRY, entry_key(), fresh(), grouped(), HARD (+14 more)

### Community 60 - "lib/src/actors.rs"
Cohesion: 0.09
Nodes (31): slot_nodes(), slot_nodes_without(), actor_ns_key(), ACTOR_NS_PREFIX, ActorId, ActorNamespace, ALPHABET, check() (+23 more)

### Community 61 - "Actor"
Cohesion: 0.12
Nodes (12): Actor, claim_key(), data_key(), gone_key(), log_bytes(), log_key(), overlay_size(), owed_key() (+4 more)

### Community 62 - "crash/src/kv.rs"
Cohesion: 0.14
Nodes (37): api(), bounce(), BOUND, broke(), exchange(), expect(), faults(), finish() (+29 more)

### Community 63 - "volume_cell.rs"
Cohesion: 0.09
Nodes (39): a_cell_hands_off_and_repairs_volume_ranges_without_losing_commits_and_replays_per_seed(), a_hot_actor_range_narrows_around_it_without_moving_it_and_replays_per_seed(), a_slot_left_behind_by_a_handoff_catches_up_after_another_is_wiped(), actor(), API, boot(), Cell, CELL (+31 more)

### Community 64 - "arc"
Cohesion: 0.05
Nodes (12): main(), a_limited_listener_refuses_over_its_limit_and_frees_idle_connections(), get(), Get, run(), S3, scenario(), SEEDS (+4 more)

### Community 65 - "raft_members.rs"
Cohesion: 0.08
Nodes (39): Ack, Durable, Quorum, call(), commit(), config(), control(), CONTROL (+31 more)

### Community 66 - "super"
Cohesion: 0.05
Nodes (13): customer_kv_writes_never_create_a_dev_api_database(), an_unreadable_keys_copy_is_replaced_and_other_join_errors_are_returned(), damaged(), event(), events_round_trip_through_protobuf_and_validate_shape(), checksum_validation_rejects_corruption_missing_metadata_and_invalid_digest(), crash_keeps_flushed_batch_and_loses_buffered_overwrite_and_delete(), crash_loses_unflushed_value_revision_and_retry_together() (+5 more)

### Community 67 - "Artifacts"
Cohesion: 0.10
Nodes (11): Artifacts, Body, CacheStorage, collect(), DATASET, failed(), Filesystem, Held (+3 more)

### Community 68 - "types.rs"
Cohesion: 0.07
Nodes (16): Retention, Writer, Writer, Invalid, encoded_change_len(), MAX_BACKOFF, Persistence, PersistenceLabel (+8 more)

### Community 69 - "disk.rs"
Cohesion: 0.10
Nodes (26): Config, apply_entry(), Checked, CLOCK_SKEW_MS, Command, ControlSaved, expiry(), KEY (+18 more)

### Community 70 - "sim/tests/gateway.rs"
Cohesion: 0.09
Nodes (39): gateways_key(), a_gateway_behind_a_relay_cut_off_from_its_parent_fails_closed_and_recovers(), a_node_reads_another_cell_through_gateways_and_its_own_cell_directly(), a_revoked_key_is_rejected_in_every_cell_within_30_seconds_or_the_check_fails_closed(), addresses(), admits(), api(), API (+31 more)

### Community 71 - "src/relays/siblings.rs"
Cohesion: 0.09
Nodes (17): empty(), Hub, Interests, lowest(), MAX_INTERESTS, Members, READINESS, Ready (+9 more)

### Community 72 - "unit/replication/writer.rs"
Cohesion: 0.10
Nodes (31): a_bulk_commits_every_key_as_one_revision_that_survives_a_restart(), a_bulk_that_never_became_durable_leaves_none_of_its_keys_after_a_crash(), a_failed_write_log_write_stops_the_writer(), a_learner_of_a_one_voter_group_starts_without_leading(), a_new_engine_handle_fences_the_old_writer_without_duplicate_acknowledgements(), a_rebuilt_leader_decides_a_retry_as_the_live_one_did(), a_write_acknowledged_before_publication_survives_a_crash(), acknowledged_writes_and_keys_survive_a_restart() (+23 more)

### Community 73 - "crash/src/lib.rs"
Cohesion: 0.06
Nodes (31): behind(), copy_dir(), covers(), cut_wal(), DELETES, DRIVERS, EVENT_RETENTION_MS, Fault (+23 more)

### Community 74 - "Instance"
Cohesion: 0.07
Nodes (18): Error, Handler, Redirect, Unsupported, Volume, ExecutionSpec, Worker, Handler (+10 more)

### Community 75 - "Consumer"
Cohesion: 0.09
Nodes (9): in_span(), valid_span(), bootstrap_digest(), BootstrapState, Consumer, stored(), covers(), Delivery (+1 more)

### Community 76 - "unit/repair.rs"
Cohesion: 0.11
Nodes (25): decide(), a_cell_s_first_owner_holds_its_range_without_a_repair(), a_copy_made_for_another_assignment_is_made_again(), a_copy_whose_range_a_pushed_set_dropped_is_not_held(), a_fresh_store_given_a_range_again_repairs_its_old_copy(), a_log_record_whose_key_names_another_entry_is_corruption(), a_log_rewritten_at_the_same_seqs_is_torn(), a_repair_from_two_unrepaired_slots_lets_unseen_actors_vote() (+17 more)

### Community 77 - "unit/artifact_storage.rs"
Cohesion: 0.11
Nodes (27): body(), a_corrupted_cached_artifact_is_evicted_reported_and_refetched(), a_damaged_filesystem_artifact_is_reported_and_rewritten(), a_filesystem_artifact_removed_outside_the_cache_is_forgotten(), a_torn_foyer_record_is_dropped(), an_artifact_larger_than_a_foyer_block_does_not_survive_a_restart(), contract(), damage_on_foyers_disk_is_refetched_from_s3() (+19 more)

### Community 78 - "actors/sockets.rs"
Cohesion: 0.10
Nodes (14): Connection, Context, Context<'a>, decode(), failure(), key(), Outcome, Owner (+6 more)

### Community 79 - "Error"
Cohesion: 0.13
Nodes (22): admit_open(), Api, body(), Create, decode(), Directory, Error, Contended (+14 more)

### Community 80 - "Peers"
Cohesion: 0.07
Nodes (18): CallLabels, Class, Bulk, Control, DRAIN, KEEPALIVE_INTERVAL, KEEPALIVE_TIMEOUT, Listener (+10 more)

### Community 81 - "lib/src/kv.rs"
Cohesion: 0.08
Nodes (33): actor(), call(), decode_record(), DIRECTORY_REVISION, directory_revision(), DirectoryView, EVENT_MS, Get (+25 more)

### Community 82 - "src/relays/client.rs"
Cohesion: 0.09
Nodes (13): changed(), Groups, Holdings, local(), Membership, Progress, range(), Rebuilder (+5 more)

### Community 83 - "unit/relays/siblings.rs"
Cohesion: 0.11
Nodes (36): span(), a_drop_is_confirmed_only_when_the_view_dropped_the_node_and_another_owner_is_ready(), a_partly_quarantined_owner_confirms_only_outside_its_quarantine(), a_pushed_range_made_of_whole_held_ranges_merges_them(), a_pushed_set_keeps_splits_drops_and_adds(), a_revoke_checks_every_overlapping_directory_range_but_not_adjacent_ranges(), a_stored_part_of_a_held_range_changes_nothing(), a_stored_range_around_a_held_part_still_drops_the_rest() (+28 more)

### Community 84 - "unit/health/storage.rs"
Cohesion: 0.09
Nodes (17): a_damaged_quarantine_listing_does_not_stop_its_rebuild(), a_failure_while_narrowed_quarantines_the_whole_source(), a_narrowed_quarantine_refuses_only_its_ranges(), a_restart_refuses_the_ranges_its_record_lists(), a_restart_remembers_quarantine_until_a_rebuild_clears_it(), compaction_reaches_the_wrapped_engine(), contained_corruption_quarantines_only_when_repeated(), corruption_found_while_scanning_quarantines() (+9 more)

### Community 85 - "unit/storage/slate.rs"
Cohesion: 0.08
Nodes (13): durable_batch_values_metadata_and_deletes_recover_together(), factory(), invalid_batch_returns_error_without_applying_valid_rows(), namespace_and_dataset_identity_isolate_state(), namespace_discovery_finds_real_database(), namespace_discovery_lists_prefixes_and_ignores_unrelated_objects(), namespace_discovery_preserves_listing_failures_at_every_stage(), namespace_discovery_rejects_invalid_confirmed_namespace_identities() (+5 more)

### Community 86 - "control/server.rs"
Cohesion: 0.10
Nodes (7): Control, Leadership, RPC_TIMEOUT, Server, validate_step(), WRITE_TIMEOUT, TOKEN

### Community 87 - "std/net/rpc.rs"
Cohesion: 0.07
Nodes (10): Echo, main(), Opt, Server, Request, .ID, random(), Endpoint (+2 more)

### Community 88 - "Client"
Cohesion: 0.13
Nodes (14): retrieve(), CELL_HEADER, Client, Found, IDLE_TTL, INFRASTRUCTURE, Location, Page (+6 more)

### Community 89 - "src/health/fallback.rs"
Cohesion: 0.09
Nodes (17): CacheTier, CacheTier<K>, checksum(), Found, HEADER, Labels, Landed, Limited (+9 more)

### Community 90 - "Drain"
Cohesion: 0.10
Nodes (24): apply(), Drain, Error, Corrupt, Unavailable, Unsupported, Hook, left() (+16 more)

### Community 91 - "src/relays/replay.rs"
Cohesion: 0.15
Nodes (17): Candidates, context(), corruption(), decode(), DISK_HEADROOM, encode(), evicted_entries_are_pruned_once_outside_window_while_preserving_covers_window(), Identity (+9 more)

### Community 92 - "raft.rs"
Cohesion: 0.11
Nodes (6): advance(), Machine, Policy, Saved<M>, Store, Store<M>

### Community 93 - "StorageResult"
Cohesion: 0.13
Nodes (12): context(), fenced(), finish(), inject(), MemoryFactory, SimDatabase, SimFactory, SimReader (+4 more)

### Community 94 - "actor_routing.rs"
Cohesion: 0.09
Nodes (29): actors_wake_on_the_wake_host_and_moves_cost_one_redirect_and_seeds_replay(), addresses(), AlarmPrimary, api(), API, CellPlan, CELLS, compute_name() (+21 more)

### Community 95 - "compute_binary.rs"
Cohesion: 0.09
Nodes (33): addresses(), API, AVAILABLE, CELL, CELL_RELAYS, CELLS, client(), client_at() (+25 more)

### Community 96 - "unit/datasets.rs"
Cohesion: 0.10
Nodes (31): CachePolicy, cap(), Dataset, Instance, open_engine(), Policy, PolicyOverrides, Registry (+23 more)

### Community 97 - "Writer"
Cohesion: 0.08
Nodes (7): RaftService, Group, MAX_BULK_BYTES, NamespacePosition, Positions, Settings, Writer

### Community 98 - "BEDROCK_ADMIN_LISTEN"
Cohesion: 0.30
Nodes (40): environment, environment, environment, environment, environment, environment, environment, BEDROCK_ADMIN_LISTEN (+32 more)

### Community 99 - "Admin"
Cohesion: 0.08
Nodes (5): Admin, Introspect, MAX_ADMIN_CONNECTIONS, RuntimeSleep, RuntimeTimer

### Community 100 - "relay/tests/unit/membership.rs"
Cohesion: 0.12
Nodes (30): completeness(), place(), retain_readable(), a_cells_first_volume_owners_start_ready_and_later_ones_populate(), a_growing_cell_writes_each_plan_from_its_last_start(), a_leaving_owner_stays_while_the_only_ready_owner_is_unhealthy(), a_volume_owner_is_ready_only_for_its_current_assignment(), all_ready() (+22 more)

### Community 101 - "Actor"
Cohesion: 0.09
Nodes (21): Actor, Command, Member, Truncate, Write, Event, Entry, Role (+13 more)

### Community 102 - "Health"
Cohesion: 0.08
Nodes (17): BASE_BACKOFF, Breaker, Closed, HalfOpen, Open, CONSECUTIVE_FAILURES, Health, MAX_BACKOFF (+9 more)

### Community 103 - "MemoryEngine"
Cohesion: 0.10
Nodes (6): ENGINE, MemoryEngine, View, Scan, storage_contract!, Memory

### Community 104 - "Spans"
Cohesion: 0.13
Nodes (5): end_of(), kept_of(), Spans, spans_of(), Store

### Community 105 - "api/src/lib.rs"
Cohesion: 0.12
Nodes (18): add(), Answer, answer(), app(), bulk(), change(), commit(), control() (+10 more)

### Community 106 - "thread_rng"
Cohesion: 0.08
Nodes (27): Cell, Chaos, Class, Corruption, Crash, Fencing, LostTail, Namespace (+19 more)

### Community 107 - "tests/operations.rs"
Cohesion: 0.11
Nodes (28): Answer, API, CELL, client(), directory(), drain_state(), draining(), GRACE (+20 more)

### Community 108 - "unit/storage/rocksdb.rs"
Cohesion: 0.09
Nodes (24): a_discarded_damaged_file_leaves_compaction_and_writes_working(), a_rebuild_after_a_failed_compaction_needs_no_reopen(), a_restore_lasts_through_a_reopen(), a_restore_removes_a_damaged_file(), a_restore_retries_with_leftover_column_families(), a_restore_stopped_after_its_commit_finishes_on_open(), a_restore_stopped_before_its_commit_changes_nothing(), a_snapshot_keeps_reading_through_a_restore() (+16 more)

### Community 109 - "kv/src/namespaces.rs"
Cohesion: 0.10
Nodes (26): API_TIMEOUT, ATTEMPTS, create(), CreateBody, DATASET, delete(), FORMAT_VERSION, GetQuery (+18 more)

### Community 110 - "Directory"
Cohesion: 0.10
Nodes (25): encode(), encode_generations(), Coverage, coverage(), Labels, Report, SPACE, Directory (+17 more)

### Community 111 - "unit/relays/server.rs"
Cohesion: 0.14
Nodes (32): a_cell_bootstrap_ack_renews_recovery_while_the_tail_is_pending(), a_cell_recovery_never_acknowledged_gives_up_its_slot(), a_closed_recovery_does_not_trip_its_sources(), a_member_is_ready_for_a_range_only_after_acknowledging_its_push_and_catching_up_every_namespace(), a_recovery_under_steady_writes_is_confirmed_at_its_target(), a_refused_push_is_pushed_again_on_the_next_pass(), a_stream_started_past_this_relays_history_moves_its_head_to_the_cursor(), a_volume_member_is_ready_for_a_range_only_from_its_report_with_the_latest_set() (+24 more)

### Community 112 - "unit/membership/control.rs"
Cohesion: 0.18
Nodes (24): actor(), Cluster, committed_state_cas_dedup_and_vote_log_survive_reopen(), config(), corrupted_voters_fail_closed_and_a_surviving_majority_can_commit(), empty_corrupt_and_mismatched_control_disks_fail_closed(), expired_retry_cannot_become_a_fresh_mutation(), heartbeat_and_rejected_proposal_allocations_do_not_copy_the_live_state() (+16 more)

### Community 113 - "network.rs"
Cohesion: 0.08
Nodes (10): empty_rpc(), Req, rpc_data(), Echo, main(), Server, Config, DnsServer (+2 more)

### Community 114 - "sim/fs.rs"
Cohesion: 0.10
Nodes (8): create_open_read_write(), File, FsNodeHandle, FsSim, INode, Metadata, metadata(), read()

### Community 115 - "src/volume.rs"
Cohesion: 0.10
Nodes (17): CELL, BETWEEN, BOUNDARIES, Boundary, AfterWrite, BeforeDelivery, Between, DuringWrite (+9 more)

### Community 116 - "tests/volume.rs"
Cohesion: 0.10
Nodes (12): actor(), CALL, COMMITS, Holder, open(), refused(), client(), run() (+4 more)

### Community 117 - "gateway/src/actors.rs"
Cohesion: 0.14
Nodes (9): CACHE, Dispatch, KindLabel, Lru, Place, placement(), REDIRECTS, region() (+1 more)

### Community 118 - "cache.rs"
Cohesion: 0.12
Nodes (10): EncodedEvent, Hub, Placement, Bulk, Key, Encoded, MAX_BYTES, ReplayItem (+2 more)

### Community 119 - "actor_cells.rs"
Cohesion: 0.11
Nodes (13): a_claim_failure_during_an_unchanged_refresh_requires_another_fetch(), a_malformed_actor_id_is_refused_while_the_topology_is_unavailable(), cells(), Frames, location(), Relay, route_refresh_consumes_successful_markers_but_preserves_failed_fetches(), RouteGate (+5 more)

### Community 120 - "actor_host.rs"
Cohesion: 0.16
Nodes (24): actor(), call(), cancelled(), cancelled_delete(), CELLS, compute(), Counter, cut_off() (+16 more)

### Community 121 - "src/repair.rs"
Cohesion: 0.16
Nodes (10): consistent(), coverage(), Held, HOLD, kept(), overlaps(), Peers, Repair (+2 more)

### Community 122 - "x-cdn"
Cohesion: 0.06
Nodes (33): x-cdn, cpus, image, mem_limit, pull_policy, restart, stop_grace_period, x-kv (+25 more)

### Community 123 - "Unified Distributed Metadata & KV Architecture"
Cohesion: 0.06
Nodes (34): 11. Quicksilver Global Update Sequence, 12. Customer KV Write Sequence, 13. Customer KV Read Sequence, 14. L3 — Atomic Materialized State and Retained Events, 16. Cache Lifecycle and Eviction, 17. Consistency and Failure Handling, 18. Observability, 1. Overview (+26 more)

### Community 124 - "actor_alarms.rs"
Cohesion: 0.12
Nodes (15): actor(), Alarm, alarms_sleep_wake_clear_and_retry_after_handler_failure(), alarms_sleep_wake_clear_and_retry_after_handler_failure_and_replay(), Delayed, expired_acquire_cancels_a_hung_holder_alarm(), expired_acquire_cancels_a_hung_wake_alarm(), expired_acquire_scenario() (+7 more)

### Community 125 - "btreemap"
Cohesion: 0.11
Nodes (22): ErrorContext, named(), StorageError, Corruption, Fenced, IoError, Overloaded, Unavailable (+14 more)

### Community 126 - "tests/actors.rs"
Cohesion: 0.10
Nodes (17): call(), gateway(), invoke(), the_actors_listener_refuses_requests_it_cannot_route(), a_cell_gateway_refuses_other_cells_unknown_services_and_untargeted_reads(), gateway(), get(), key_checks_refuse_malformed_keys_and_fail_closed_without_a_proven_copy() (+9 more)

### Community 127 - "Status"
Cohesion: 0.10
Nodes (9): Status, Active, Revoked, a_range_stream_carries_exactly_its_own_changes_of_a_bulk(), EmptyCell, PublishedCell, reconnect_resumes_after_only_the_contiguous_cached_prefix(), RecoveryCell (+1 more)

### Community 128 - "reviews"
Cohesion: 0.06
Nodes (31): drafts, ignore_title_keywords, enabled, instructions, mode, name, mode, enabled (+23 more)

### Community 130 - "unit/actors.rs"
Cohesion: 0.17
Nodes (27): cells_of(), dc_of(), host_in(), rank(), wake_host(), score(), a_dc_change_moves_only_the_actors_the_new_dc_ranks_first(), a_topology_without_dcs_or_cells_is_rejected_not_a_panic() (+19 more)

### Community 131 - "leader.rs"
Cohesion: 0.13
Nodes (3): stream(), Leader, Leader

### Community 132 - "failover.rs"
Cohesion: 0.10
Nodes (22): caught_up(), CELL, commit(), DEADLINE, GRACE, HALF, inside(), node() (+14 more)

### Community 133 - "3. Drafts"
Cohesion: 0.06
Nodes (32): 3. Drafts, A — Foundation, B-01 — Workspace restructure into `lib` plus `bedrock-kv` and `bedrock-cdn` binaries, B-02 — Node configuration, roles and Docker deployment, B-03 — Node transport and observability baseline, B-04 — `StorageEngine` contract and error model, B-05 — RocksDB storage adapter, B-06 — Datasets, namespaces and policy resolution (+24 more)

### Community 134 - "addr.rs"
Cohesion: 0.09
Nodes (14): dns(), dns_failed_to_resolve(), localhost(), lookup_host(), try_opt!, MaybeReady, OneOrMore, More (+6 more)

### Community 135 - "src/reconciliation.rs"
Cohesion: 0.12
Nodes (10): monotonic_now(), Config, Labels, Metrics, Pass, Reconcile, Reconciler, Reconciler<R> (+2 more)

### Community 136 - "l2_span"
Cohesion: 0.11
Nodes (12): release(), hashes(), INTERVAL, MAX_SPANS, MAX_WIDTH, Rebuild, Reinitialise, Restore (+4 more)

### Community 137 - "KeyRange"
Cohesion: 0.11
Nodes (11): Bounds, KeyRange, WriteOp, Delete, DeleteRange, Put, Store, end() (+3 more)

### Community 138 - "unit/cdn.rs"
Cohesion: 0.14
Nodes (17): a_path_row_round_trips_and_every_malformed_value_is_an_error(), a_publish_killed_after_any_step_returns_no_revision_and_a_rerun_reaches_the_same_state(), a_publish_that_can_never_succeed_uploads_and_writes_nothing(), CAP, Checked, down(), Faults, file() (+9 more)

### Community 139 - "Database"
Cohesion: 0.11
Nodes (8): Database, Databases, Writer, IDLE, Open, Opened, Readers, Broken

### Community 140 - "l2_key"
Cohesion: 0.14
Nodes (21): retained(), a_pressure_eviction_holds_until_the_next_use(), a_range_is_held_once_its_retained_artifacts_are_cached_or_absent(), a_shared_artifact_stays_retained_until_its_last_ref_key_is_deleted(), any_namespace_retains_and_neighbours_at_the_same_position_do_not(), apply(), holders_name_only_the_owners_ahead_of_them_so_no_two_name_each_other(), ref_keys_parse_back_to_their_artifact() (+13 more)

### Community 141 - "actor_history.rs"
Cohesion: 0.11
Nodes (23): CALL, Answer, Call, History, Op, Get, Incr, Peek (+15 more)

### Community 142 - "tcp.rs"
Cohesion: 0.16
Nodes (7): advance_slices(), Endpoint, Inner, Mailbox, RecvMsg, Sender, SendMsg

### Community 143 - "harness.rs"
Cohesion: 0.11
Nodes (15): addresses(), api(), cell_relay(), http_json(), http_send(), node(), run(), run_with() (+7 more)

### Community 144 - "src/health/protection.rs"
Cohesion: 0.13
Nodes (14): CellLabels, Coalescer, Coalescer<Key, Value>, Counted, Lane, Leading, Limiter, Limits (+6 more)

### Community 145 - "Hub"
Cohesion: 0.11
Nodes (14): Hub, WRITER, COMMITTED, event(), namespaces_page_by_cursor(), relay(), seek_matches_a_filtered_scan_across_datasets(), series() (+6 more)

### Community 146 - "sim/tests/relays.rs"
Cohesion: 0.10
Nodes (15): caught_up(), CELL, DEADLINE, OTHER_CELL, OTHER_TOP, peers(), phase(), Recorded (+7 more)

### Community 147 - "NodeHandle"
Cohesion: 0.24
Nodes (25): actor(), CELLS, change(), COMMITS, compute(), cut_off(), delete(), deleted() (+17 more)

### Community 148 - "Garble"
Cohesion: 0.08
Nodes (27): Deliberate, deliberate_bugs_break_their_invariants(), Engine, Garble, LostFlush, LostRetries, Rogue, Wedged (+19 more)

### Community 149 - "cdn_gc.rs"
Cohesion: 0.11
Nodes (19): API, artifact(), CELL, Check, check(), GRACE, HOLDERS, IDLE (+11 more)

### Community 150 - "unit/transport/tls.rs"
Cohesion: 0.27
Nodes (22): a_leaf_may_announce_only_itself(), an_upper_tier_gateway_reaches_relays_and_is_reached_as_its_record_names(), Ca, clients_reach_a_holder_only_as_the_member_its_table_names(), clients_reject_servers_that_are_not_relays(), files(), hub(), identity() (+14 more)

### Community 151 - "cdn_holders.rs"
Cohesion: 0.12
Nodes (22): API, artifact(), ARTIFACTS, CELL, check(), every_retained_artifact_has_two_verified_holders_and_replays_per_seed(), GRACE, HOLDERS (+14 more)

### Community 152 - "socket_callbacks.rs"
Cohesion: 0.20
Nodes (20): Adapter, Backend, capacity_reconciliation_reclaims_only_confirmed_missing_connections(), connect(), in_node(), later_lookup_pages_failing_preserves_successful_pages_and_unknown_references(), lowering_the_registration_cap_preserves_lookup_and_terminal_cleanup(), Object (+12 more)

### Community 153 - "AbortHandle"
Cohesion: 0.10
Nodes (5): AbortHandle, io::Error, JoinError, JoinHandle<T>, Id

### Community 154 - "unix/stream.rs"
Cohesion: 0.12
Nodes (3): UnixDatagram, UnixListener, UnixStream

### Community 155 - "unit/health/fallback.rs"
Cohesion: 0.23
Nodes (19): Read, Miss, an_overloaded_source_stays_retryable_when_no_tier_answers(), at(), broken_tiers_are_bypassed_and_only_tiers_that_missed_are_filled(), cache(), cache_fills_never_go_backwards_or_resurrect_deletes(), cached() (+11 more)

### Community 156 - "pb"
Cohesion: 0.11
Nodes (8): PROGRESS, RECOVERY_WAIT, channel(), Inner, Receiver, Sender, Sender<T>, SendError

### Community 157 - "src/alarms.rs"
Cohesion: 0.11
Nodes (15): Attempt, Completion, Delivered, Failed, Skipped, CONCURRENCY, Gateway, Key (+7 more)

### Community 158 - "sim/src/storage.rs"
Cohesion: 0.09
Nodes (14): Access, Read, Write, CheckpointReader, l2_op(), LOSABLE_BATCHES, MemoryScan, SimScan (+6 more)

### Community 159 - "src/gc.rs"
Cohesion: 0.12
Nodes (11): Collector, GcConfig, NAMESPACE, PASS, Release, RELEASE, RETAINED, Seen (+3 more)

### Community 160 - "Writer"
Cohesion: 0.13
Nodes (3): too_large(), Writer, Alarm

### Community 161 - "src/auth.rs"
Cohesion: 0.12
Nodes (22): ALPHABET, ApiKey, CHECK, check(), checksum(), contains(), generate(), PREFIX (+14 more)

### Community 162 - "cdn_l2.rs"
Cohesion: 0.18
Nodes (15): an_owner_repairs_from_the_other_holder_before_s3(), artifact(), cold_holders_read_s3_once_whoever_starts(), Counted, holder(), holds(), local(), pair() (+7 more)

### Community 163 - "tests/websockets.rs"
Cohesion: 0.17
Nodes (18): a_stalled_callback_owner_does_not_block_other_gateways(), accepted(), Backend, connect(), ExecutorAdapter, in_flight_input_budget(), in_flight_input_remains_charged_to_the_gateway_budget(), invoke() (+10 more)

### Community 165 - "Kind"
Cohesion: 0.10
Nodes (16): EU_LAYOUT, US_LAYOUT, callers(), certificate_paths(), certificates(), Kind, Api, Cdn (+8 more)

### Community 166 - "unit/sockets.rs"
Cohesion: 0.21
Nodes (14): actor(), apply(), authenticated_callbacks_reject_other_services_and_requests_are_bounded(), automatic_pong_accepts_full_control_payload_with_a_tiny_application_limit(), automatic_pong_is_sent_once_without_using_a_full_application_budget(), callbacks_are_actor_bound_ordered_and_attachments_end_with_the_connection(), effect(), effects_validate_before_mutation_and_overflow_only_closes_the_full_connection() (+6 more)

### Community 168 - "src/http.rs"
Cohesion: 0.13
Nodes (6): authorize(), bearer(), Limit, send(), send_first(), serve()

### Community 169 - "kv/src/storage.rs"
Cohesion: 0.17
Nodes (10): Cached, CacheState, DECAY, Id, Lookup, Reason, ROW, SHARE (+2 more)

### Community 170 - "unit/transport.rs"
Cohesion: 0.10
Nodes (6): Request, close_cuts_off_rpcs_still_running_after_the_drain(), close_lets_accepted_rpcs_finish_and_refuses_new_connections(), hosts_match_by_address_or_name(), Slow, slow_call()

### Community 171 - "src/relays/fresh.rs"
Cohesion: 0.16
Nodes (9): ask(), Asks, BOUND, Key, millis(), POLL, Proofs, REUSE (+1 more)

### Community 172 - "relay_load.rs"
Cohesion: 0.13
Nodes (18): DATASET, IN_FLIGHT, NAMESPACE, now_ms(), owner(), PAYLOAD, peers(), percentile() (+10 more)

### Community 173 - "Assumptions"
Cohesion: 0.08
Nodes (24): Assumptions, Behaviour changes, C1 — One database per hash range instead of one per actor, C2 — Flush rebuilt from the log as absolute values, WAL off, C3 — Bound the log by refusing appends; a refusal teaches the commit point, C4 — Cold reads merged in the RPC handler behind a 2 s freshness wait, C5 — Cross-cell placement through sibling relays, Challenges (+16 more)

### Community 174 - "src/relays/server.rs"
Cohesion: 0.14
Nodes (5): MAX_EVENTS, authorize(), child(), Hub, host_of()

### Community 175 - "unit/relays/sources.rs"
Cohesion: 0.26
Nodes (19): rank(), healthy(), readers(), a_holder_behind_in_one_range_still_serves_its_others(), a_holder_missing_an_artifact_is_skipped_for_that_artifact_until_rechecked(), cdn_artifacts_resolve_by_content_hash(), directory(), failed_holder_disappears() (+11 more)

### Community 176 - "Watched"
Cohesion: 0.18
Nodes (4): MemoryLog, NamespaceLog, Watched, Watched<T>

### Community 177 - "kv-eu-1"
Cohesion: 0.11
Nodes (24): build, cpus, image, mem_limit, restart, stop_grace_period, volumes, BIN (+16 more)

### Community 178 - "Stateful compute on Bedrock — plan v2"
Cohesion: 0.08
Nodes (24): 10. Changes to recorded decisions (accepted by the user 2026-11-13; item 8 on 2026-11-15), 11. Implementation order, 12. Open questions, 1. Goal, 2. What differs from the core Bedrock rules, 3. Binaries, 4. Actor identity and placement, 5. Storage: `bedrock-volume` (+16 more)

### Community 179 - "actor_dc_change.rs"
Cohesion: 0.16
Nodes (14): actor(), Answer, change(), compute(), host(), maintain(), MovingIn, NEW (+6 more)

### Community 180 - "unit/alarms.rs"
Cohesion: 0.18
Nodes (11): a_timed_out_wake_retries_after_claiming_on_a_live_host(), actor(), claiming_does_not_cancel_wake_and_failure_retries_despite_the_live_host_lease(), ClaimingWake, expired_held_alarm_is_delivered_but_live_host_and_incomplete_ranges_are_not(), hanging_earlier_alarms_do_not_starve_later_candidates(), Here, primary_retries_success_while_pending_and_fallback_waits_five_seconds() (+3 more)

### Community 181 - "ucx.rs"
Cohesion: 0.21
Nodes (6): Endpoint, RecvMsg, SendMsg, socket_addr_from_bytes(), socket_addr_to_bytes(), worker_thread()

### Community 182 - "ToSocketAddrs"
Cohesion: 0.19
Nodes (13): Internal, (IpAddr, u16), (Ipv4Addr, u16), (Ipv6Addr, u16), SocketAddrV4, SocketAddrV6, str, (&str, u16) (+5 more)

### Community 183 - "tests/namespaces.rs"
Cohesion: 0.13
Nodes (14): CACHE_TTL_SECONDS, API, call(), CELLS, create(), GRACE, namespaces(), namespaces_resolve_alike_in_every_cell_and_replay_per_seed() (+6 more)

### Community 184 - "handoff.rs"
Cohesion: 0.22
Nodes (10): namespaces(), namespaces(), absorb(), holdings(), join(), narrow(), settle(), unhealthy() (+2 more)

### Community 185 - "storage_contract.rs"
Cohesion: 0.20
Nodes (17): a_deleted_revision_reads_as_never_set(), approximate_size_of_an_empty_or_reversed_range_is_zero(), batch_applies_in_order(), compact_keeps_data_outside_range(), corruption_is_an_error_not_a_miss(), entries(), failed_restore_leaves_engine_unchanged(), Harness (+9 more)

### Community 186 - "actor_dc_restore.rs"
Cohesion: 0.16
Nodes (12): actor(), ACTORS, Answer, Holder, KEYS, maintainer(), ROUNDS, run() (+4 more)

### Community 187 - "volume_cold.rs"
Cohesion: 0.18
Nodes (13): actor(), Answer, COMMITS, committed_only(), Holder, KEYS, maintainer(), record() (+5 more)

### Community 188 - "btreeset"
Cohesion: 0.15
Nodes (4): Cells, clip(), hash(), TIMEOUT

### Community 190 - "src/reads.rs"
Cohesion: 0.23
Nodes (8): LIST_BYTES, LIST_LIMIT, Applied, get(), list(), Reads, unavailable(), View

### Community 191 - "Range"
Cohesion: 0.27
Nodes (17): Change, confirm(), Confirmed, Confirmed<'a>, confirms(), end(), hits(), intersection() (+9 more)

### Community 192 - "unit/health/scrub.rs"
Cohesion: 0.14
Nodes (7): a_failed_read_of_a_cold_record_quarantines_through_the_handle(), Damaged, damaged(), ENGINE, one_task_walks_the_engines_in_turn(), ranges_hold_every_key_exactly_once(), the_walk_reads_revisions_so_hidden_damage_there_quarantines()

### Community 193 - "unit/reconciliation.rs"
Cohesion: 0.18
Nodes (11): backoff_is_seeded_exponential_and_capped(), backpressure_ends_the_pass_and_the_repair_backs_off(), config(), converges_by_priority_then_does_nothing(), failed_repairs_back_off_and_retry(), Fake, PARTIAL, reconciler() (+3 more)

### Community 194 - "unit/replication/quorum.rs"
Cohesion: 0.17
Nodes (16): a_blank_node_joins_only_by_invitation(), a_forced_removal_is_logged(), a_founder_with_later_changes_in_its_log_is_not_alone(), a_sender_matches_its_voter_by_equivalent_host_only(), caller(), change(), founding(), founding_voters() (+8 more)

### Community 195 - "Fingerprint"
Cohesion: 0.13
Nodes (8): Bug, DropData, KeepRange, StaleValue, SwallowDelete, Disks, Faults, Fingerprint

### Community 196 - "services"
Cohesion: 0.10
Nodes (21): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, cpus (+13 more)

### Community 197 - "steps"
Cohesion: 0.10
Nodes (20): runs-on, steps, env, BEDROCK_TEST_S3_BUCKET, BEDROCK_TEST_S3_ENDPOINT, CARGO_TERM_COLOR, RUSTFLAGS, jobs (+12 more)

### Community 198 - ".check"
Cohesion: 0.16
Nodes (5): CustomerS3Fault, FaultedDatabase, FaultedReader, FaultedScan, NoCustomerS3

### Community 199 - "writes.rs"
Cohesion: 0.18
Nodes (12): Selection, AUTHORIZATION, dataset(), http_writes_commit_once_and_reach_subscribers_in_order(), open_writer(), scenario(), send(), send_bytes() (+4 more)

### Community 200 - "actors/serve.rs"
Cohesion: 0.16
Nodes (4): Actors, failed(), Elapsed, std::io::Error

### Community 201 - "unit/reconciliation/drain.rs"
Cohesion: 0.17
Nodes (16): complete(), completed(), ranged_with(), validate_ranged_selection(), obsolete_auth_drain_only_invalidates_its_service_view(), a_record_round_trips_and_corruption_is_an_error(), a_volume_cell_drain_is_refused_while_its_nodes_hold_slots(), admission_matches_the_runtime_ranged_hooks() (+8 more)

### Community 202 - "driver.rs"
Cohesion: 0.19
Nodes (7): announce(), draining(), Driver, IDLE, send(), TIMEOUT, Rebuilds

### Community 203 - "unit/relays/replay.rs"
Cohesion: 0.21
Nodes (18): adapter_corruption_disables_only_this_cache(), batch_commits_once_deduplicates_and_recovers_all_ranges(), batch_conflicts_with_itself_or_committed_data_publish_no_partial_candidates(), batch_engine(), batch_eviction_merges_candidate_and_existing_priority_and_age_indexes(), capacity_evicts_low_priority_then_oldest_and_persists_eviction(), checksum_and_identity_are_verified_before_recovery_or_delivery(), duplicate_does_not_extend_window_and_conflict_disables_coverage() (+10 more)

### Community 204 - "Placement"
Cohesion: 0.16
Nodes (4): Placement, Hanging, Here, Moving

### Community 205 - "Memory"
Cohesion: 0.18
Nodes (3): Memory, Versions, Version

### Community 206 - "writer/namespace.rs"
Cohesion: 0.15
Nodes (11): CleanupFlow, Namespace, State, Tailed, CommitError, Busy, Conflict, Fenced (+3 more)

### Community 207 - "s3_contract.rs"
Cohesion: 0.29
Nodes (13): get_checked(), put_checked(), corruption_is_an_error_not_a_miss(), create_only_if_absent(), Harness, keys(), list_by_prefix_in_byte_order(), missing_key_is_none_not_error() (+5 more)

### Community 208 - "src/websockets.rs"
Cohesion: 0.18
Nodes (8): close(), connection(), event(), id(), Limits, MAX_ROSTER, SNAPSHOT_BYTES, SNAPSHOT_OVERHEAD

### Community 209 - "tests/tls.rs"
Cohesion: 0.18
Nodes (5): Ca, distinct_voters_on_one_host_elect_and_forward_operator_writes_over_tls(), identity(), peers(), tls()

### Community 210 - "full_replica.rs"
Cohesion: 0.16
Nodes (14): a_killed_owner_is_degraded_until_rebuilt_and_replays_per_seed(), API, CELL, check(), GRACE, OWNERS, RELAYS, report() (+6 more)

### Community 211 - "net/erpc.rs"
Cohesion: 0.16
Nodes (3): advance_slices(), SendMsg, SendMsg<'a>

### Community 212 - "IpVirtualServer"
Cohesion: 0.22
Nodes (8): IpVirtualServer, round_robin(), Scheduler, RoundRobin, Service, ServiceAddr, Tcp, Udp

### Community 213 - "src/cells.rs"
Cohesion: 0.24
Nodes (5): Cells, Known, Listing, MIN_REFRESH, REFRESHES

### Community 214 - "actor.rs"
Cohesion: 0.16
Nodes (5): Actor, Input, MAX_PENDING, Waiter, MAX_RETRIES

### Community 215 - "5. GitHub issue compatibility audit — 2026-10-29"
Cohesion: 0.12
Nodes (16): 1. Strategy, 2. Implementation order, 4. Open decisions, 5. GitHub issue compatibility audit — 2026-10-29, Amendments recorded in comments — 2026-10-29, Bedrock — Feature Implementation Drafts, Binary-split amendments recorded in comments — 2026-10-31, CDN placement amendment recorded in comments — 2026-11-02 (+8 more)

### Community 216 - "vopr.sh"
Cohesion: 0.26
Nodes (16): binary(), CARGO_TARGET_DIR, cleanup(), commit(), default_jobs(), prune_reports(), replay(), report() (+8 more)

### Community 217 - "kv/tests/unit/storage.rs"
Cohesion: 0.18
Nodes (11): a_namespace_at_its_share_replaces_its_own_colder_values(), a_newer_revision_replaces_a_cached_key_only_when_it_fits_its_namespace_share(), a_rejected_fill_evicts_nothing(), cached_values_expire_and_never_answer_a_newer_minimum_revision(), delayed_fills_keep_the_source_fetch_deadline_and_value_expiration(), expired_values_free_their_namespace_share(), hit_rate_beats_the_b39_cache_on_a_skewed_workload_with_scans(), Lru (+3 more)

### Community 218 - "actors/cells.rs"
Cohesion: 0.23
Nodes (4): Cells, sibling_mismatch(), TOPOLOGY_TTL, sibling_relays_must_match_the_dc()

### Community 219 - "hash_of"
Cohesion: 0.29
Nodes (13): hash_of(), a_get_answers_with_the_value_or_absence_at_its_ranges_revision(), a_get_is_turned_away_by_a_non_owner_and_by_a_behind_owner(), a_list_page_is_bounded_by_its_encoded_size(), a_list_page_is_capped_however_large_the_limit(), a_list_returns_one_namespaces_prefix_in_key_order_and_pages(), directory(), DS (+5 more)

### Community 220 - "intake.rs"
Cohesion: 0.23
Nodes (6): Action, Bootstrap, Error, Range, Effect, Intake

### Community 221 - "markers.rs"
Cohesion: 0.22
Nodes (10): applied_at(), applied_ranges(), held(), marker_prefix(), marker_range(), Names, prefixed(), a_damaged_engine_does_not_stop_the_session_starting() (+2 more)

### Community 222 - "unit/s3/object.rs"
Cohesion: 0.25
Nodes (10): object_store(), s3_contract!, builder_rejects_unbounded_request_settings_without_leaking_configuration(), config(), incomplete_response_bodies_are_bounded_unavailable_errors(), live_s3(), LiveS3, Memory (+2 more)

### Community 224 - "Disk"
Cohesion: 0.17
Nodes (3): checked(), conf(), Disk

### Community 225 - "Audit — #138 Implement compute actor host with SQLite storage and execution seam"
Cohesion: 0.12
Nodes (13): Assumptions — what breaks if wrong, Audit — #138 Implement compute actor host with SQLite storage and execution seam, Behavioural changes (for future archaeology), Challenges — decisions worth a conversation, Ledger — decisions made, Update convention, What the PR does, Byte bounds and measurement (+5 more)

### Community 226 - "MemoryDatabase"
Cohesion: 0.26
Nodes (7): apply(), DurableNamespace, Entries, Identity, MemoryDatabase, View, Changes

### Community 227 - "src/sockets.rs"
Cohesion: 0.17
Nodes (3): ActorKey, Connection, State

### Community 228 - "src/datasets/capabilities.rs"
Cohesion: 0.14
Nodes (13): AUTH, CAPABILITIES, Capability, CDN, COMPUTE, KV, MEMBERSHIP, pushed() (+5 more)

### Community 229 - "Caller"
Cohesion: 0.26
Nodes (5): admit(), send(), sent_by(), unpack(), Caller

### Community 231 - "Error"
Cohesion: 0.15
Nodes (11): Error, Deleted, Fenced, Held, Moved, Placement, Rpc, StaleVersion (+3 more)

### Community 232 - "Audit — #139 Repair volume slots and enhance node reporting for readiness"
Cohesion: 0.14
Nodes (13): Assumptions — what breaks if wrong, Audit — #139 Repair volume slots and enhance node reporting for readiness, Behavioural changes (for future archaeology), Challenges — decisions worth a conversation, F1 — Repair destroys the range before it can prove a copy, keyed on a missing mark rather than a lost disk, F2 — The generation's lifecycle and an undocumented upgrade order, F3 — A seal that is never lifted, expressed as a transport error, F4 — Skip-to-S3 arrived inside this PR, in the append hot path (+5 more)

### Community 233 - "spec/README.md"
Cohesion: 0.20
Nodes (3): Actor alarm delivery (#117 / S-09), S-18 KV actor safety model, S-18 namespace admission model

### Community 234 - "Bedrock agent instructions"
Cohesion: 0.15
Nodes (12): Architecture boundaries, Bedrock agent instructions, Builds and disk hygiene, Coordinate issue sessions, Correctness and validation, Delegate independent work, Find the relevant context, graphify (+4 more)

### Community 236 - "kv/tests/unit/namespaces.rs"
Cohesion: 0.23
Nodes (10): storage(), valid_id(), a_namespaces_key_and_storage_never_cover_a_siblings(), a_tenant_cannot_reuse_an_active_title(), deletion_closes_namespace_admission(), every_region_decodes_the_same_identity_from_the_same_bytes(), generated_ids_are_valid_identities(), record() (+2 more)

### Community 237 - "Audit — #134 volume client in Compute (S-04)"
Cohesion: 0.15
Nodes (13): Assumptions — what breaks if wrong, Audit — #134 volume client in Compute (S-04), Behavioural changes (for future archaeology), Challenges — decisions worth a conversation, F1 — Reads may return data that later never commits, and the fix belongs to an unbuilt component, F2 — Oversized replies are managed in the client, not the server, F3 — The writer-lease relation is prose between two crates, F4 — The acceptance evidence lives outside CI and outside the PR (+5 more)

### Community 238 - "Actor volume protocol model (S-02 / #110, S-02b / #131)"
Cohesion: 0.15
Nodes (13): Actor volume protocol model (S-02 / #110, S-02b / #131), Bounds, Checks run, Checks run, Cold tier: range databases (S-05, #113), Invariants, Model choices to confirm in S-03, Resolved: slot repair after a disk wipe (S-02b / #131) (+5 more)

### Community 239 - "RecvMsg"
Cohesion: 0.23
Nodes (3): MsgBuffer, MsgHeader, RecvMsg

### Community 240 - "Input"
Cohesion: 0.24
Nodes (6): Input, Command, Sent, Step, Outbound, run()

### Community 241 - "allocations.rs"
Cohesion: 0.30
Nodes (4): ALLOCATOR, Counting, measure(), record()

### Community 242 - "api"
Cohesion: 0.17
Nodes (12): cpus, environment, image, mem_limit, network_mode, profiles, restart, stop_grace_period (+4 more)

### Community 243 - "Hibernatable WebSockets (#123 / S-15)"
Cohesion: 0.17
Nodes (8): WebSocket transport refinement (#123 / S-15), Follow-up review validation (2026-11-30), Hibernatable WebSockets (#123 / S-15), Integration with origin/main (2026-11-30), Recovered-roster timing regression (2026-11-30), Review validation (2026-11-28–29), Runtime limits and mounting, Runtime validation (2026-11-27)

### Community 244 - "bedrock-lib"
Cohesion: 0.21
Nodes (12): bedrock-api, bedrock-cdn, bedrock-compute, bedrock-crash, bedrock-gateway, bedrock-kv, bedrock-lib, bedrock-quicksilver (+4 more)

### Community 247 - "MemberError"
Cohesion: 0.29
Nodes (8): Local, lopsided(), MemberError, NotLeader, Refused, minimum(), removable(), a_domain_majority_is_lopsided()

### Community 248 - "N — Shared platform infrastructure (future)"
Cohesion: 0.18
Nodes (11): B-56 — Shared API rate-limit infrastructure, B-57 — Gateway binary and shared cluster client, B-57b — Gateway public listener and relay freshness request, B-61 — Simulation speed: more simulated seconds per real second, B-62 — Partial quarantine: rebuild only the damaged range, B-63 — Operational scenarios: scale out, drain, cancel and rolling restart under load, B-64 — Appointed writer per namespace group, with a small controller log, B-65 — Shared durable log store with one group-committed fsync (+3 more)

### Community 249 - "15. Storage-Agnostic Fault Tolerance"
Cohesion: 0.18
Nodes (11): 15.10 Service Availability, 15.1 Failure Detection, 15.2 Failure Isolation, 15.3 Automatic Read Fallback, 15.4 Regional Relay Recovery, 15.5 L2 Range Redistribution, 15.6 Automatic Cache Rebuilding, 15.7 Granular Recovery (+3 more)

### Community 250 - "Mode"
Cohesion: 0.20
Nodes (8): Mode, CutReplies, Delay, Open, Refuse, Stall, StallReplies, Proxy

### Community 251 - "compute/tests/unit/storage.rs"
Cohesion: 0.29
Nodes (5): a_failed_transaction_discards_its_pages(), databases_are_isolated_and_unregister_on_drop(), query(), read_only_sql_produces_no_changes_and_failed_updates_preserve_existing_rows(), synced_pages_reopen_and_misses_name_their_page()

### Community 253 - "unit/health.rs"
Cohesion: 0.24
Nodes (8): abandoned_probe_is_retried(), every_candidate_open_fails_open(), fail(), failing_peer_is_probed_at_decreasing_rate(), failing_peer_is_skipped_within_n_calls(), only_the_active_probe_can_resolve_half_open(), PROBE_TIMEOUT, recovered_peer_is_used_after_one_probe()

### Community 255 - "Cell membership (#15 / B-12), L2 placement directory (#19 / B-16), storage health (#13 / B-14) and range handoff (#22 / B-21)"
Cohesion: 0.20
Nodes (10): Cell membership (#15 / B-12), L2 placement directory (#19 / B-16), storage health (#13 / B-14) and range handoff (#22 / B-21), Checks, Drain records, Local control storage and recovery, Model, Node-reported readiness (`volume`, #114 / S-06), Placement directory, Protocol (+2 more)

### Community 256 - "lib/tests/unit/membership.rs"
Cohesion: 0.39
Nodes (6): announced_entries_are_validated(), directory_entries_sit_beside_members_in_one_namespace(), drain_records_sit_beside_members_and_corruption_is_an_error(), entry(), ready(), voter_identity_configuration_requires_complete_unique_processes()

### Community 257 - "args"
Cohesion: 0.44
Nodes (9): build, BIN, args, context, dockerfile, build, build, build (+1 more)

### Community 258 - "relay"
Cohesion: 0.22
Nodes (9): cpus, image, mem_limit, network_mode, profiles, restart, stop_grace_period, volumes (+1 more)

### Community 259 - "Node security: mutual TLS, certificates and private networking"
Cohesion: 0.22
Nodes (8): Bare metal across providers, Certificate contract, Docker and compose hosts, Kubernetes, Nebula, Node security: mutual TLS, certificates and private networking, OpenBao reference setup, What the binaries do

### Community 260 - "CDN Implementation Plan"
Cohesion: 0.22
Nodes (9): 1. KV Prerequisites, 2. Code Structure, 4. Implementation Phases, CDN Implementation Plan, Core Principles, Phase 1 — Artifact Foundation, Phase 2 — Distributed CDN, Phase 3 — Retention and Recovery (+1 more)

### Community 261 - "H — First KV implementation"
Cohesion: 0.22
Nodes (9): B-24 — Quicksilver dataset, B-25 — KV namespace directory and management, B-26 — KV write path, B-27 — KV reads through cache-affinity routing and S3 namespace readers, B-28 — Namespace reader residency, cache budgets and basic eviction, B-29 — KV end-to-end acceptance, B-39 — Customer-KV readers and caches on B-11 materialized storage, B-58 — Simulation load: KV reads, listing and namespaces (+1 more)

### Community 262 - "Relay protocol (#14 / B-17, #16 / B-18)"
Cohesion: 0.22
Nodes (9): Cells below a relay (#89 / B-57), Checks and load measurement, Deployment and recovery, Freshness request (#140 / B-57b), Introspection and metrics (#17 / B-18b), Model, Range streams, Relay protocol (#14 / B-17, #16 / B-18) (+1 more)

### Community 263 - "src/relays/sources.rs"
Cohesion: 0.36
Nodes (4): Behind, Missing, RECHECK, Sources

### Community 264 - "src/s3.rs"
Cohesion: 0.32
Nodes (3): checksum(), context(), verify_checksum()

### Community 265 - "generation"
Cohesion: 0.36
Nodes (7): a_moved_actor_read_skips_a_cell_it_cannot_read(), adopt_skips_a_cell_it_cannot_read_and_fails_only_when_no_cell_qualified(), an_interior_split_leaves_no_database_serving_two_spans(), create(), each_once(), generation(), plans_open_split_merge_and_takeover()

### Community 266 - "cdn"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, network_mode, restart, stop_grace_period, volumes, cdn

### Community 267 - "kv"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, network_mode, restart, stop_grace_period, volumes, kv

### Community 268 - "cdn-eu-1"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, cdn-eu-1

### Community 269 - "cdn-eu-2"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, cdn-eu-2

### Community 270 - "cdn-eu-3"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, cdn-eu-3

### Community 271 - "cdn-us-2"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, cdn-us-2

### Community 272 - "cdn-us-3"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, cdn-us-3

### Community 273 - "kv-eu-2"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, kv-eu-2

### Community 274 - "kv-eu-3"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, kv-eu-3

### Community 275 - "kv-us-1"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, kv-us-1

### Community 276 - "kv-us-2"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, kv-us-2

### Community 277 - "kv-us-3"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, kv-us-3

### Community 278 - "quicksilver-eu-1"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, quicksilver-eu-1

### Community 279 - "quicksilver-eu-2"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, quicksilver-eu-2

### Community 280 - "quicksilver-eu-3"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, quicksilver-eu-3

### Community 281 - "quicksilver-us-1"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, quicksilver-us-1

### Community 282 - "quicksilver-us-2"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, quicksilver-us-2

### Community 283 - "relay-eu-1"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, relay-eu-1

### Community 284 - "relay-eu-2"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, relay-eu-2

### Community 285 - "relay-us-1"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, relay-us-1

### Community 286 - "relay-us-2"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, pull_policy, restart, stop_grace_period, volumes, relay-us-2

### Community 287 - "quicksilver"
Cohesion: 0.25
Nodes (8): cpus, image, mem_limit, network_mode, restart, stop_grace_period, volumes, quicksilver

### Community 288 - "G — Shared core: reconciliation, recovery and hardening"
Cohesion: 0.25
Nodes (8): B-20 — Reconciliation framework, B-21 — L2 bucket redistribution on node failure, B-21b — Drain nodes, cells and namespaces, B-22 — Tiered read fallback and cache rebuild, B-22b — Origin read protection: coalescing and per-cell limits, B-23 — Shared-core hardening gate: TLA+ model, deterministic simulation and crash testing, B-23a — Deterministic simulation runtime and I/O rules, G — Shared core: reconciliation, recovery and hardening

### Community 291 - "Keyspace"
Cohesion: 0.33
Nodes (4): Keyspace, L1, L2, Meta

### Community 292 - "PR #153 — Rebuild only the damaged ranges of a quarantined engine (#103 / B-62)"
Cohesion: 0.29
Nodes (6): Assumptions, Challenges, Decisions, Observable behaviour, PR #153 — Rebuild only the damaged ranges of a quarantined engine (#103 / B-62), Updating this file

### Community 293 - "C — Shared core: replication"
Cohesion: 0.29
Nodes (7): B-08 — Replication event model and ordered applier, B-09 — Single-node write API with ordered, SlateDB-durable commits, B-09b — Replicated write quorum (Raft) for the write API, B-09c — Bulk writes: many keys of one namespace in one revision, B-10 — Stream subscriptions with consistent revision boundary, B-11 — Generic API atomic materialized state, retained events and recovery, C — Shared core: replication

### Community 294 - "J — KV refinements"
Cohesion: 0.29
Nodes (7): B-37 — Cache-fill broadcast queue, B-38 — Full cache lifecycle and eviction, B-40 — `full_replica` placement and completeness, B-41 — Adaptive cache promotion and regional load balancing, B-42 — Auth dataset, B-53 — Namespace residency fairness and cold-open tuning at scale, J — KV refinements

### Community 295 - "K — CDN refinements"
Cohesion: 0.29
Nodes (7): B-43 — Artifact replica repair and range migration, B-44 — Coordinated eviction, GC and failure recovery, B-45 — Prewarming and artifact-set readiness, B-46 — Optional unreplicated L1 and popularity-based retention, B-47 — Filesystem `CacheStorage` adapter, B-49 — Large-object and range transfers, K — CDN refinements

### Community 296 - "Future development"
Cohesion: 0.29
Nodes (6): Cloudflare Pages compatibility API, Customer-KV namespace writer/reader colocation, Customer-KV S3 request cost (follow-up to #57 / B-39), Future development, Horizontally scaled API writers, Partial storage quarantine

### Community 297 - "19. Implementation Phases"
Cohesion: 0.29
Nodes (7): 19. Implementation Phases, Phase 1 — Shared Engine and Storage Abstraction, Phase 2 — Storage Fault Tolerance, Phase 3 — SurrealKV Adapter, Phase 4 — Hierarchical Replication, Phase 5 — Regional Caching, Phase 6 — Advanced Optimization

### Community 298 - "Write API Raft group model (#75 / B-09b)"
Cohesion: 0.29
Nodes (7): Checks run on 2026-11-30, Configs, Deliberate bugs, Invariants, Limits, Protocol, Write API Raft group model (#75 / B-09b)

### Community 299 - "crash.sh"
Cohesion: 0.43
Nodes (6): BEDROCK_CRASH_BINS, build(), CARGO_TARGET_DIR, run_test(), s3(), crash.sh script

### Community 301 - "StoreFault"
Cohesion: 0.29
Nodes (7): StoreFault, Ambiguous, Delay, DropRetries, Fenced, LostFlush, Unavailable

### Community 302 - "run"
Cohesion: 0.48
Nodes (7): cell_authority_survives_upstream_loss_restart_and_minority_and_replays_per_seed(), data_follows_ownership_through_faults_and_replays_per_seed(), membership_follows_relay_streams_and_replays_per_seed(), operations_keep_redundancy_and_data_and_replay_per_seed(), placement_follows_membership_and_replays_per_seed(), run(), seeds()

### Community 303 - "services"
Cohesion: 0.33
Nodes (5): services, x-service, network_mode, restart, stop_grace_period

### Community 304 - "3. CDN-Specific Implementation"
Cohesion: 0.33
Nodes (6): 3. CDN-Specific Implementation, Artifact Storage, Artifact Transfer, Declarative Retention, Deployment Integration, Regional L2

### Community 305 - "L — Compute and deploy control plane (future)"
Cohesion: 0.33
Nodes (6): B-48 — Compiled Worker artifact caching, B-50 — Deploy control plane: publish, activate, roll back, delete, B-51 — Gateway: Worker and Pages request routing, B-52 — Deploy end-to-end acceptance, B-60 — Simulation load: Workers, Pages and deploys, L — Compute and deploy control plane (future)

### Community 306 - "10. Regional Relays"
Cohesion: 0.33
Nodes (6): 10. Regional Relays, A. Replication Replay Log, B. Cache Fills, Relay Failure Handling, Relay Tiers, Two Independent Relay Channels

### Community 307 - "Write API Raft membership model (#108 / B-67)"
Cohesion: 0.33
Nodes (6): Configs, Deliberate bugs, Invariants, Limits, Protocol, Write API Raft membership model (#108 / B-67)

### Community 308 - "Storage recovery model (#11 / B-11)"
Cohesion: 0.33
Nodes (6): Atomic writer integration, Model checks (#25 / B-23 Layer 1), Raft integration (#75 / B-09b), Retention and maintenance, Storage recovery model (#11 / B-11), Validation boundaries

### Community 309 - "path"
Cohesion: 0.53
Nodes (4): every_select_the_simulation_reaches_is_biased(), sources(), the_check_finds_an_unbiased_select(), unbiased()

### Community 310 - "Fault"
Cohesion: 0.33
Nodes (6): Fault, Ambiguous, Corruption, Io, PartialScan, Unavailable

### Community 311 - "MadSim"
Cohesion: 0.33
Nodes (5): Deterministic Simulation Testing, License, MadSim, Projects, Usage

### Community 313 - "F — Shared core: relays"
Cohesion: 0.40
Nodes (5): B-17 — `bedrock-relay` binary: tiers, fan-out, subscriptions, B-18 — Relay replay log, B-18b — Relay introspection and metrics, B-19 — Regional directory and source selection, F — Shared core: relays

### Community 314 - "tlc.sh"
Cohesion: 0.80
Nodes (4): bug(), pass(), tlc.sh script, tlc()

### Community 320 - "S-20b / #148 validation"
Cohesion: 0.50
Nodes (3): Behavior covered, Results, S-20b / #148 validation

### Community 321 - "B-11 atomic namespace persistence safety model"
Cohesion: 0.50
Nodes (4): B-11 atomic namespace persistence safety model, Checks run on 2026-10-30, Raft boundary, State and actions

## Knowledge Gaps
- **255 isolated node(s):** `bedrock-api`, `bedrock-cdn`, `Foyer`, `Filesystem`, `Evict` (+250 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 2498 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **41 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `StorageResult` connect `StorageResult` to `leader.rs`, `Store`, `cold.rs`, `l2_span`, `src/s3.rs`, `unit/cdn.rs`, `Database`, `l2_key`, `generation`, `db.rs`, `StorageHealth`, `src/health/protection.rs`, `sim/tests/relays.rs`, `lib/src/cdn.rs`, `src/storage/rocksdb.rs`, `src/artifact_transfer.rs`, `unit/health/fallback.rs`, `src/replication/materialized.rs`, `cdn_l2.rs`, `support/websockets.rs`, `unit/reconciliation/rebuild.rs`, `src/retention.rs`, `foyer.rs`, `src/storage/slate.rs`, `NamespaceFactory`, `unit/health/protection.rs`, `kv_actor.rs`, `subscriptions.rs`, `storage_contract.rs`, `arc`, `unit/health/scrub.rs`, `Artifacts`, `types.rs`, `.check`, `writes.rs`, `unit/replication/writer.rs`, `unit/relays/replay.rs`, `Memory`, `writer/namespace.rs`, `s3_contract.rs`, `src/relays/client.rs`, `unit/health/storage.rs`, `src/health/fallback.rs`, `src/relays/replay.rs`, `markers.rs`, `unit/s3/object.rs`, `unit/datasets.rs`, `Writer`, `MemoryEngine`, `Spans`, `src/s3/object.rs`, `unit/storage/rocksdb.rs`, `btreemap`?**
  _High betweenness centrality (0.075) - this node is a cross-community bridge._
- **Are the 102 inferred relationships involving `StorageResult` (e.g. with `.namespaces()` and `.open()`) actually correct?**
  _`StorageResult` has 102 INFERRED edges - model-reasoned connections that need verification._
- **What connects `bedrock-api`, `bedrock-cdn`, `Foyer` to the rest of the system?**
  _255 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `StorageResult` be split into smaller, more focused modules?**
  _Cohesion score 0.027995642701525054 - nodes in this community are weakly interconnected._
- **Why does `Admin` connect `Admin` to `Store`, `vopr.rs`, `cold.rs`, `NodeConfig`, `actor_workload.rs`, `unit/client.rs`, `db.rs`, `StorageHealth`, `lib/tests/relays.rs`, `src/relays/introspection.rs`, `volume_repair.rs`, `src/artifact_transfer.rs`, `src/transport/tls.rs`, `src/serve.rs`, `tests/membership.rs`, `actors/host.rs`, `support/websockets.rs`, `unit/reconciliation/rebuild.rs`, `src/storage/slate.rs`, `crash/src/operations.rs`, `crash/src/cdn.rs`, `materialized_writer.rs`, `relay/src/membership.rs`, `src/node.rs`, `tests/artifact_transfer.rs`, `unit/artifact_transfer.rs`, `unit/health/protection.rs`, `kv_actor.rs`, `subscriptions.rs`, `crash/src/kv.rs`, `volume_cell.rs`, `arc`, `types.rs`, `sim/tests/gateway.rs`, `crash/src/lib.rs`, `unit/artifact_storage.rs`, `actors/sockets.rs`, `Error`, `Peers`, `unit/relays/siblings.rs`, `Client`, `src/health/fallback.rs`, `actor_routing.rs`, `compute_binary.rs`, `unit/datasets.rs`, `Health`, `tests/operations.rs`, `kv/src/namespaces.rs`, `Directory`, `unit/relays/server.rs`, `unit/membership/control.rs`, `src/volume.rs`, `tests/volume.rs`, `gateway/src/actors.rs`, `actor_cells.rs`, `actor_host.rs`, `actor_alarms.rs`, `tests/actors.rs`, `failover.rs`, `src/reconciliation.rs`, `src/health/protection.rs`, `Hub`, `sim/tests/relays.rs`, `NodeHandle`, `cdn_gc.rs`, `cdn_holders.rs`, `unit/health/fallback.rs`, `pb`, `cdn_l2.rs`, `unit/sockets.rs`, `kv/src/storage.rs`, `relay_load.rs`, `unit/relays/sources.rs`, `actor_dc_change.rs`, `actor_dc_restore.rs`, `volume_cold.rs`, `unit/health/scrub.rs`, `unit/reconciliation.rs`, `writes.rs`, `tests/tls.rs`, `Lru<K, V>`?**
  _High betweenness centrality (0.059) - this node is a cross-community bridge._
- **Are the 14 inferred relationships involving `StorageEngine` (e.g. with `memory()` and `Damaged`) actually correct?**
  _`StorageEngine` has 14 INFERRED edges - model-reasoned connections that need verification._
- **Should `unit/store.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.06569630212431156 - nodes in this community are weakly interconnected._