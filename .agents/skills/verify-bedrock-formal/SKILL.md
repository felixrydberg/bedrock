---
name: verify-bedrock-formal
description: "Formally verify Bedrock's distributed protocols in docs/spec/*.tla using TLC 1.8.0 (scripts/tlc.sh) and explain results with /statechart. Use whenever changing Raft membership/writes, relay replication, cell membership/handoff, volume quorum/cold-tier/DC moves, KV actors, deploy control plane, gateway freshness, alarms, or WebSockets."
---

# Verify Bedrock (Formal / TLA+)

Bedrock verifies its highest-consequence distributed protocols — single-writer fencing, atomic durability, gap-free ordered replication, zero-downtime range handoff, fail-closed auth freshness, deploy safety, and actor quorum recovery — with exhaustive bounded model checking in **TLA+ / TLC 1.8.0** (`scripts/tla2tools.jar`, checked into the repository and run through `scripts/tlc.sh`).

TLA+ was chosen over runtime tests alone because these protocols fail on rare interleavings (concurrent deploy + delete, stale relay listings after reprovisioning, disk wipes during quorum recovery, out-of-order range handoff) that unit tests do not systematically reach.

**Verified sync commit:** `0c964c44c8d7b0241f98c9ff4d10bb07907f9f0b` (`main`). Move this commit forward ONLY after confirming every modified Rust module still matches its TLA+ model at the new commit.

## Non-negotiable rules

- **Update the TLA+ spec first** on any protocol change, together with its `.cfg`, its deliberate `Bug` controls, and its registration in `scripts/tlc.sh`.
- **Never delete or weaken** a model, config, invariant, or deliberate bug of the current protocol, and **never shrink committed bounds** to make a run pass or finish sooner. Those configs are what nightly runs check over millions of states. For quicker local iteration, run a separate smaller companion config (such as `raft_members-small`, `kv_actor-local`, `websockets-local`, `volume_dc-small`, or `placement-single`) and explicitly report which bounds ran.
- **Resource cap (`AGENTS.md`):** run at most one heavy job (TLC, `cargo test --workspace`, or VOPR sweep) at a time; use `--workers 2` (max `4`, never `auto`) and `--heap 4g`.
- **Read every TLC result with `/statechart`** (or `/pstack:statechart` in Antigravity). On an invariant violation, `/statechart` turns the counterexample into the shortest plain-English path; on a pass, it draws the state graph so reviewers do not need to read TLA+ syntax.

## Code-to-model coverage

Check whether your diff touches any formally verified code:

```bash
python3 .agents/skills/verify-bedrock-formal/scripts/control-formal.py affected --base main
```

| Protocol / Promise | Rust code | TLA+ model & configs | Plain-English harm prevented | Local runtime tier |
|---|---|---|---|---|
| Deploy lifecycle & CDN GC/idle eviction | `crates/lib/src/deploy.rs`, `crates/lib/src/cdn.rs`, `crates/cdn/src/` | `deploy.tla` (`deploy`), `cdn_gc.tla` (`cdn_gc`, `cdn_gc-split`), `cdn_idle.tla` (`cdn_idle`) | Serving a live deployment with missing CDN files, resurrecting deleted IDs, deleting retained S3 versions, or evicting active artifacts (`LiveHeld`, `ActiveLive`, `DeletedFinal`) | Fast (~1–5 s) |
| Atomic namespace persistence | `crates/lib/src/storage/slate*`, `crates/lib/src/replication/writer*` | `materialized.tla` (`materialized`) | Acknowledging buffered/torn writes, losing retry protection, or letting cleanup delete young retained events (`AtomicDurable`, `NoLostAck`, `RetryProtection`) | Fast (~1–3 s) |
| Write API Raft group, membership & appointed sequencers | `crates/api/src/`, `crates/lib/src/replication/writer*`, `.../quorum*` | `raft_writer.tla` (`raft_writer`, `raft_writer-durable`, `raft_writer-small`), `raft_members.tla` (`raft_members-small`, `-two`, `-four`, `raft_members`), `appointed_writer.tla` (`appointed_writer-single`, `-small`, `-log`, `-members-log`, `appointed_writer`, `appointed_writer-members`) | Losing acknowledged writes across leader failover, uncommanded voter changes, split-brain quorums, or stale appointed sequencers (`CommittedRecoverable`, `OnlyCommanded`, `Agree`) | Medium (use `-small`/`-single` locally; `raft_members`, `appointed_writer`, `appointed_writer-members` are nightly/slow) |
| Relay delivery, follows & range merge | `crates/lib/src/relays/`, `crates/relay/src/` | `relays.tla`, `follows.tla`, `merge.tla` | Delivering out-of-order or stale-follow events, skipping revisions, or merging adjacent ranges at mismatched cursors (`GapFreeApply`, `NoFalseGap`, `OneCursor`) | Fast (~1–15 s) |
| Cell authority, discovery, membership & range handoff | `crates/relay/src/`, `crates/lib/src/membership*`, `crates/lib/src/placement*` | `cell.tla` (incl. `CurrentStart` / `lagging-answer`), `publisher.tla`, `service_isolation.tla`, `membership.tla`, `handoff.tla` (`handoff`, `handoff-cdn`, `handoff-volume`, `handoff-volume-faulty`, `handoff-ranges-restart`), `placement.tla` (`placement-single`, `placement`) | Routing to unhealthy nodes, stale discovery answers causing safety loss, dropping old range holders before new owners are ready, cross-service freeze contamination, or oscillating range moves | `publisher`/`follows`/`merge`/`placement-single` fast; `cell`/`service_isolation`/`handoff-cdn`/`handoff-volume` medium; `membership`/`handoff`/`handoff-volume-faulty` nightly |
| Gateway cell discovery & auth freshness | `crates/gateway/src/cells*`, `crates/gateway/src/lib.rs`, `crates/lib/src/relays/fresh*` | `cells.tla`, `freshness.tla` | Serving another cell's traffic from stale relay caches, or accepting revoked API keys after a partition/restart (`ServedInTarget`, `FailClosed`) | Fast (~1–5 s) |
| Actor volume quorum, cold tier & DC move | `crates/volume/src/`, `crates/compute/src/` | `volume.tla` (`volume-base`, `-handoff`, `-wipe`, `-rewipe`, `-topology`, `-truncate`, `-delete-wipe`, `-delete-handoff`, `-delete-truncate`), `volume_cold.tla` (`-split`, `-move`), `volume_dc.tla` (`volume_dc-small`, `volume_dc`) | Losing acknowledged actor commits across slot wipes, handoffs, truncations, cold-tier splits, or cross-DC moves (`NoLostAck`, `OneWriter`, `S3Committed`, `DeletedNeverServes`) | Medium (`volume_dc-small` ~45m; `volume_dc` full nightly) |
| Customer KV actors, admission & hot-key spread | `crates/kv/src/`, `crates/compute/src/`, `crates/lib/src/relays/sources.rs` | `kv_actor.tla` (`kv_actor-local`, `-overwrite`, `-review`, `-spread`, `kv_actor`), `kv_admission.tla` | Torn bulk KV writes, quota drift, stale cache regressions under hot-key spreading, or an unauthorized or half-finished namespace delete (`AtomicCommitted`, `ExactQuota`, `CacheMonotonic`, `PurgeAuthorized`, `RecordOutlivesData`, `TombstoneFinal`) | `kv_admission` fast; `kv_actor-local`/`-spread` medium; `kv_actor` full nightly |
| Durable Object restart on deploy | `crates/compute/src/sandbox.rs` | `restart.tla` (`restart`) | Running a new event on an outdated bundle, or losing an acknowledged write to an instance started mid-event (`NoOldBundle`, `NeverBack`, `NoLostAck`) | Fast (~1 min) |
| Actor alarms & WebSockets | `crates/compute/src/alarms*`, `crates/gateway/src/sockets*`, `crates/lib/src/websockets*` | `alarms.tla`, `websockets.tla` (`websockets-local`, `websockets`), `websocket_transport.tla` | Firing stale/uncommitted alarms, losing alarms on crash, replaying WebSocket callbacks, or leaking physical connection/byte reservations | `alarms`/`websocket_transport` fast; `websockets-local` medium; `websockets` full nightly |

## How to run

Run one model together with all of its registered deliberate-bug controls.

- **On Windows PowerShell** (uses Git Bash + Windows Java; works even when WSL has no Linux `java` or `.exe` interop disabled):

```powershell
# Preferred if Windows Python is installed, otherwise run scripts/tlc.sh directly via Git Bash:
python .agents/skills/verify-bedrock-formal/scripts/control-formal.py list
python .agents/skills/verify-bedrock-formal/scripts/control-formal.py run deploy --workers 2 --heap 4g
# Direct Git Bash fallback (always works with Git for Windows + Windows Java 11+):
$env:TLC_WORKERS="2"; $env:TLC_HEAP="4g"; & "C:\Program Files\Git\bin\bash.exe" scripts/tlc.sh deploy
```

- **On Linux / WSL** (when native Linux `java` 11+ is installed):

```bash
python3 .agents/skills/verify-bedrock-formal/scripts/control-formal.py list
python3 .agents/skills/verify-bedrock-formal/scripts/control-formal.py run deploy --workers 2 --heap 4g --evidence ~/.cache/bedrock-evidence/tlc-deploy
```

Pass `--dry-run` first to inspect the exact `.cfg` bounds, bug-control count, and command before executing.

## Interpreting failures: real bug vs modeling error

1. **Invariant violation on `Bug = "none"`:** pass the TLC log to `/statechart` to render the shortest counterexample path in plain words. Check whether each transition in that trace is reachable in the Rust code:
   - If the Rust code permits that sequence of steps, it is a **real protocol bug** — report the finding and counterexample; do not weaken the invariant or shrink bounds.
   - If the Rust code enforces a guard the model omitted, it is **model drift** — cite the exact Rust file/line, update the `.tla` action to match, add or update a deliberate `Bug` control proving the invariant catches omitting that guard, and rerun.
2. **`TypeOK` fails:** this is always a modeling mistake (domain/type error inside `.tla`), never a protocol bug.
3. **A deliberate bug check prints `FAIL <model> Bug=<v> did not break <inv>`:** the invariant or model bounds are too weak to distinguish the broken protocol from the safe one — fix the model/invariant or config rather than deleting the bug check.

## Scope and honest limitations

- TLC checks **safety invariants** under finite bounds (`docs/spec/*.cfg`). Models intentionally omit fairness, so liveness (`Converged`, `RedundancyRestored`) and read-path `MinRevisionReads` are verified in Layer 2 deterministic simulation (`scripts/vopr.sh`), not TLC.
- `cell.tla` and `raft_writer.tla` abstract Raft voting/log-matching to the embedded `raft` 0.7.0 crate; `raft_members.tla` models explicit Raft voting/commits for membership changes.
- Passing a smaller local config (`-small`, `-local`, `-single`) proves the property within those smaller bounds only — always name the config and bounds in your report, and keep the full config intact for nightly runs.

## Maintenance

After changes that touched verified code without rechecking its spec, run `/pstack:maintain-formal-verification-skill` (or `/maintain-formal-verification-skill` in Claude Code / `$maintain-formal-verification-skill` in Codex) to bring the models and sync commit back in line.
