---
name: verify-bedrock
description: "Verify Bedrock's real services, HTTP/admin endpoints, deterministic madsim/VOPR simulations, and real-binary crash scenarios with scripted proof capture. Use when proving a change to any Bedrock crate (api, relay, quicksilver, kv, cdn, volume, gateway, compute, lib) works end-to-end."
---

# Verify Bedrock

Bedrock is a multi-binary distributed system (`bedrock-api`, `bedrock-relay`, `bedrock-quicksilver`, `bedrock-kv`, `bedrock-cdn`, `bedrock-volume`, `bedrock-gateway`, `bedrock-compute`) where every binary's `main.rs` is a thin wrapper around `<crate>::run(...)` so both real Linux binaries and `cfg(madsim)` simulations execute the same service code.

All builds and runtime checks run in **WSL/Linux** (Windows lacks `libclang` for RocksDB/SQLite bindings and `madsim`). Always wrap invocations from Windows PowerShell with:

```powershell
wsl.exe -e bash -lc "cd /mnt/c/Users/balle/Documents/GitHub/bedrock && python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py <subcommand>"
```

(Adjust the WSL repo path if running from a worktree.)

Read [features/README.md](./features/README.md) first, then follow the matching feature recipe.

## Launch

Three verification modes are supported depending on what you are proving:

1. **Deterministic real-code simulation (no Docker required, works everywhere in WSL):**
   - `sim` compiles and runs `tests/sim/tests/<name>.rs` under `RUSTFLAGS="--cfg madsim"` with an isolated per-checkout target directory (`~/bedrock-verify-<checkout>-madsim`) and `CARGO_BUILD_JOBS=4`.
   - `vopr` runs `scripts/vopr.sh` (`quick`, `replay`, `sweep`, `soak`) with `VOPR_JOBS=4`.
2. **Real compiled binaries against SeaweedFS S3 (requires Docker Desktop or a reachable S3 endpoint):**
   - `stack launch` builds `bedrock-api`, `bedrock-relay`, and `bedrock-quicksilver` into `~/bedrock-verify-<checkout>` (`-j 4`), allocates fresh loopback ports, creates `/tmp/bedrock-verify-<run_id>/`, uses a disposable bucket `<bucket>-<run_id>`, and waits until `GET /ready` returns `200` on every node before returning.
   - `crash <scenario>` wraps `scripts/crash.sh` (`run`, `volume`, `operations`, `cdn`, `kv`, `deploy`) using RocksDB + SeaweedFS container `bedrock-crash-s3` on `:8333` (`deploy` also needs `workerd`).
3. **Every service in one container (requires Docker):** `docker compose -p bedrock-verify-<run_id> -f deploy/local/compose.yml up --build --wait`, and `down -v` afterwards ([recipe](./features/inspect-running-stack.md)), with `bedrock-cli` inside to inspect and manage it and `bedrock-smoke` to check it end to end.

Never share a `CARGO_TARGET_DIR` across checkouts or mix normal and `cfg(madsim)` builds in one target directory. Never start a heavy job (`cargo test --workspace`, `vopr`, `crash`, or `scripts/tlc.sh`) while another heavy job is already running.

## Doctor

Run this first whenever starting verification or diagnosing a failure:

```bash
python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py doctor
```

It returns JSON with `git` (`head`, `branch`, `dirty`, `checkout`), `toolchain` (`cargo`, `sccache`, `java`, `tla2tools_jar`, `workerd`), `docker.running`, `s3.reachable`, `heavy_jobs`, `active_stacks`, and `verify_target_dirs`. Do not proceed if `heavy_jobs` is non-empty (wait for the active job to finish). For `stack launch` or `crash`, require `docker.running: true` or `s3.reachable: true` (and `toolchain.workerd` for `crash deploy`).

## Drive

Use the helper CLI `.agents/skills/verify-bedrock/scripts/control-bedrock.py`:

- **List real-code simulation targets:** `control-bedrock.py sim --list`
- **Drive a focused simulation scenario:** `control-bedrock.py sim --test writes --evidence ~/.cache/bedrock-evidence/<run_id>`
- **Run VOPR quick regression or replay:** `control-bedrock.py vopr quick --evidence ~/.cache/bedrock-evidence/<run_id>` or `control-bedrock.py vopr replay <seed> --evidence ~/.cache/bedrock-evidence/<run_id>`
- **Launch isolated real-binary stack:** `control-bedrock.py stack launch --run-id <id>`
- **Write / delete through real `bedrock-api` HTTP:** `control-bedrock.py stack write --run-id <id> --dataset quicksilver --namespace infrastructure --key smoke/k1 --value v1 --idempotency-key req-1 --evidence ~/.cache/bedrock-evidence/<run_id>`
- **Inspect real admin endpoints:** `control-bedrock.py stack admin --run-id <id> --node relay --path /metrics --evidence ~/.cache/bedrock-evidence/<run_id>` (admin exposes `/health`, `/ready`, and `/metrics`)
- **Inspect or change a running local stack:** `docker compose -p bedrock-verify-<run_id> -f deploy/local/compose.yml exec -T bedrock bedrock-cli status`, and `--help` for records, tenants, API keys, Workers, deployments, artifacts and actors ([recipe](./features/inspect-running-stack.md)). Use it to validate state after any change to a service, not only the tests
- **Run real-binary crash scenarios:** `control-bedrock.py crash kv --evidence ~/.cache/bedrock-evidence/<run_id>` (or `run`, `volume`, `operations`, `cdn`, `deploy`)

Every mutating or build command supports `--dry-run` to preview exact commands, environment variables, and paths before execution.

## Evidence

- Store proof artifacts in `~/.cache/bedrock-evidence/<run_id>/` (default; persists across WSL auto-idle restarts unlike `/tmp`, and stays outside the repo and `/tmp/bedrock-verify-*`).
- Every proof must include: the exact command, exit code, git commit (`HEAD`), and observed response/log output. For write/replication proofs, also include a read-only confirmation of the written key and committed revision at a reader or subscriber — never treat dataset-wide relay `/metrics` counters as proof that a specific write replicated or applied. (VOPR replay proofs instead establish deterministic trace equality across two processes.)
- Exercise the real user/operator path (`PUT`/`DELETE` HTTP, `/client/v4/...` KV routes, real `bedrock_*::run()` handlers, or `scripts/crash.sh`), never internal test-only setters as a substitute.
- When a real-binary path is blocked by an environment precondition (for example, Docker Desktop is stopped so SeaweedFS cannot start), report the exact unmet precondition and what ran instead — never claim the unrun real-binary check passed.

## Cleanup

Tear down stacks by PID and scratch directory — never kill by process name:

```bash
python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py stack stop --run-id <id>
# Or remove scratch stacks and temporary ~/bedrock-verify-<checkout>* Cargo target dirs:
python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py cleanup --all-stacks --target-dirs
```

Cleanup removes only processes recorded in `/tmp/bedrock-verify-<id>/state.json`, scratch directories `/tmp/bedrock-verify-*`, and `~/bedrock-verify-<checkout>*` target dirs. It never deletes `~/.cache/sccache` or proof artifacts under `~/.cache/bedrock-evidence/`. Always confirm your proof files still exist after cleanup.

## Helpers

- [scripts/control-bedrock.py](./scripts/control-bedrock.py) — executable Python 3 stdlib CLI (no external dependencies). Run with `--help` or `<subcommand> --help` for full flags.
- [features/README.md](./features/README.md) — maintained feature verification map covering Bedrock's core surfaces. Keep it current with `/pstack:maintain-verification-skill` (or `/maintain-verification-skill` in Claude Code / `$maintain-verification-skill` in Codex).
