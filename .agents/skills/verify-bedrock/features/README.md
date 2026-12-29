# Bedrock verification map

This directory is the maintained source for verifying user-facing and operator-facing behavior of Bedrock. Read the index before driving the system, then follow the matching feature file as the recipe.

## Baseline preconditions

- Run commands inside WSL (`wsl.exe -e bash -lc "cd <wsl-repo-path> && ..."`).
- Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py doctor` first and require `heavy_jobs: []` and the expected `git.head` and `git.branch`.
- Never share a `CARGO_TARGET_DIR` between checkouts or mix normal and `cfg(madsim)` builds in one target directory. `control-bedrock.py` isolates them automatically under `~/bedrock-verify-<checkout>` and `~/bedrock-verify-<checkout>-madsim`.
- For live binary stacks (`stack launch`) and real-binary crash checks (`crash`), require `docker.running: true` or `s3.reachable: true` in `doctor`.
- Never drive a stack or container that was not started by the active verification run.

## Driving conventions

- Start every recipe from `doctor`, then run the feature's real-code simulation (`sim`), real-binary stack (`stack`), or real-binary crash scenario (`crash`).
- Treat every command as literal. Keep quoted flags, routes, and headers unchanged.
- Write all proof artifacts to `~/.cache/bedrock-evidence/<run_id>/` (persists across WSL restarts and stays outside `/tmp/bedrock-verify-*`).
- Run `control-bedrock.py cleanup` after every run, including failed runs, so scratch processes and ports are never stranded. Proof artifacts survive cleanup.

## Proof and skip reporting

- Capture both the action and the resulting observable state. For write/replication proofs, confirm the specific written key and committed revision at a reader or subscriber — never treat the write status code or dataset-wide relay counters as proof of replication. (VOPR replay proofs establish deterministic trace equality without a written key or revision.)
- CLI/test proof includes the exact command, exit code, git commit, and saved log + JSON summary under `--evidence`.
- Record the feature ID and entry point used with every artifact.
- Report an unreachable path (such as Docker Desktop stopped) with the attempted command and the unmet precondition. Never report a skipped real-binary path as verified through a simulation-only path.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph describing the observable behavior. It then uses exactly four H2 sections in this order:

1. `Sub-features` lists short IDs with one line for each behavior.
2. `How to get to it (user POV)` lists every user or operator entry point.
3. `Driving it with control-bedrock` starts with `Preconditions:` and uses labeled bullets pairing each action with an exact command and observable result.
4. `Gotchas` lists traps that can waste or invalidate a verification run.

## Features

- [Inspect and manage a running stack](./inspect-running-stack.md) covers `bedrock-cli`: health, placement, records, tenants, API keys, Workers, deployments, artifacts, actors and their volume slots.
- [Write API and replication](./write-api-and-replication.md) covers authenticated `PUT`/`DELETE`/bulk writes, `Idempotency-Key`, `If-Match` CAS, Raft control routes, and relay replication.
- [Customer KV and actors](./customer-kv-and-actors.md) covers Cloudflare-compatible KV namespaces/values/bulk routes, `min_revision` reads, and actor host/volume quorum durability.
- [Deploy control plane and CDN retention](./deploy-and-cdn-retention.md) covers deployment publish, activate, rollback, delete, and CDN artifact retention across regions.
- [Gateway freshness and routing](./gateway-freshness-and-routing.md) covers cross-cell Gateway routing, `auth/keys` fail-closed freshness, public listener limits, and WebSockets.
- [VOPR and crash hardening](./vopr-and-crash-hardening.md) covers deterministic fault-injection sweeps/replays (`scripts/vopr.sh`) and real-binary SIGKILL/disk/network/S3 convergence (`scripts/crash.sh`).
