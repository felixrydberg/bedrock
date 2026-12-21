# VOPR and crash hardening

Bedrock verifies distributed invariants across two complementary runtime layers (#25 / B-23 Layers 2 and 3): deterministic fault-injection simulation (`scripts/vopr.sh`) where every seed replays identically, and real-binary SIGKILL/disk/network/S3 fault tests (`scripts/crash.sh`) against RocksDB and SeaweedFS.

## Sub-features

- `vopr-quick-and-replay` runs retained regression seeds (including CDN publish/retrieve/range/release load from `#184` and `BEDROCK_VOPR_FAULTS` fault classes) plus deliberate fault-detector bugs and verifies deterministic two-process replay of any seed.
- `vopr-sweep` runs multi-seed fault sweeps capped at 4 workers and writes failure reports on invariant breaks.
- `crash-run-and-operations` exercises real release binaries under SIGKILL, disk corruption, network stalls, S3 errors, scale-out, operator drain, rolling restarts, and `deploy` (`workerd`, `#187`).

## How to get to it (user POV)

- Run `scripts/vopr.sh quick`, `scripts/vopr.sh replay <seed>`, or `scripts/vopr.sh sweep <count> [first]` in WSL.
- Run `scripts/crash.sh run`, `scripts/crash.sh operations`, `scripts/crash.sh volume`, `scripts/crash.sh cdn`, `scripts/crash.sh kv`, or `scripts/crash.sh deploy` in WSL with Docker running (`deploy` also needs `workerd`).

## Driving it with control-bedrock

Preconditions:

- `control-bedrock.py doctor` reports `heavy_jobs: []`.
- Never start a VOPR sweep, crash run, or TLC check while another heavy job is active (`AGENTS.md` power cap).
- For `crash`, `doctor` reports `docker.running: true`.

- **VOPR quick regression.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py vopr quick --evidence ~/.cache/bedrock-evidence/vopr-quick`. Exits `0` and saves the full seed and deliberate-bug check output.
- **Deterministic replay check.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py vopr replay 42 --evidence ~/.cache/bedrock-evidence/vopr-replay-42`. Exits `0` only when two independent processes produce the exact same VOPR trace/result.
- **Short VOPR sweep.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py vopr sweep 20 --evidence ~/.cache/bedrock-evidence/vopr-sweep-20`. Exits `0` with injected fault counts and simulated seconds recorded in the evidence log.
- **Real-binary crash & operations checks (requires Docker).** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py crash run --seconds 30 --evidence ~/.cache/bedrock-evidence/crash-run` or `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py crash operations --evidence ~/.cache/bedrock-evidence/crash-ops`. Exits `0` after real binaries converge and pass history checks.

## Gotchas

- A VOPR seed reproduces only at the same commit and `BEDROCK_VOPR_SECONDS`; always record both in any bug report.
- `scripts/crash.sh` is non-deterministic because the OS kernel chooses process interleavings; always record `BEDROCK_CRASH_SEED`, commit, and fault logs on failure.
- Clean up temporary verification Cargo target dirs (`control-bedrock.py cleanup --target-dirs`) after completing a task so WSL disk space stays bounded, without ever deleting `~/.cache/sccache`.
