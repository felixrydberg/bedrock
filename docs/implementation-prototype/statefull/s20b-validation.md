# S-20b / #148 validation

Validation of the change on `efe3592`, on 2026-11-29 in WSL, builds at `-j 4`. The issue is
[#148](https://github.com/felixrydberg/bedrock/issues/148).

## Behavior covered

- Compute and Volume use the shared topology and sibling-volume lookup in `lib/actors/cells`.
- Compute accepts the same `sibling_relays` map as Volume. Healthy placement uses cached views; a failed placement or
  claim marks them stale for the next request, without retrying the wake or replaying an event.
- A foreign Compute certificate may request `volume` routes; unrelated foreign service tables stay denied.
- An initial ownerless Volume directory write is suppressed until the plan has an owner. The delayed-Volume case of the
  three-cell scenario exposed this bootstrap defect.
- When one slot cell's relays do not answer, Compute places that slot as unreachable and claims on the other two
  (user decision 2026-11-29). A cell holding two slots is never left out.
- The three-cell cell-loss check deferred from [#124 / S-16](https://github.com/felixrydberg/bedrock/issues/124):
  a sibling slot cell is lost whole (relays, Quicksilver, volume). The holder keeps committing; when it dies too, the
  other host, which never read the lost cell's table, takes over without a gap or a repeat, within a 15 s bound (slot
  lease plus a wake). Seed 1 took over after 5.4 s. Without the unreachable-slot placement the takeover never happens.

Losing an actor's first cell is not covered: the Gateway does not yet skip an unreachable cell (follow-up, user decision
2026-11-29).

## Results

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed. |
| `cargo clippy --workspace --all-targets -- -D warnings` | Passed. |
| `cargo test --workspace` | Passed: 790 tests, 7 ignored. |
| madsim `compute_binary` | Both tests passed: one-cell kill/rejoin and three-cell commit, sleep and cell loss, seeds 1 and 2, each replayed. |
| madsim `actor_workload` | Passed, including every check under its deliberate bug. |
| madsim `volume_cell`, `volume_cold`, `volume_client`, `volume_repair`, `actor_host` | Passed. |
| Whole `bedrock-sim` suite (madsim) | Passed: 150 tests, `actor_routing` included. |
| `compute_binary` seeds 3–30, each replayed | Passed. Takeover after the cell loss took 5.36–5.48 s on every seed. |
| `scripts/vopr.sh quick` | Passed: 6 tests. |
| `scripts/vopr.sh sweep 500 1` | Passed: 500 seeds, 40,962 simulated seconds. Before the seed-163 fix, seed 163 failed `RedundancyRestored`, see below. |
| `scripts/vopr.sh replay 1 42 163` | Passed: identical results in two processes. |

Seed 163 (60 s, all faults) fails on this branch and passes on a clean copy of `efe3592`, with a different trace. Its
last fault, at 54.1 s, corrupts `cdn-2`'s own quarantine record (`health:quarantined:…`), and `cdn-2` is still
unhealthy at the end of the 60 s run. This change touches no CDN or health code. Its relays now skip the ownerless
initial `volume` directory write, which the VOPR cluster (no volume members) made before. With only that skip reverted,
seed 163 passes with main's exact trace (`6668670985da2255`), so the skip is what shifts the schedule. The failure
itself was in the CDN quarantine path (B-62). A rebuild read the damaged listing, took it for the whole instance, and
reported the read as a new failure, which quarantined the rebuilding source again before the whole restore that replaces
the listing, on every attempt. Reads of the quarantine record are now gated but not reported
(`a_damaged_quarantine_listing_does_not_stop_its_rebuild`, which fails without the fix), and seed 163 is in
`REGRESSIONS`. With the fix it takes another path, so the test is the lasting proof.

No TLA+ model changed. `cells.tla` does not model which service may read another cell's table, and the ownerless-write
skip only narrows the writes `handoff.tla`'s `Write` allows. No model, config, invariant or deliberate bug was touched.

VOPR ran under `taskset -c 0-3`, which caps the script's `nproc`-based seed processes at four. In WSL, git needs
`GIT_DIR` and `GIT_WORK_TREE` set for this Windows-created worktree.
