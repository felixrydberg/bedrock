# Bedrock agent instructions

## Find the relevant context

- For issue work, fetch the current issue and relevant dependencies with `gh issue view <number> --repo felixrydberg/bedrock`. Keep GitHub numbers and plan IDs together (for example, #26 / B-23a).
- When assigned an issue, search repository comments, TODOs and FIXMEs for both its GitHub issue number and plan ID (for example, #26 and B-23a), and read the issue's discussion with `gh issue view <number> --repo felixrydberg/bedrock --comments`. Identify features or integration work explicitly deferred until this task is complete. Implement and test that deferred work as part of the task when its prerequisites are satisfied; report any remaining blockers or conflicts with the issue's scope.
- Use the issue for scope and acceptance criteria; use `docs/implementation-prototype/feature-drafts.md` sections 1 and 4 for agreed architecture and section 2 for the dependency table. Later, uncreated work remains a draft.
- Explicit user decisions take precedence. Report contradictions before implementing affected behavior; continue independent work where the intended behavior is clear. Do not silently resolve conflicting requirements by inventing a design.
- Read only the documents needed: `kv.md` for storage/replication/read semantics, `code-structure.md` for module responsibilities, and `statefull/v2.md` for stateful actors. These files are under `docs/implementation-prototype/`.
- The checkout starts as scaffolding. Planned modules, binaries and test harnesses are not evidence that they already exist; inspect the actual files before using them.

## Architecture boundaries

- Put the shared distributed core in `crates/lib`. `quicksilver`, `kv`, `cdn`, `volume`, `compute` (track O), `analytics` (track P), `relay` and `api` are separate binaries, depend on `lib`, and never depend on each other.
- `bedrock-quicksilver` hosts `quicksilver`; `auth` serving awaits the future Gateway binary. `bedrock-kv` hosts customer `kv` only, with no virtual buckets and no dataset subscriptions; `bedrock-cdn` hosts `cdn` retention metadata and artifact bytes. Each subscribes only to its own datasets.
- `bedrock-volume` stores actor slots (claims, quorum logs, overlays, alarm index) in relay-assigned `volume` hash ranges, which relays place but never stream. Its holders are Compute hosts; it subscribes to no dataset.
- `bedrock-analytics` stores analytics data in relay-assigned `analytics.{cell}` hash ranges, which relays place but never stream. It depends on `lib` only, subscribes to no dataset, and exposes `analytics` tables over sibling-cell `Relay.Routes` to `analytics`, `compute` and `gateway`.
- The write API and relays are generic over datasets. Retention is ordinary SET/DELETE replication interpreted only by CDN apply hooks.
- `StorageEngine` and its adapters belong in `lib/storage`; Quicksilver keyspaces and eviction belong in `quicksilver/storage`, customer-KV reader residency in `kv/storage`. Keep CDN artifact caching behind its separate `CacheStorage` contract.
- Membership comes from relay subscriber streams; peer reachability comes from real traffic. Do not introduce a separate heartbeat/gossip protocol or membership/placement epoch. Writer fencing is a separate concern.
- KV and CDN are backing services. Worker execution runs in `compute`, and the Gateway serves a deployment's static assets (decision 17; "Pages" is compatibility-API wording only); activation, rollback and deployment records belong to the future Compute/deploy control plane.
- `compute` has one execution layer. Built-in actors run as Rust handlers in the host; customer code (Workers and Durable Objects) runs only through the `Sandbox` contract. Worker invocation and actor execution share `Executor`/`Instance`; do not add a second invoke path or a product-specific sandbox. The sandbox adapter (workerd, workerd in a Firecracker microVM) is a deployment choice.
- Workers are not actors. A Worker is a stateless execution of a CDN artifact routed to any healthy `compute` host, with no claim, lease, actor ID or SQLite VFS. Durable Objects, D1, KV, Queues and Cron are actors and keep the claim/lease and volume path.
- Keep metrics labels low-cardinality (never label Prometheus series by namespace, key, hash, or subscriber ID). Preserve the writer's `committed_at` through every hop.

## Correctness and validation

- Land #26 / B-23a before shared-core I/O work. Use runtime time/tasks, seeded randomness and simulation-compatible network/S3 seams. Keep direct filesystem, OS time and thread access inside adapters; avoid unordered map/set iteration when it affects messages or output.
- Use `bedrock_lib::monotonic_now()` for the monotonic clock and `bedrock_lib::uuid()` for random IDs, rather than `Instant::now()` or a UUID crate. Both follow madsim's simulated clock and seeded RNG.
- Simulation builds must exclude RocksDB and model buffered versus committed storage state. A seed must reproduce the same trace; keep failing seeds as regressions.
- Persist data and applied revisions atomically. Preserve ordered, duplicate-safe application, checksums, minimum-revision reads and validation before readiness. Deletes are ordered `DELETE` events and full snapshots hold no tombstones; cache fills come only from sources at least as far along as the receiver, and local not-found records belong to the KV read path (B-27).
- A missing key is `Ok(None)`; corruption, unavailability and unsupported operations are explicit errors. Preserve isolation between datasets and services.
- Shared-core changes must meet the applicable #25 / B-23 invariants and checks. Protocol changes update the TLA+ specification first. Product tracks wait for the #25 hardening gate as amended on 2026-11-07; nightly history becomes required once project-wide nightly runs exist.
- Keep every TLA+ model current with the protocol it checks. A protocol change updates the model, its configs and its deliberate bugs in the same change, and every `docs/spec` config and bug is registered in `scripts/tlc.sh`.
- Never delete or weaken a model, config, invariant or deliberate bug of the current protocol, and never shrink committed bounds to make a run pass or finish sooner. Those configs are what nightly runs check, over many millions of states. For a quicker local run, use a separate smaller config, and say in the report which bounds ran. Retire a model only when the protocol it checks is removed, and say so in the PR.
- A Rust task is not complete until `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` pass, along with the issue's relevant acceptance checks. If an environment blocker prevents a check, report it explicitly and do not claim the check passed.
- Once #26 provides the harness, validate affected I/O paths in normal and `cfg(madsim)` builds and run the documented seed/replay checks. Never claim an absent harness or an unrun gate passed.
- Add a focused regression or contract test for non-trivial behavior. Documentation-only edits need link/content checks, not the Rust test suite.
- Keep unit tests, adapter tests and contract-test helpers in each crate's `tests/` folder. Workspace-level `tests/` is for end-to-end and madsim scenarios. Use test-only module paths when tests need private implementation access.

## Route by ambiguity and consequence

Choose the cheapest available model that can reliably complete and verify the task. A short task can still require a strong model when a mistake changes durability, security or protocol semantics.

| Work | Claude Code | Codex |
| --- | --- | --- |
| Bounded discovery, dependency extraction, log summaries, mechanical edits with clear checks | Haiku 5.5 | GPT-6 Luna |
| Implementation against agreed interfaces, ordinary debugging, focused tests | Sonnet 5.5 | GPT-6.1 Sol |
| Ambiguous design, protocol changes, durability/security decisions, recovery and invariant review | Opus 5.5 | GPT-6.1 Sol with higher reasoning effort |

- The lead owns requirements, interfaces, protocol decisions and final integration. Cheap scouts return file references and evidence; the lead verifies findings that determine implementation scope or correctness.
- Start ordinary Sol/Sonnet work at medium effort, increasing it for unresolved reasoning. Keep lookup effort low; tune Luna's effort against its checks. Do not set maximum effort for every task.
- Escalate when requirements conflict, the agreed scope must expand, or a worker cannot explain a failed check. Return the evidence and unresolved question instead of repeatedly retrying the same approach.
- Select the actual worker model through the client's supported spawn options or custom agent configuration. This table is routing policy, not executable configuration; defaults may inherit the lead's model. Report unavailable models or substitutions.
- Prefer per-agent model selection over globally forcing every worker onto the cheapest model. These version choices were reviewed on 2026-10-24; revisit them when the available models change.

## Delegate independent work

- Use subagents when independent work has a clear benefit. Keep small edits and tightly sequential work with the lead. Start with at most two concurrent workers; workers do not delegate further unless requested.
- Give each worker the issue/plan ID, goal, relevant context, agreed interfaces, allowed files, acceptance checks and expected result. Send a focused brief instead of the entire conversation when possible.
- Agree shared contracts before parallel implementation. Only start work whose dependencies are complete; the dependency table and current issues take precedence over the plan's informal parallel-work summary.
- Assign disjoint files to simultaneous writers, or use isolated worktrees when appropriate. Separate context windows do not isolate files. One coordinator owns shared Cargo manifests, lockfile changes and integration.
- Workers return changed files or findings with locations, commands/check results, and unresolved risks. Return concise summaries instead of raw logs. Review workers report findings without silently editing the patch under review.
- After integration, the lead checks the combined changes and runs the relevant validation. Individual worker success does not prove the combined result works.

## Draft new issues

- Draft a new issue when work turns up something that needs tracking outside the current issue's scope: a bug or gap the issue's acceptance criteria do not cover, a deferred feature or integration with no issue, or a blocker that needs its own design decision.
- Do not draft one for a fix that belongs to the current issue or is small enough to stay in its PR. Search open and closed issues and `feature-drafts.md` first. If an existing issue covers it, amend that issue with an "Amendment" comment instead.
- Write the draft with the repository's GitHub issue template from `.github/ISSUE_TEMPLATE/` when one exists. The repository has none at present, so use the fields existing issues use (problem, proposed solution, additional context), plus acceptance criteria and dependencies written as `#N / B-NN`.
- Show the user the full title and body of the draft and wait for confirmation. Do not publish before confirmation.
- After confirmation, create the issue with `gh issue create --repo felixrydberg/bedrock` using the confirmed text. Add a blocked-by link for each open dependency and update `feature-drafts.md` as described under "Coordinate issue sessions".
- Then start a new chat whose first message is `/poteto-mode` followed by the issue URL, for example `/poteto-mode https://github.com/felixrydberg/bedrock/issues/<n>`. That session follows "Coordinate issue sessions", including plan mode and its own linked branch.

## Coordinate issue sessions

The lead session plans, creates issues and starts issue sessions. Each issue is implemented in its own session.

- Run each issue in its own worktree session on the issue's GitHub-linked branch. Create and link the branch through the GitHub CLI with `gh issue develop <number> --repo felixrydberg/bedrock --base main`, without `--name`. Keep the issue branch name generated by that command; never add `codex/`, `claude/` or another agent prefix. Start the session from that branch and have the session `git switch` to it. Do not substitute an app-generated branch or create an issue branch independently with `git switch -c`.
- Start every issue session in plan mode. The session reads the issue and code, writes its plan, and asks the user to approve it (`ExitPlanMode`) before editing files. Open design questions go into the plan. The lead does not approve plans for the user.
- Keep one issue per branch and one PR per issue, so each change gets its own review.
- A session's job ends at implementing the issue, running its checks, committing and pushing the linked branch, and opening a draft PR. Commit and push without waiting for approval, also before the checks have passed: they run on GitHub (see "Power and host resources"), and the session is finished once they pass on its last commit. After the first push, run the `/pr-summary` skill against `origin/main` and save the output as `<issue>-pr-body.md` in the shared side-session-notes folder, along with the PR title. The lead opens it as a draft with `gh pr create --draft`, since auto mode blocks sessions from creating PRs. The user marks PRs ready, merges them and archives finished sessions. Never do any of those.
- When an issue session has pushed, the lead starts the next unblocked issue, keeping the two-session limit.
- Start at most two issue sessions at a time, and only for issues whose blockers are merged. Tell each session to check for a running heavy job before starting one (see "Power and host resources").
- When starting sessions, give the user links to each issue and each session.
- The user makes the design decisions a session raises, normally in that session. Do not answer a session's question for the user. If the user answers in the lead session, forward their words to the session, quoted.
- Never edit an issue's body. Amend it with an "Amendment" comment. When creating issues, write dependencies as `#N / B-NN` and add a GitHub blocked-by link for each open dependency (`POST /repos/felixrydberg/bedrock/issues/{n}/dependencies/blocked_by` with the blocker's database `id`). In `feature-drafts.md`, replace a created draft's body with a `Created:` link and link its ID in the §2 table.
- Leave the lead session's doc edits uncommitted until the user asks for a commit.
- The shared `.git/config`, and once `AGENTS.md`, have been found overwritten with NUL bytes while sessions were running. If git reports "bad config line 1", restore the config from `.git/config.corrupt-backup` plus `[extensions] worktreeConfig = true`, then set the upstreams again. Check other recently written files for NUL bytes too.

## Keep changes small

- Look for ways to simplify a component by moving predictable work into an existing library, platform capability or simpler data representation. A simple component paired with a well-understood transformation elsewhere can achieve the same result with less custom machinery. Compare the total code, operational cost and failure modes across both layers; preserve required guarantees and report specification changes before implementing them.
- In every PR, inspect affected code and dependencies for dead code, superseded paths, duplicate abstractions and unused configuration. Remove what the change makes unnecessary after checking callers, and update the related tests and docs. Prefer existing dependency APIs over project wrappers that add no required behavior; keep unrelated cleanup out of the PR.
- Reuse existing contracts, helpers and dependencies. Search affected callers before changing a shared interface and update all affected callers and tests.
- Implement the issue's acceptance criteria without speculative features, dependencies or abstractions. Preserve validation, error handling and failure isolation.
- Preserve unrelated local work. Do not commit, publish or edit GitHub content when the user asked only for a draft.
- Report the outcome, checks actually run and material limitations concisely.

## Builds and disk hygiene

- Build in WSL (`wsl.exe -e bash -lc "..."`); Windows lacks libclang for RocksDB's bindings. The login shell's `~/.profile` sets `RUSTC_WRAPPER=sccache`, `CARGO_INCREMENTAL=0` and `SCCACHE_CACHE_SIZE=40G`, so every build shares one content-addressed compiler cache in `~/.cache/sccache`. Never delete that cache; sccache evicts at its cap.
- Give each checkout its own `CARGO_TARGET_DIR` under `~`, off the Windows drive: `~/bedrock-<issue>` for normal builds and `~/bedrock-<issue>-madsim` for `RUSTFLAGS="--cfg madsim"` builds, since a `RUSTFLAGS` change invalidates a target dir. Never point two checkouts, worktrees or temporary source copies at one target dir: cargo identifies workspace crates by their path relative to the workspace root and judges freshness by file times, so one checkout silently links another's code (verified 2026-11-20). sccache keys on source content and is safe to share.
- With a warm cache a fresh target dir rebuilds quickly: RocksDB's C/C++ comes from sccache (a cold `bedrock-lib` build fell from 602 s to 142 s at `-j 2`). Rust crates do not hit across different target dirs, because their absolute paths are part of the key.
- When you spawn a worker, worktree or test environment, or create a `CARGO_TARGET_DIR`, clean up WSL space as part of the task: delete the target dirs you created and Docker artifacts no running task uses, and list what you removed in the report.
- Defer VHDX compaction to the user, or obtain explicit approval after affected work has stopped. To compact the distro's `ext4.vhdx` and Docker Desktop's `docker_data.vhdx`, quit Docker Desktop, run `wsl --shutdown`, then `Optimize-VHD -Mode Full` from an elevated PowerShell. Deleting alone does not return space to Windows.
- Compaction needs an elevated shell. If you cannot run that step, say so in the report and leave it to the user.

## Power and host resources

- We want to limit power, resource use and SSD writes on the development PC. Run heavy checks on GitHub: the repository is public, so its runners are free.
- Push the branch and let the PR's CI run formatting, clippy, `cargo test --workspace`, the simulations and `scripts/vopr.sh quick`, on the merge with `main`. A failing push to a draft PR is fine. Anything longer or more specific (seed sweeps, soaks, TLC, crash tests, a run without the fix) goes through `gh workflow run run.yml --ref <branch> -f command='<command>'`; start several at once with separate seed ranges or models. Read results with `gh run view <id> --log-failed`.
- GitHub runs 20 of our jobs at once, for all sessions together. Get the draft PR opened as soon as the branch compiles, and don't repeat in `run.yml` what its CI runs. Put related short checks into one run, and cancel your own runs that a newer push made useless. Use `RUSTFLAGS="--cfg madsim"` without extra flags, or the build can't use the cache; CI denies warnings through `cargo clippy ... -- -D warnings`.
- Build locally only for a single focused test while writing code, or when GitHub cannot run the check. Say in the report which checks ran where. The rules below are for those local runs.
- Run at most one heavy job at a time: TLC (`scripts/tlc.sh`), a full `cargo test --workspace`, or a madsim seed sweep. Do not start a second one while another is running.
- Cap parallelism for every heavy run: use `cargo ... -j 4` or `CARGO_BUILD_JOBS=4`, and do not pass `-workers auto` to TLC. Use a fixed TLC worker count of at most 4, and bound the JVM heap (for example `JDK_JAVA_OPTIONS=-Xmx4g`).
- Do not run seed sweeps or long TLC checks in a worker alongside the lead's own builds. Run them in sequence and report the cap used.
- If a run is interrupted or the machine reboots, do not retry at the same parallelism. Lower the cap, record the cap in the report, and tell the user.

The codebase is yours: What its for and how its built is your call, and you'll keep building on it.

## graphify

This project has a knowledge graph at graphify-out/ with god nodes, community structure, and cross-file relationships.

When the user types `/graphify`, use the installed graphify skill or instructions before doing anything else.

Rules:
- When graphify-out/graph.json exists, use the graph before your first grep, search or source-file read for a codebase question, and put this rule in every subagent prompt that explores code. For a precise structural lookup, run a terse `file:line` command — `graphify def NAME`, `graphify callers NAME` / `graphify callees NAME` (add `--depth 3` for callers of callers), `graphify chain FROM TO`, `graphify importers FILE`, `graphify tests NAME`, or `graphify outline FILE`; `callers` already cross-checks with rg, so do not grep again to confirm. Use `graphify query "<question>"` for a broad question about how a feature spans files. Read raw files only for the lines these commands point to. Use `graphify path "<A>" "<B>"` for relationships and `graphify explain "<concept>"` for focused concepts. When the answer is under a Markdown heading, `graphify section "<heading>"` prints that section's text, so the .md need not be opened. These return a scoped subgraph, usually much smaller than GRAPH_REPORT.md or raw grep output.
- Dirty graphify-out/ files are expected after hooks or incremental updates; dirty graph files are not a reason to skip graphify. Only skip graphify if the task is about stale or incorrect graph output, or the user explicitly says not to use it.
- If graphify-out/wiki/index.md exists, use it for broad navigation instead of raw source browsing.
- Read graphify-out/GRAPH_REPORT.md only for broad architecture review or when query/path/explain do not surface enough context.
- After modifying code, run `graphify update .` to keep the graph current (AST-only, no API cost).
- A committed graphify-out/graph.json is rewritten whole on every build, so a large diff to it in a pull request is expected. Do not flag it as churn or suggest skipping the graph rebuild or its hooks.

# graphify
- **graphify** (`.claude/skills/graphify/SKILL.md`) - any input to knowledge graph. Trigger: `/graphify`
When the user types `/graphify`, use the installed graphify skill or instructions before doing anything else.
