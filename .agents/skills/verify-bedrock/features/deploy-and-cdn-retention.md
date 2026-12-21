# Deploy control plane and CDN retention

The deploy control plane publishes deployment artifacts to `bedrock-cdn`, records deployment metadata in `quicksilver` using `If-Match` transactions, activates and rolls back active pointers, and deletes inactive deployments while `bedrock-cdn` enforces retention metadata and two-region artifact serving.

## Sub-features

- `deploy-lifecycle` publishes a pending deployment, finalizes it to `live` only once all files are held, activates or rolls back the active pointer, and marks deleted deployments permanently deleted.
- `cdn-retention` replicates ordinary `SET`/`DELETE` retention keys interpreted only by `bedrock-cdn` apply hooks and verifies SHA-256 artifact integrity.
- `cdn-gc-and-l1-popularity` coordinates idle eviction, S3 version garbage collection (`#180`), and optional unreplicated L1 plus popularity-based storage-pressure retention (`#196`).
- `cdn-two-region-recovery` serves artifacts across regions and recovers from cache damage and node kills.
- `deploy-sandbox-serving` serves static assets and executes Workers/Durable Objects via `bedrock-compute`'s `Sandbox` contract (`workerd` adapter, `#187`).

## How to get to it (user POV)

- Drive deploy operations through the deploy control plane (`crates/lib/src/deploy.rs`) publishing files to `bedrock-cdn` and updating deployment records in `quicksilver`.
- Serve and replicate CDN retention metadata and artifact bytes through `bedrock-cdn` nodes subscribed to the `cdn` dataset.

## Driving it with control-bedrock

Preconditions:

- `control-bedrock.py doctor` reports `heavy_jobs: []`.
- For `crash cdn`, `doctor` reports `docker.running: true`; for `crash deploy`, `doctor` also reports a non-null `toolchain.workerd`.

- **Deploy control plane & public deployment serving simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test deploy --evidence ~/.cache/bedrock-evidence/deploy` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test deployments --evidence ~/.cache/bedrock-evidence/deployments`. Both exit `0`.
- **CDN retention, GC, L1/L2, and artifact transfer simulation proof.** Run `control-bedrock.py sim --test cdn_retention`, `sim --test cdn_gc`, `sim --test cdn_l2`, `sim --test cdn_holders`, and `sim --test artifact_transfer` with `--evidence ~/.cache/bedrock-evidence/<name>`. Each exits `0`.
- **Real-binary two-region CDN and deploy/workerd proof (requires Docker; `workerd` for `deploy`).** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py crash cdn --evidence ~/.cache/bedrock-evidence/crash-cdn` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py crash deploy --evidence ~/.cache/bedrock-evidence/crash-deploy`. Both exit `0`.

## Gotchas

- `deleted` deployments are final (`docs/spec/deploy.tla` `DeletedFinal`); a test that reuses a deleted deployment ID must see refusal, never a resurrected active deployment.
- Any protocol change to `crates/lib/src/deploy.rs` must also update and recheck `docs/spec/deploy.tla` via `/verify-bedrock-formal` before declaring done.
- Missing SHA-256 metadata or hash mismatch on an artifact is an explicit corruption error (`bedrock_lib::s3::verify_checksum`), never a cache miss.
