# Deploy control plane and CDN retention

The deploy control plane publishes deployment artifacts to `bedrock-cdn`, records deployment metadata in `quicksilver` using `If-Match` transactions, activates and rolls back active pointers, and deletes inactive deployments while `bedrock-cdn` enforces retention metadata and two-region artifact serving.

## Sub-features

- `deploy-lifecycle` publishes a pending deployment, finalizes it to `live` only once all files are held, activates or rolls back the active pointer, and marks deleted deployments permanently deleted.
- `cdn-retention` replicates ordinary `SET`/`DELETE` retention keys interpreted only by `bedrock-cdn` apply hooks and verifies SHA-256 artifact integrity.
- `cdn-two-region-recovery` serves artifacts across regions and recovers from cache damage and node kills.

## How to get to it (user POV)

- Drive deploy operations through the deploy control plane (`crates/lib/src/deploy.rs`) publishing files to `bedrock-cdn` and updating deployment records in `quicksilver`.
- Serve and replicate CDN retention metadata and artifact bytes through `bedrock-cdn` nodes subscribed to the `cdn` dataset.

## Driving it with control-bedrock

Preconditions:

- `control-bedrock.py doctor` reports `heavy_jobs: []`.
- For `crash cdn`, `doctor` reports `docker.running: true`.

- **Deploy control plane simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test deploy --evidence ~/.cache/bedrock-evidence/deploy`. Exits `0` with full simulation log in `~/.cache/bedrock-evidence/deploy/sim-deploy.log`.
- **CDN retention and artifact transfer simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test cdn_retention --evidence ~/.cache/bedrock-evidence/cdn-retention` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test artifact_transfer --evidence ~/.cache/bedrock-evidence/artifact-transfer`. Both exit `0`.
- **Real-binary two-region CDN proof (requires Docker).** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py crash cdn --evidence ~/.cache/bedrock-evidence/crash-cdn`. Exits `0` after verifying two-region publish, retrieval, node kills, and cache-damage recovery on real binaries.

## Gotchas

- `deleted` deployments are final (`docs/spec/deploy.tla` `DeletedFinal`); a test that reuses a deleted deployment ID must see refusal, never a resurrected active deployment.
- Any protocol change to `crates/lib/src/deploy.rs` must also update and recheck `docs/spec/deploy.tla` via `/verify-bedrock-formal` before declaring done.
- Missing SHA-256 metadata or hash mismatch on an artifact is an explicit corruption error (`bedrock_lib::s3::verify_checksum`), never a cache miss.
