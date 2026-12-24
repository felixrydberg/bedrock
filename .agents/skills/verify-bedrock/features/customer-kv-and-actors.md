# Customer KV and actors

Customer KV exposes Cloudflare-compatible namespace and key/value HTTP endpoints backed by KV actors on `bedrock-compute` and `bedrock-volume` quorum slots, with read-through caches on `bedrock-kv` and strict `min_revision` / `directory_min_revision` freshness semantics.

## Sub-features

- `kv-namespaces` creates, lists, reads, renames, and deletes tenant KV namespaces with quotas.
- `kv-values-and-bulk` reads, writes, deletes, lists keys, fetches metadata, and executes bulk put/get/delete with `min_revision` enforcement and load-based hot-key cache spreading (`#186`).
- `actor-quorum-and-leases` acquires single-writer actor claims on `bedrock-volume`, appends across quorum slots, tolerates stale discovery (`#185`), handles alarms, and recovers cleanly after slot wipes or host restarts.
- `d1-and-sandbox` runs built-in D1 SQLite actors and customer Workers/Durable Objects through `bedrock-compute`'s `Sandbox` contract (`#187`).

## How to get to it (user POV)

- Manage namespaces at `/client/v4/accounts/{tenant}/storage/kv/namespaces` and `.../{id}`. `DELETE` destroys the namespace's actor, then removes its record; repeat it after an error.
- Read/write values at `/client/v4/accounts/{tenant}/storage/kv/namespaces/{id}/values/{*key}`, `.../metadata/{*key}`, `.../keys`, `.../bulk`, `.../bulk/get`, and `.../bulk/delete` (optionally passing `?min_revision=<n>&directory_min_revision=<m>`).
- Invoke durable actors through `bedrock-gateway` (`Actors.Invoke`) routed to `bedrock-compute` hosts backed by `bedrock-volume`.

## Driving it with control-bedrock

Preconditions:

- `control-bedrock.py doctor` reports `heavy_jobs: []`.
- For the real-binary `crash kv` and `crash volume` checks, `doctor` reports `docker.running: true`.

- **KV actor, hot-key spread & namespace simulation proof.** Run `control-bedrock.py sim --test kv_actor`, `sim --test kv_hot_keys`, and `sim --test namespaces` with `--evidence ~/.cache/bedrock-evidence/<name>`. All exit `0`.
- **Actor host, stale discovery, D1, sandbox, alarms, and volume simulation proof.** Run `control-bedrock.py sim --test actor_host`, `sim --test volume`, `sim --test volume_cell`, `sim --test actor_alarms`, `sim --test d1`, `sim --test sandbox`, and `sim --test compute_binary` with `--evidence ~/.cache/bedrock-evidence/<name>`. Each exits `0`.
- **Real-binary KV and volume kill proof (requires Docker).** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py crash kv --evidence ~/.cache/bedrock-evidence/crash-kv` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py crash volume --evidence ~/.cache/bedrock-evidence/crash-volume`. Output reports every acknowledged KV write and volume commit survived process kills across real `bedrock-compute`, `bedrock-gateway`, `bedrock-volume`, and `bedrock-kv` binaries.

## Gotchas

- `bedrock-kv` hosts customer `kv` only (no virtual buckets and no dataset subscriptions); namespace writes go through KV actors, never direct `/v1/kv/...` calls on `bedrock-api`.
- `scripts/crash.sh kv` runs its own scripted kill sequence and ignores `BEDROCK_CRASH_FAULTS`.
- A missing key is `Ok(None)` (`404` at HTTP); corruption, unavailability, or unmet `min_revision` must surface as explicit errors, never silent empty reads.
