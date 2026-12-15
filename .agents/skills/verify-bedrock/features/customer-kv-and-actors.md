# Customer KV and actors

Customer KV exposes Cloudflare-compatible namespace and key/value HTTP endpoints backed by KV actors on `bedrock-compute` and `bedrock-volume` quorum slots, with read-through caches on `bedrock-kv` and strict `min_revision` / `directory_min_revision` freshness semantics.

## Sub-features

- `kv-namespaces` creates, lists, reads, renames, deletes, and purges tenant KV namespaces with quotas.
- `kv-values-and-bulk` reads, writes, deletes, lists keys, fetches metadata, and executes bulk put/get/delete with `min_revision` enforcement.
- `actor-quorum-and-leases` acquires single-writer actor claims on `bedrock-volume`, appends across quorum slots, handles alarms, and recovers cleanly after slot wipes or host restarts.

## How to get to it (user POV)

- Manage namespaces at `/client/v4/accounts/{tenant}/storage/kv/namespaces`, `.../{id}`, and `.../{id}/purge`.
- Read/write values at `/client/v4/accounts/{tenant}/storage/kv/namespaces/{id}/values/{*key}`, `.../metadata/{*key}`, `.../keys`, `.../bulk`, `.../bulk/get`, and `.../bulk/delete` (optionally passing `?min_revision=<n>&directory_min_revision=<m>`).
- Invoke durable actors through `bedrock-gateway` (`Actors.Invoke`) routed to `bedrock-compute` hosts backed by `bedrock-volume`.

## Driving it with control-bedrock

Preconditions:

- `control-bedrock.py doctor` reports `heavy_jobs: []`.
- For the real-binary `crash kv` and `crash volume` checks, `doctor` reports `docker.running: true`.

- **KV actor & namespace simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test kv_actor --evidence ~/.cache/bedrock-evidence/kv-actor` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test namespaces --evidence ~/.cache/bedrock-evidence/namespaces`. Both exit `0` and save logs under `~/.cache/bedrock-evidence/`.
- **Actor host, routing, alarms, and volume simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test actor_host --evidence ~/.cache/bedrock-evidence/actor-host`, `control-bedrock.py sim --test volume --evidence ~/.cache/bedrock-evidence/volume`, and `control-bedrock.py sim --test actor_alarms --evidence ~/.cache/bedrock-evidence/actor-alarms`. Each exits `0`.
- **Real-binary KV and volume kill proof (requires Docker).** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py crash kv --evidence ~/.cache/bedrock-evidence/crash-kv` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py crash volume --evidence ~/.cache/bedrock-evidence/crash-volume`. Output reports every acknowledged KV write and volume commit survived process kills across real `bedrock-compute`, `bedrock-gateway`, `bedrock-volume`, and `bedrock-kv` binaries.

## Gotchas

- `bedrock-kv` hosts customer `kv` only (no virtual buckets and no dataset subscriptions); namespace writes go through KV actors, never direct `/v1/kv/...` calls on `bedrock-api`.
- `scripts/crash.sh kv` runs its own scripted kill sequence and ignores `BEDROCK_CRASH_FAULTS`.
- A missing key is `Ok(None)` (`404` at HTTP); corruption, unavailability, or unmet `min_revision` must surface as explicit errors, never silent empty reads.
