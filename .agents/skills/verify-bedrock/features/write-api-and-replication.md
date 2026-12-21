# Write API and replication

The Write API commits ordered `PUT`, `DELETE`, and atomic protobuf bulk writes to `bedrock-api`, enforces bearer auth, `Idempotency-Key` deduplication, and `If-Match` compare-and-swap on the namespace head, and streams committed revisions through `bedrock-relay` to subscribers.

## Sub-features

- `write-put-delete` commits ordered key sets and deletes over HTTP and returns the committed revision.
- `write-idempotency-cas` returns the original revision on `Idempotency-Key` retries and rejects stale `If-Match` heads with `412 Precondition Failed` carrying the current head.
- `write-raft-control` lists and updates write-API Raft voters through `/control/raft*` under `control_token`.
- `write-rate-limits` enforces shared per-scope rate limits (`#177`) returning `429 Too Many Requests` with `Retry-After`.
- `relay-replication` streams committed revisions to relays and exposes low-cardinality `/metrics` (`bedrock_relay_events_in_total`, `bedrock_relay_events_out_total`, `bedrock_relay_lag_seconds`, `bedrock_relay_follows_total`, `bedrock_relay_full_queue_disconnects_total`).

## How to get to it (user POV)

- Send `PUT /v1/{dataset}/{namespace}/{*key}`, `DELETE /v1/{dataset}/{namespace}/{*key}`, or `POST /v1/{dataset}/{namespace}` with `Authorization: Bearer <write_token>` to `bedrock-api`'s `write_listen` port (`7002` by default).
- Send `GET /control/raft`, `POST /control/raft/members`, `POST /control/raft/members/{id}/{promote|drain}`, or `DELETE /control/raft/members/{id}` with `Authorization: Bearer <control_token>`.
- Query `GET /health`, `GET /ready`, and `GET /metrics` on each node's `admin_listen` port (`7001` api, `7301` relay, `7401` quicksilver).

## Driving it with control-bedrock

Preconditions:

- `control-bedrock.py doctor` reports `heavy_jobs: []` and the expected `git.head`.
- For the live binary path (`stack`), `doctor` also reports `s3.reachable: true` (or Docker running with SeaweedFS on `:8333`).

- **Real-code replication proof (specific key & revision at a reader; no Docker required).** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test writes --evidence ~/.cache/bedrock-evidence/writes` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test relays --evidence ~/.cache/bedrock-evidence/relays`. Both exit `0` and prove write commit, idempotency, and recovery through `bedrock_api::app` plus subscriber replication and catch-up at the committed revision through relay `Hub` code (they do not exercise `bedrock_api::run`/`bedrock_relay::run` startup or `If-Match` CAS). For full `bedrock_api::run`/`bedrock_relay::run` end-to-end replication with mTLS cell membership and RocksDB verification, run `control-bedrock.py crash run --evidence ~/.cache/bedrock-evidence/crash-run`.
- **Raft membership simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test raft_writer --evidence ~/.cache/bedrock-evidence/raft-writer` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test raft_members --evidence ~/.cache/bedrock-evidence/raft-members`. Both exit `0`.
- **Live write-API smoke stack launch (requires S3).** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py stack launch --run-id smoke`. Output JSON has `ok: true` and all three nodes (`api`, `relay`, `quicksilver`) ready at `/ready` = `200`.
- **Authenticated write, idempotent retry, and CAS check on the live smoke stack.** Use a separate `--evidence` directory for each request so each response artifact is preserved independently:
  1. Initial write: `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py stack write --run-id smoke --dataset quicksilver --namespace infrastructure --key verify/k1 --value v1 --idempotency-key req-1 --evidence ~/.cache/bedrock-evidence/smoke-put` (status `200`, returns committed revision `<rev>`).
  2. Idempotent retry: repeat with the same `--idempotency-key req-1` and `--evidence ~/.cache/bedrock-evidence/smoke-retry` (status `200`, returns the same `<rev>`).
  3. CAS rejection: send a distinct `--idempotency-key req-2` with `--if-match 0` and `--evidence ~/.cache/bedrock-evidence/smoke-cas` so it reaches the CAS check instead of the `req-1` idempotency cache (fails with `412 Precondition Failed` carrying `<rev>`).
- **Smoke stack liveness check (not a replication proof).** Query `control-bedrock.py stack admin --run-id smoke --node api --path /ready` and `--node relay --path /metrics` to confirm healthy process telemetry. Because `stack launch` starts a plaintext region-tier relay without cell membership or placement directories, it verifies write-API commit/CAS/idempotency and process readiness only — never cite this smoke stack or dataset-wide relay counters as proof that `verify/k1` replicated to a `Reads.Get` subscriber (use `sim --test writes`/`relays` or `crash run` above for replication proof).
- **Cleanup.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py stack stop --run-id smoke`. Confirm files under `~/.cache/bedrock-evidence/smoke-put`, `~/.cache/bedrock-evidence/smoke-retry`, and `~/.cache/bedrock-evidence/smoke-cas` remain on disk.

## Gotchas

- `bedrock-api` explicitly rejects `dataset = "kv"` with `400 Bad Request`; customer KV writes go through the KV actor API, not `/v1/kv/...`.
- A wildcard `*` policy in `rate_limits` also limits internal writers; scope write-API policies to specific datasets/namespaces unless global throttling is intended.
- A multi-member Raft write group or any node configured with `control_token` requires mutual TLS in non-`madsim` builds (`crates/api/src/lib.rs`).
- A `200` on `PUT` proves the write committed at `bedrock-api`, and dataset-wide relay counters (`bedrock_relay_events_in_total` / `bedrock_relay_events_out_total`) only show aggregate enqueueing; `stack launch` runs a plaintext region-tier relay without cell placement, so prove specific-key replication through `sim --test writes`/`relays` or `crash run` (real-binary mTLS cell cluster).
- If `s3.reachable` is `false`, do not substitute a mock S3 server without conditional PUT — report the live-stack path skipped with the missing S3 precondition and run the `sim` path separately.
