# Write API and replication

The Write API commits ordered `PUT`, `DELETE`, and atomic protobuf bulk writes to `bedrock-api`, enforces bearer auth, `Idempotency-Key` deduplication, and `If-Match` compare-and-swap on the namespace head, and streams committed revisions through `bedrock-relay` to subscribers.

## Sub-features

- `write-put-delete` commits ordered key sets and deletes over HTTP and returns the committed revision.
- `write-idempotency-cas` returns the original revision on `Idempotency-Key` retries and rejects stale `If-Match` heads with `412 Precondition Failed` carrying the current head.
- `write-raft-control` lists and updates write-API Raft voters through `/control/raft*` under `control_token`.
- `relay-replication` streams committed revisions to relays and exposes low-cardinality `/metrics` (`bedrock_relay_events_in_total`, `bedrock_relay_events_out_total`, `bedrock_relay_lag_seconds`, `bedrock_relay_follows_total`, `bedrock_relay_full_queue_disconnects_total`).

## How to get to it (user POV)

- Send `PUT /v1/{dataset}/{namespace}/{*key}`, `DELETE /v1/{dataset}/{namespace}/{*key}`, or `POST /v1/{dataset}/{namespace}` with `Authorization: Bearer <write_token>` to `bedrock-api`'s `write_listen` port (`7002` by default).
- Send `GET /control/raft`, `POST /control/raft/members`, `POST /control/raft/members/{id}/{promote|drain}`, or `DELETE /control/raft/members/{id}` with `Authorization: Bearer <control_token>`.
- Query `GET /health`, `GET /ready`, and `GET /metrics` on each node's `admin_listen` port (`7001` api, `7301` relay, `7401` quicksilver).

## Driving it with control-bedrock

Preconditions:

- `control-bedrock.py doctor` reports `heavy_jobs: []` and the expected `git.head`.
- For the live binary path (`stack`), `doctor` also reports `s3.reachable: true` (or Docker running with SeaweedFS on `:8333`).

- **Real-code simulation proof (no Docker required).** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test writes --evidence ~/.cache/bedrock-evidence/writes` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test relays --evidence ~/.cache/bedrock-evidence/relays`. Both exit `0` and save full logs and JSON summaries proving real `bedrock_api::run` and `bedrock_relay::run` write, CAS, idempotency, and stream catch-up behavior.
- **Raft membership simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test raft_writer --evidence ~/.cache/bedrock-evidence/raft-writer` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test raft_members --evidence ~/.cache/bedrock-evidence/raft-members`. Both exit `0`.
- **Live binary stack launch (requires S3).** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py stack launch --run-id smoke`. Output JSON has `ok: true` and all three nodes (`api`, `relay`, `quicksilver`) ready at `/ready` = `200`.
- **Authenticated write and idempotent retry.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py stack write --run-id smoke --dataset quicksilver --namespace infrastructure --key verify/k1 --value v1 --idempotency-key req-1 --evidence ~/.cache/bedrock-evidence/smoke`. Status is `200` and body is the committed revision number; repeating with the same `--idempotency-key` returns the same revision.
- **Second-view confirmation at a reader (required to prove replication).** Confirm the specific key `verify/k1` and committed revision returned by `stack write` by reading from the `quicksilver` subscriber (`Reads.Get` at `min_revision=<rev>`) or via the real-code `sim --test writes` / `sim --test relays` reader assertions. You may also query `control-bedrock.py stack admin --run-id smoke --node relay --path /metrics` as liveness telemetry, but never cite dataset-wide relay counters as proof that a specific key or revision replicated or applied.
- **Cleanup.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py stack stop --run-id smoke`. Confirm files under `~/.cache/bedrock-evidence/smoke` remain on disk.

## Gotchas

- `bedrock-api` explicitly rejects `dataset = "kv"` with `400 Bad Request`; customer KV writes go through the KV actor API, not `/v1/kv/...`.
- A multi-member Raft write group or any node configured with `control_token` requires mutual TLS in non-`madsim` builds (`crates/api/src/lib.rs`).
- A `200` on `PUT` proves the write committed at `bedrock-api`, and dataset-wide relay counters (`bedrock_relay_events_in_total` / `bedrock_relay_events_out_total`) only show aggregate enqueueing; always confirm a specific key and revision at a reader/subscriber before claiming replication.
- If `s3.reachable` is `false`, do not substitute a mock S3 server without conditional PUT — report the live-stack path skipped with the missing S3 precondition and run the `sim` path separately.
