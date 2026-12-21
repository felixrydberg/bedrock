# Gateway freshness and routing

`bedrock-gateway` routes internal cross-cell reads and actor invocations (`Actors.Invoke`) through cell and upper-tier relays, evaluates `auth/keys` locally under a fail-closed freshness bound, enforces separate connection limits for internal vs public listeners, and holds hibernatable WebSockets.

## Sub-features

- `gateway-cell-routing` learns downstream cells via `Relay.Cells`, resolves target cell Gateways via `Relay.Routes("gateway")`, and rejects misrouted cells at the cell Gateway.
- `gateway-freshness-auth` refreshes `auth/keys` freshness proofs every 5 seconds and fails closed (`gateway_fresh = 0`) when no proof younger than 30 seconds has been applied locally.
- `gateway-websockets` holds live and hibernatable WebSocket connections with bounded byte/slot budgets and ordered callback delivery.
- `gateway-public-deployments-and-limits` serves deployed static assets and Workers on `public_listen` (`#187`) and enforces `gateway-public` per-IP rate limits (`429` + `Retry-After`, `#177`).

## How to get to it (user POV)

- Connect internal mTLS clients to `bedrock-gateway`'s `listen` address for cross-cell reads and `Actors.Invoke`.
- Connect public HTTP/WebSocket clients to `bedrock-gateway`'s `public_listen` address.
- Inspect Gateway readiness and `bedrock_gateway_fresh` on `admin_listen` (`/ready`, `/metrics`).

## Driving it with control-bedrock

Preconditions:

- `control-bedrock.py doctor` reports `heavy_jobs: []`.

- **Gateway routing, deployments, and freshness simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test gateway --evidence ~/.cache/bedrock-evidence/gateway` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test deployments --evidence ~/.cache/bedrock-evidence/deployments`. Both exit `0`.
- **Actor routing simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test actor_routing --evidence ~/.cache/bedrock-evidence/actor-routing`. Exits `0`.
- **WebSocket transport and callback simulation proof.** Run `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test websockets --evidence ~/.cache/bedrock-evidence/websockets` and `python3 .agents/skills/verify-bedrock/scripts/control-bedrock.py sim --test socket_callbacks --evidence ~/.cache/bedrock-evidence/socket-callbacks`. Both exit `0`.

## Gotchas

- A restarted Gateway keeps its local `auth/keys` disk copy but not its freshness proof; it must reject keys until a new relay proof arrives (`docs/spec/freshness.tla`).
- Internal and public listeners have independent concurrency semaphores (`internal_limit`, `public_limit`); verify public load cannot starve internal routing.
- Changes to Gateway cell discovery, freshness, or WebSocket transport require rechecking `cells.tla`, `freshness.tla`, `websockets.tla`, and `websocket_transport.tla` via `/verify-bedrock-formal`.
