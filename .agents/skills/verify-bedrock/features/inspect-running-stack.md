# Inspect and manage a running stack

`bedrock-cli` shows and changes what a running Bedrock holds: process and member health, range placement, records, tenants and API keys, Workers and deployments, CDN artifacts, actors and their volume slots. It uses the services' own APIs with a `compute` certificate, the write token and a tenant API key, and never joins the cell. Use it to confirm the state behind a result that another recipe only observed from outside.

## Sub-features

- `cli-status`: every process ready, every member healthy, ranges and owners (`status`, `routes`, `raft`, `admin`).
- `cli-records`: decoded Quicksilver, `auth/keys` and CDN records with the revision that proves them (`record`).
- `cli-tenants`: tenants and API keys (`tenant`, `key`).
- `cli-workers`: deploy a folder by its Wrangler configuration (`deploy`), or deploy, roll back, route and delete Workers (`worker`, `deployment`), and the files the CDN keeps for them (`cdn`).
- `cli-actors`: Durable Object, D1, queue, KV, cron and workflow actors: slots, holder, stored keys, requests (`actor`).
- `cli-api`: the Cloudflare-compatible KV, D1, Queues and Workflows routes (`api`).

## How to get to it (user POV)

- In the local stack: `docker compose -f deploy/local/compose.yml exec bedrock bedrock-cli <command>`. `start.sh` writes its config and certificate.
- Anywhere else that reaches the nodes: `bedrock-cli --config cli.toml <command>`, with the keys of the config `deploy/local/start.sh` writes and a certificate for `bedrock://compute/{cell}/{node_id}`.
- `bedrock-cli --help` and `bedrock-cli <command> --help` list everything.

## Driving it with control-bedrock

Preconditions: a stack that this run started, under a Compose project of its own, so that it starts empty and shares no volume with another. In the commands below, `compose` stands for `docker compose -p bedrock-verify-<run_id> -f deploy/local/compose.yml`, with the same new `<run_id>` in every command, and `cli` for `compose exec -T bedrock bedrock-cli`. Start it with `compose up --build --wait`. The ports are fixed, so it cannot start while another local stack runs: leave that one to whoever started it, and report the block. `control-bedrock.py stack` starts no Gateway or Compute, so it has no config for the CLI.

- **Everything at once:** `compose exec -T bedrock bedrock-smoke`, only on this run's own stack, as it leaves some of what it makes in tenant `local`. It creates, reads, changes and deletes each kind of resource with the CLI and exits 0.
- **Health:** `cli status` exits 0 and prints `"ok": true`; it exits 1 and names the process or member otherwise.
- **Records:** `cli record list quicksilver infrastructure`, `cli record list auth keys` and `cli record list cdn deployments` print decoded records; without the namespace, `record list` prints the dataset's namespaces. One its readers would refuse has an `error` as its value.
- **Tenant:** `cli tenant create acme` prints the API key once; `cli tenant get acme` lists its keys and everything it owns; `cli tenant delete acme` is refused until it owns nothing.
- **Worker:** `cli worker deploy site --assets DIR` prints the deployment ID and each uploaded file; `cli cdn list site` shows what the CDN keeps of them and `cli cdn get SHA256` a file's bytes; `cli worker deploy site ID` rolls back; `cli deployment get ID` shows its assets. While the active deployment has the Wrangler setting `preview_urls`, a deploy prints as `preview_url` where that one deployment opens. `ready` says whether both CDN holders of each artifact have it, so it stays `false` on the local stack, which has one CDN node.
- **Actor:** `cli actor get d1 --id ID` shows three slots; on a healthy actor they have the same `epoch` and `holder`, and at least two the same `committed`. `cli actor scan NAMESPACE --name NAME` prints the stored keys, and `cli actor export NAMESPACE --name NAME FILE` saves the SQLite database of a Durable Object or workflow instance. A D1 database takes its ID instead: `cli actor export d1 --id ID FILE`. Neither command wakes the actor.
- **Metrics:** `cli admin gateway /metrics --grep NAME`.
- **Cleanup:** `compose down -v`, also after a failed run. `control-bedrock.py cleanup` does not stop Compose stacks, so the containers would keep their ports.

## Gotchas

- Output is JSON on stdout, errors on stderr. Some commands write bytes as they are instead: `cdn get` a file, `actor invoke` the answer's body, `admin` metrics and other text, and `api GET` a KV value. A failed HTTP request also prints its answer's body on stdout, with `HTTP {status}` on stderr. Exit status 1 means the command failed, the record does not exist, or `status` found something wrong.
- No record says that a tenant exists. It is the name on API keys and on what it owns, so a tenant without either is gone.
- The objects inside a Durable Object namespace cannot be listed: name one with `--name` or `--id`.
- `record put` writes unchecked bytes. A broken `topology/region/*` record stops every actor.
- Reads come from replicas, so a change can take a moment to show. Compare the `revision` a write printed with the one a read prints.
- Bedrock has no delete for a workflow namespace, so a tenant that owns one cannot be deleted. `record delete quicksilver infrastructure actor_ns/ID` drops the record and strands its instances' data.
- The CLI has no commands for Raft membership, drains or topology changes.
