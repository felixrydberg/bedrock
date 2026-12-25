# Examples

Small deployments for the local stack, and the commands to manage them.

Start the stack, then open a shell in it. It mounts this folder at `/examples`, so an edited file needs only another deploy, not a new image.

```powershell
docker compose -f deploy/local/compose.yml up --build --wait
docker compose -f deploy/local/compose.yml exec bedrock bash
```

All other commands on this page run in that shell. Each deployed Worker is at `http://{name}.localhost:8080` in a browser on your machine.

## Deploy

[`site`](./site): static files. <http://site.localhost:8080>

```bash
bedrock-cli worker deploy site --assets /examples/site/public
```

[`counter`](./counter): a Durable Object for each path. <http://counter.localhost:8080>

```bash
bedrock-cli worker deploy counter --script /examples/counter/worker.js --durable-object COUNTER=Counter
```

[`guestbook`](./guestbook): a page with a D1 database behind it. <http://guestbook.localhost:8080>

```bash
bedrock-cli api POST d1/database --data @/examples/guestbook/database.json
bedrock-cli worker deploy guestbook --script /examples/guestbook/worker.js --assets /examples/guestbook/public --d1 DB=guestbook
```

[`jobs`](./jobs): a queue, its consumer, KV and a cron trigger. <http://jobs.localhost:8080/send?job=one>, then <http://jobs.localhost:8080>

```bash
bedrock-cli api POST storage/kv/namespaces --data @/examples/jobs/kv.json
bedrock-cli api POST queues --data @/examples/jobs/queue.json
bedrock-cli worker deploy jobs --script /examples/jobs/worker.js --kv RESULTS=job-results --queue QUEUE=jobs --cron '* * * * *'
```

[`workflow`](./workflow): steps with a sleep between them. <http://workflow.localhost:8080> answers an ID, and `/?id=ID` its status.

```bash
bedrock-cli worker deploy workflow --script /examples/workflow/worker.js --workflow ORDERS=Order
```

The databases, namespaces and queues are created once. To change a Worker, run only its `worker deploy` again.

## Inspect

```bash
bedrock-cli status
bedrock-cli worker list
bedrock-cli worker get counter
bedrock-cli deployment list counter
bedrock-cli cdn list
bedrock-cli cdn list guestbook
bedrock-cli actor list
bedrock-cli tenant get local
bedrock-cli key list
bedrock-cli routes volume
bedrock-cli raft
bedrock-cli admin gateway /metrics --grep bedrock_
bedrock-cli record list quicksilver
bedrock-cli record list quicksilver infrastructure
bedrock-cli record list quicksilver deployments
bedrock-cli record list auth keys
bedrock-cli record list cdn deployments
bedrock-cli api GET d1/database
bedrock-cli api GET queues
bedrock-cli api GET storage/kv/namespaces
```

These take an ID that the commands above print:

| Command | Shows |
|---|---|
| `bedrock-cli deployment get DEPLOYMENT` | its settings and assets |
| `bedrock-cli cdn get SHA256` | an asset's or script's bytes |
| `bedrock-cli actor get NAMESPACE --name /` | who holds the counter of `/`, and its three volume slots |
| `bedrock-cli actor export NAMESPACE --name / FILE` | what it stored, as an SQLite database; `ctx.storage` is its table `_cf_KV` |
| `bedrock-cli actor invoke NAMESPACE --name /` | its answer to a request |
| `bedrock-cli actor get d1 --id DATABASE` | the same for a D1 database; also `queue` and `cron` |

## Change

```bash
bedrock-cli worker route site www.localhost
bedrock-cli worker unroute site www.localhost
bedrock-cli tenant create acme
bedrock-cli --tenant acme worker deploy acme-site --assets /examples/site/public
bedrock-cli worker delete acme-site
bedrock-cli tenant delete acme
```

`worker deploy` uploads code or files and makes them live at `{name}.localhost`. `worker route` uploads nothing: it adds another hostname to a Worker that is already deployed.

| Command | Does |
|---|---|
| `bedrock-cli worker activate WORKER DEPLOYMENT` | rolls back, or forward |
| `bedrock-cli deployment delete DEPLOYMENT` | deletes one that is not active |
| `bedrock-cli key create --permission d1:read` | issues another API key |
| `bedrock-cli key update KEY --revoked true` | revokes it |
| `bedrock-cli key delete KEY` | deletes it |
| `bedrock-cli actor delete NAMESPACE` | deletes a Durable Object namespace and every object in it |
| `bedrock-cli api DELETE d1/database/DATABASE` | deletes a database; also `queues/QUEUE` and `storage/kv/namespaces/NAMESPACE` |

## Clean up

```bash
bedrock-cli worker delete site
bedrock-cli worker delete counter
bedrock-cli worker delete guestbook
bedrock-cli worker delete jobs
bedrock-cli worker delete workflow
```

This keeps their databases, namespaces and queues. To drop everything, run `docker compose -f deploy/local/compose.yml down -v` outside the shell.

`bedrock-cli --help` lists every command, and `--help` after a command its options.
