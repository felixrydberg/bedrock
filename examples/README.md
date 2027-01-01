# Examples

Small deployments for the local stack, and the commands to manage them.

Start the stack, and add its `bedrock-cli` to this terminal's path. Run both in the repository's folder:

```powershell
docker compose -f deploy/local/compose.yml up --build --wait
$env:Path += ";$PWD\deploy\local"
```

Then deploy an example from its folder:

```powershell
cd examples/guestbook
bedrock-cli deploy
```

That `bedrock-cli` runs in a container that sees only the current folder and what is below it. On Linux or macOS, open a shell in the stack instead, which has this folder at `/examples`: `docker compose -f deploy/local/compose.yml exec bedrock bash`. The commands below are for that shell; from your own terminal, use paths below the current folder.

## Deploy

```bash
bedrock-cli deploy /examples/site
bedrock-cli deploy /examples/counter
bedrock-cli deploy /examples/guestbook
bedrock-cli deploy /examples/jobs
bedrock-cli deploy /examples/workflow
```

| Example | Shows | Open |
|---|---|---|
| [`site`](./site) | static files | <http://site.localhost:8080> |
| [`counter`](./counter) | a Durable Object for each path | <http://counter.localhost:8080> |
| [`guestbook`](./guestbook) | a page with a D1 database behind it | <http://guestbook.localhost:8080> |
| [`jobs`](./jobs) | a queue, its consumer, KV and a cron trigger | <http://jobs.localhost:8080/send?job=one>, then <http://jobs.localhost:8080> |
| [`workflow`](./workflow) | steps with a sleep between them | <http://workflow.localhost:8080> answers an ID, and `/?id=ID` its status |

`deploy` reads the folder's Wrangler configuration, `wrangler.json`, `wrangler.jsonc` or `wrangler.toml`, creates the databases, KV namespaces and queues it names that do not exist, and makes the Worker live. Run it again after a change. `bedrock-cli worker deploy` uploads and makes live from options, without a file. The KV namespaces, D1 databases and queues it names must exist: create them with `bedrock-cli api`.

A deploy makes the Worker live first and then sets up the queues it consumes. If a queue fails, the command exits 1 and lists it under `failed_consumers`. `deploy --id DEPLOYMENT` finishes the queues without deploying again, and is refused once another deployment was activated since, or after `worker delete`: deploy again without it. A rollback does not change queues.

A Cloudflare project deploys the same way, with these differences:

- `main` must be one bundled JavaScript module, and a script that imports anything but `node:` and `cloudflare:` modules is refused. For TypeScript or a project with imports, run `npx wrangler deploy --dry-run --outdir dist`, then `bedrock-cli deploy --script dist/index.js`. Wrangler leaves imported `.txt`, `.html`, `.sql` and `.wasm` files outside the script. Bundle text into it instead, and Bedrock has no way to load `.wasm`:

  ```bash
  npx esbuild src/index.ts --bundle --format=esm --external:node:* --external:cloudflare:* --loader:.txt=text --outfile=dist/index.js
  ```

- A script that throws while it starts, or a compatibility date newer than the cluster's workerd, is refused with workerd's error, and the earlier deployment keeps serving. Only the cell the CLI connects to is asked, and making a script live, a rollback included, needs a running Compute host there. Assets without a script and `worker deploy --upload-only` do not.
- `preview_urls` is off unless it is `true`. While a deployment with it is active, anyone who has the ID of one of the Worker's deployments can open it at `{deployment}.localhost`, and a deploy prints that address as `preview_url`. A preview uses the same databases and namespaces.
- A KV `id` is the namespace's title, or its ID in Bedrock. D1 databases go by `database_name`.
- Settings that do not apply to Bedrock, such as `routes` and `observability`, are listed as `ignored` in the output. `env` is one of them: the top-level settings are deployed. Add a hostname with `worker route`. A `limits.cpu_ms` above 10 seconds applies, up to 30.
- A setting that Bedrock lacks, such as `r2_buckets`, stops the deploy with an error.
- Assets are served by their exact path: `/about` does not find `about.html`.
- D1 migrations are not run.

To deploy for another tenant, pass its API key too when the configuration names D1 databases or queues: `bedrock-cli --tenant acme deploy --key KEY`.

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
bedrock-cli --tenant acme worker delete acme-site
bedrock-cli tenant delete acme
```

`deploy` and `worker deploy` upload code or files and make them live, and print the address as `url`. That is `{name}.localhost`, or `{name}-{6 characters}.localhost` when another tenant already has the name. The Worker keeps its address until `worker delete`, and every command takes the name you chose. `worker route` uploads nothing: it adds another hostname to a Worker that is already deployed.

| Command | Does |
|---|---|
| `bedrock-cli worker deploy WORKER DEPLOYMENT` | serves an earlier deployment again (a rollback), or a later one |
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

This keeps their databases, namespaces and queues. To drop everything, run `docker compose -f deploy/local/compose.yml down -v` in your own terminal.

`bedrock-cli --help` lists every command, and `--help` after a command its options.
