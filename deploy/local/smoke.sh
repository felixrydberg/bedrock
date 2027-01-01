#!/bin/bash
# The write API, KV, D1, assets through the CDN, a Worker, a queue consumer, a workflow, and what bedrock-cli shows and
# changes of them, inside the container:
#   docker compose -f deploy/local/compose.yml exec bedrock bedrock-smoke
set -euo pipefail

req() { curl -sS --fail-with-body --cacert /data/tls/ca.crt -H 'authorization: Bearer bedrock-local-token' -m 30 "$@"; }
# A cold namespace actor or a table still moving answers with an error for a moment.
retry() {
  local out
  for _ in $(seq 30); do
    out=$("$@" 2>&1) && {
      printf '%s' "$out"
      return
    }
    sleep 1
  done
  echo "$out" >&2
  return 1
}

seq=$(retry req -X PUT -H "idempotency-key: smoke-$$-$RANDOM" --data-binary v1 \
  https://127.0.0.1:7002/v1/quicksilver/infrastructure/smoke)
echo "write API: committed revision $seq"

kv=https://127.0.0.1:7103/client/v4/accounts/local/storage/kv/namespaces
created=$(retry req -H 'content-type: application/json' -d "{\"title\":\"smoke-$$-$RANDOM\"}" "$kv")
id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' <<<"$created")
retry req -X PUT --data-binary hello "$kv/$id/values/greeting" >/dev/null
got=$(retry req "$kv/$id/values/greeting")
[ "$got" = hello ] || {
  echo "KV: read '$got', want 'hello'" >&2
  exit 1
}
echo "KV: namespace $id stored and returned a value"

# D1 through the Gateway, with the API key start.sh writes.
d1() {
  curl -sS --fail-with-body -m 60 -H 'host: api.localhost' -H 'authorization: Bearer bdrk_bedrockLocalDevKey000000000000002BEtwj' \
    -H 'content-type: application/json' "$@"
}
db=http://127.0.0.1:8080/client/v4/accounts/local/d1/database
created=$(retry d1 -d "{\"name\":\"smoke-$$-$RANDOM\"}" "$db")
uuid=$(sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p' <<<"$created")
rows=$(retry d1 -d '{"sql":"SELECT 41 + 1 AS n"}' "$db/$uuid/query")
grep -q '"n":42' <<<"$rows" || {
  echo "D1: unexpected answer $rows" >&2
  exit 1
}
retry d1 -d '{"sql":"CREATE TABLE IF NOT EXISTS t (n)"}' "$db/$uuid/query" >/dev/null
echo "D1: database $uuid answered a query"

# A GET (or with more curl arguments, any request) on the deployment at {worker}.localhost.
site() {
  local host=$1 path=$2
  shift 2
  curl -sS --fail-with-body -m 60 -H "host: $host.localhost" "$@" "http://127.0.0.1:8080$path"
}
field() { sed -n "s/.*\"$1\":\"\{0,1\}\([^\",}]*\).*/\1/p"; }
# A string or number field of bedrock-cli's output, the first of that name.
json() { sed -n "s/^ *\"$1\": \"\{0,1\}\([^\",]*\)\"\{0,1\},\{0,1\}$/\1/p" | head -n 1; }
# Waits until the command prints the first argument.
expect() {
  local want=$1 got
  shift
  for _ in $(seq 90); do
    got=$("$@" 2>&1) && [ "$got" = "$want" ] && return
    sleep 1
  done
  echo "want '$want', got '$got'" >&2
  return 1
}

work=$(mktemp -d)
mkdir "$work/assets"
echo "<h1>smoke $$</h1>" >"$work/assets/index.html"
head -c 3000000 /dev/urandom >"$work/assets/blob.bin"
bedrock-cli worker deploy smoke-site --assets "$work/assets" >"$work/first"
expect "<h1>smoke $$</h1>" site smoke-site /
site smoke-site /blob.bin -o "$work/blob.bin"
cmp "$work/assets/blob.bin" "$work/blob.bin"
echo "CDN: a page and a 3 MB asset served through the Gateway"

# The queue's consumer copies each message into KV, where the Worker's fetch handler reads it back.
cat >"$work/worker.js" <<'JS'
import { DurableObject, WorkflowEntrypoint } from "cloudflare:workers";
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const v = url.searchParams.get("v");
    if (url.pathname === "/send") {
      await env.Q.send(v);
      return new Response("sent");
    }
    return new Response((await env.KV.get(v)) ?? "");
  },
  async queue(batch, env) {
    for (const message of batch.messages) await env.KV.put(message.body, "consumed " + message.body);
  },
};
export class Counter extends DurableObject {
  async fetch() {
    const n = ((await this.ctx.storage.get("n")) ?? 0) + 1;
    await this.ctx.storage.put("n", n);
    return new Response(String(n));
  }
}
export class Flow extends WorkflowEntrypoint {
  async run(event, step) {
    const doubled = await step.do("double", async () => event.payload.n * 2);
    await step.sleep("nap", "2 seconds");
    return await step.do("add", async () => doubled + 1);
  }
}
JS
queues=http://127.0.0.1:8080/client/v4/accounts/local/queues
created=$(retry d1 -d "{\"queue_name\":\"smoke-$$-$RANDOM\",\"consumer\":{\"script_name\":\"smoke-app\"}}" "$queues")
queue=$(field queue_id <<<"$created")
created=$(retry req -H 'content-type: application/json' -d "{\"title\":\"queue-$$-$RANDOM\"}" "$kv")
seen=$(field id <<<"$created")
deployed=$(bedrock-cli worker deploy smoke-app --script "$work/worker.js" --kv "KV=$seen" --queue "Q=$queue" \
  --workflow WF=Flow --durable-object COUNTER=Counter)
flow=$(json Flow <<<"$deployed")
counter=$(json Counter <<<"$deployed")
expect sent site smoke-app "/send?v=m$$"
echo "Worker: ran in workerd"
expect "consumed m$$" site smoke-app "/?v=m$$"
echo "Queues: the consumer received the message"

instances=http://127.0.0.1:8080/client/v4/accounts/local/workflows/$flow/instances
created=$(retry d1 -d '{"params":{"n":20}}' "$instances")
instance=$(field id <<<"$created")
status() { d1 "$instances/$instance" | field status; }
expect complete status
grep -q '"output":41' <<<"$(d1 "$instances/$instance")"
echo "Workflows: instance $instance ran its steps and a sleep"

# The CLI: every resource created, read, changed and deleted, each change seen by the services themselves.
cli() { bedrock-cli "$@"; }
refused() {
  if cli "$@" >/dev/null 2>&1; then
    echo "bedrock-cli $* succeeded, and must not" >&2
    return 1
  fi
}
has() {
  local want=$1 got
  shift
  got=$("$@")
  grep -qF -- "$want" <<<"$got" || {
    echo "no $want from: $*" >&2
    echo "$got" >&2
    return 1
  }
}

retry cli status >/dev/null
has '"node_id": "volume-1"' cli routes volume
has bedrock_ cli admin gateway /metrics --grep bedrock_
cli raft >/dev/null
control() { req -o /dev/null https://127.0.0.1:7002/control/raft 2>/dev/null; }
if control; then
  echo "the write token opens the Raft control API" >&2
  exit 1
fi
echo "CLI: every process and member is healthy"

has '"infrastructure"' cli record list quicksilver
has '"revision": 0' cli record list auth "smoke-$$"
cli record put quicksilver infrastructure "smoke-$$" --data v2 >/dev/null
has '"value": "v2"' retry cli record get quicksilver infrastructure "smoke-$$"
cli record delete quicksilver infrastructure "smoke-$$" >/dev/null
gone() { ! cli record get quicksilver infrastructure "smoke-$$" >/dev/null; }
retry gone
echo "CLI: a Quicksilver record written, read and deleted"

tenant=smoke-$$-$RANDOM
key=$(cli tenant create "$tenant" | json api_key)
refused tenant create "$tenant"
as_tenant() { cli --tenant "$tenant" api "$@" --key "$key"; }
db=$(retry as_tenant POST d1/database --data '{"name":"db"}' | json uuid)
refused tenant delete "$tenant"
has "d1/$db" cli tenant get "$tenant"
cli key update "$key" --revoked true >/dev/null
denied() { ! as_tenant GET d1/database >/dev/null 2>&1; }
retry denied
cli key update "$key" --revoked false >/dev/null
retry as_tenant DELETE "d1/database/$db" >/dev/null
retry cli tenant delete "$tenant" >/dev/null
retry denied
refused tenant get "$tenant"
extra=$(cli key create --permission d1:read | json id)
retry cli key get "$extra" >/dev/null
refused --tenant "$tenant" key update "$extra" --revoked true
refused --tenant "$tenant" key delete "$extra"
cli key delete "$extra" >/dev/null
retry refused key get "$extra"
echo "CLI: a tenant and its key created, revoked, restored and deleted"

# Of this run, as one that failed before the delete below leaves its count.
object=smoke-$$-$RANDOM
expect 1 cli actor invoke "$counter" --name "$object"
expect 2 cli actor invoke "$counter" --name "$object"
has '"holder": {' cli actor get "$counter" --name "$object"
has '"key"' cli actor scan "$counter" --name "$object"
cli actor export "$counter" --name "$object" "$work/counter.sqlite" >/dev/null
[ "$(head -c 15 "$work/counter.sqlite")" = "SQLite format 3" ]
has '"committed"' cli actor get d1 --id "$uuid"
# One transaction frees pages that SQLite then never writes.
retry d1 -d '{"sql":"CREATE TABLE big (b); INSERT INTO big VALUES (zeroblob(100000)); DROP TABLE big"}' \
  "http://127.0.0.1:8080/client/v4/accounts/local/d1/database/$uuid/query" >/dev/null
cli actor export d1 --id "$uuid" "$work/d1.sqlite" >/dev/null
refused actor export d1 --id "$uuid" /dev/null
refused --tenant "$tenant" actor export d1 --id "$uuid" "$work/d1.sqlite"
has '"committed"' cli actor get "$seen"
has '"key"' cli actor scan d1 --id "$uuid"
cli actor delete "$counter" >/dev/null
retry refused actor get "$counter" --name "$object"
unused=$(cli actor create smoke-app Unused | json namespace)
retry cli actor delete "$unused" >/dev/null
echo "CLI: a Durable Object called, inspected and deleted"

first=$(json deployment <"$work/first")
echo "<h1>second $$</h1>" >"$work/assets/index.html"
second=$(cli worker deploy smoke-site --assets "$work/assets" | json deployment)
expect "<h1>second $$</h1>" site smoke-site /
has '"index.html"' retry cli deployment get "$second"
hash=$(sha256sum "$work/assets/blob.bin" | cut -d ' ' -f 1)
has "$hash" cli cdn list smoke-site
cli cdn get "$hash" | cmp - "$work/assets/blob.bin"
refused --tenant "$tenant" worker deploy smoke-site "$first"
refused --tenant "$tenant" worker delete smoke-site
# The name is taken, so another tenant's Worker gets an address of its own, and keeps it.
cli --tenant "$tenant" worker deploy smoke-site --assets "$work/assets" >"$work/theirs"
theirs=$(json worker <"$work/theirs")
[[ $theirs == smoke-site-?????? ]]
[ "$(json url <"$work/theirs")" = "http://$theirs.localhost:8080" ]
expect "<h1>second $$</h1>" site "$theirs" /
has "\"worker\": \"$theirs\"" cli --tenant "$tenant" worker deploy smoke-site --assets "$work/assets"
has "\"worker\": \"$theirs\"" cli --tenant "$tenant" deployment list smoke-site
has "\"worker\": \"$theirs\"" cli --tenant "$tenant" cdn list smoke-site
cli --tenant "$tenant" actor create smoke-site Unused >"$work/unused"
has "\"worker\": \"$theirs\"" cat "$work/unused"
cli record delete quicksilver infrastructure "actor_ns/$(json namespace <"$work/unused")" >/dev/null
# Only with `--tenant` is another tenant's Worker deleted.
refused worker delete "$theirs"
cli --tenant "$tenant" worker delete smoke-site >/dev/null
refused --tenant "$tenant" worker delete smoke-site
has "\"active\": \"$second\"" cli worker get smoke-site
cli worker deploy smoke-site "$first" >/dev/null
expect "<h1>smoke $$</h1>" site smoke-site /
refused deployment delete "$first"
cli deployment delete "$second" >/dev/null
has '"state": "deleted"' cli deployment get "$second"
# Repeats after a failure: of a delete, and of a deploy by its ID.
cli deployment delete "$second" >/dev/null
again=$(cli worker deploy smoke-site --assets "$work/assets" --upload-only | json deployment)
cli worker deploy smoke-site --assets "$work/assets" --upload-only --id "$again" >/dev/null
has "\"active\": \"$first\"" cli worker get smoke-site
cli worker route smoke-site "smoke-$$.example" >/dev/null
refused worker route smoke-nobody "nobody-$$.example"
routed() { curl -sS --fail-with-body -m 60 -H "host: smoke-$$.example" http://127.0.0.1:8080/; }
expect "<h1>smoke $$</h1>" routed
refused --tenant "$tenant" worker unroute smoke-site "smoke-$$.example"
cli worker route smoke-site "gone-$$.example" >/dev/null
cli worker unroute smoke-site "gone-$$.example" >/dev/null
cli worker delete smoke-site >/dev/null
unserved() { ! routed >/dev/null 2>&1; }
retry unserved
refused worker get smoke-site
# What an interrupted delete leaves: files of a deployment marked deleted, and hostnames without a deployment.
cli record put cdn deployments "ref/$hash/$first" --data '' >/dev/null
cli record put quicksilver deployments "host/left-$$.example" --data smoke-left >/dev/null
retry has "$first" cli cdn list smoke-site
retry has "left-$$.example" cli worker get smoke-left
retry cli worker delete smoke-site >/dev/null
released() {
  local files
  files=$(cli cdn list smoke-site) && ! grep -qF -- "$first" <<<"$files"
}
retry released
refused worker deploy smoke-left --assets "$work/assets"
cli worker delete smoke-left >/dev/null
retry cli worker deploy smoke-left --assets "$work/assets" >/dev/null
cli worker delete smoke-left >/dev/null
folder=$work/folder title=smoke-folder-$$-$RANDOM
mkdir "$folder"
echo "export default { fetch: () => new Response('folder') }" >"$folder/worker.js"
cat >"$folder/wrangler.jsonc" <<JSON
{
  "name": "smoke-folder", // as in a Cloudflare project
  "main": "worker.js",
  "preview_urls": true,
  "kv_namespaces": [{ "binding": "KV", "id": "$title" }],
  "queues": { "consumers": [{ "queue": "$title", "max_retries": 7 }] },
}
JSON
has "kv $title" cli deploy "$folder"
has '"created": []' cli deploy "$folder"
# Repeating a finished deploy does not bring it back over a later one.
cli deploy "$folder" >"$work/earlier"
earlier=$(json deployment <"$work/earlier")
cli deploy "$folder" --id "$earlier" >/dev/null
cli deploy "$folder" >/dev/null
refused deploy "$folder" --id "$earlier"
expect folder site smoke-folder /
# Open by its ID while the active deployment has `preview_urls`.
[ "$(json preview_url <"$work/earlier")" = "http://$earlier.localhost:8080" ]
expect folder site "$earlier" /
has '"preview_url": "http://' cli worker deploy smoke-folder --assets "$work/assets" --upload-only
sed -i 's/"preview_urls": true/"preview_urls": false/' "$folder/wrangler.jsonc"
has '"preview_url": null' cli deploy "$folder"
closed() { ! site "$earlier" / >/dev/null 2>&1; }
retry closed
has '"max_retries": 7' cli record list quicksilver infrastructure queue/
# One that cannot start replaces nothing.
echo 'throw new Error("boom at startup"); export default {}' >"$folder/worker.js"
out=$(cli deploy "$folder" 2>&1) && exit 1
grep -qF 'boom at startup' <<<"$out"
expect folder site smoke-folder /
cli worker delete smoke-folder >/dev/null
echo 'import x from "./x.txt"; export default {}' >"$folder/worker.js"
refused deploy "$folder"
echo "CLI: a Worker deployed again, rolled back, routed and deleted, and one deployed from a folder"
