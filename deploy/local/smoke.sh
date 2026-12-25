#!/bin/bash
# The write API, KV, D1, assets through the CDN, a Worker, a queue consumer and a workflow, inside the container:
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
echo "D1: database $uuid answered a query"

# A GET (or with more curl arguments, any request) on the deployment at {worker}.localhost.
site() {
  local host=$1 path=$2
  shift 2
  curl -sS --fail-with-body -m 60 -H "host: $host.localhost" "$@" "http://127.0.0.1:8080$path"
}
field() { sed -n "s/.*\"$1\":\"\{0,1\}\([^\",}]*\).*/\1/p"; }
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
bedrock-deploy smoke-site --assets "$work/assets" >/dev/null
expect "<h1>smoke $$</h1>" site smoke-site /
site smoke-site /blob.bin -o "$work/blob.bin"
cmp "$work/assets/blob.bin" "$work/blob.bin"
echo "CDN: a page and a 3 MB asset served through the Gateway"

# The queue's consumer copies each message into KV, where the Worker's fetch handler reads it back.
cat >"$work/worker.js" <<'JS'
import { WorkflowEntrypoint } from "cloudflare:workers";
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
bedrock-deploy smoke-app --worker "$work/worker.js" --kv "KV=$seen" --queue "Q=$queue" --workflow WF=Flow >/dev/null
expect sent site smoke-app "/send?v=m$$"
echo "Worker: ran in workerd"
expect "consumed m$$" site smoke-app "/?v=m$$"
echo "Queues: the consumer received the message"

instances=http://127.0.0.1:8080/client/v4/accounts/local/workflows/smoke-app-Flow/instances
created=$(retry d1 -d '{"params":{"n":20}}' "$instances")
instance=$(field id <<<"$created")
status() { d1 "$instances/$instance" | field status; }
expect complete status
grep -q '"output":41' <<<"$(d1 "$instances/$instance")"
echo "Workflows: instance $instance ran its steps and a sleep"
