#!/bin/bash
# One write through the write API, one KV round trip and one D1 query, inside the container:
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
