#!/bin/bash
# Starts every Bedrock service on loopback in one container, laid out as tests/crash does: three cell relays (membership
# needs a majority) fed by the API, three volume hosts (three replicas), one of everything else. Exits when any process
# does, so the container's restart policy applies.
set -euo pipefail

S3=${S3_ENDPOINT:-http://s3:8333}
BUCKET=bedrock
TOKEN=bedrock-local-token
# Changes the write API's Raft members, which the write token must not. Another at every start; bedrock-cli's config has it.
CONTROL_TOKEN=$(openssl rand -hex 32)
CELL=eu-1a
TLS=/data/tls
OPENBAO=/data/openbao
CONF=/tmp/bedrock
mkdir -p "$TLS" "$CONF" "$OPENBAO/data" /tmp/bw
chmod 700 /tmp/bw "$OPENBAO"
# Non-empty once the records below are written, for the HEALTHCHECK; emptied here as /tmp outlives a restart.
: >"$CONF/seeded"

# name service listen admin
NODES=(
  "api api 7000 7001"
  "relay-1 relay 7300 7301"
  "relay-2 relay 7310 7311"
  "relay-3 relay 7320 7321"
  "quicksilver quicksilver 7400 7401"
  "cdn cdn 7200 7201"
  "kv kv 7100 7101"
  "volume-1 volume 7500 7501"
  "volume-2 volume 7510 7511"
  "volume-3 volume 7520 7521"
  "gateway gateway 7600 7601"
  "compute compute 7700 7701"
)
RELAYS='["127.0.0.1:7300", "127.0.0.1:7310", "127.0.0.1:7320"]'

# One CA and one certificate per process (docs/deployment/security.md), kept with the data they identify.
ec=(-newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650)
if [ ! -f "$TLS/ca.crt" ]; then
  openssl req -x509 "${ec[@]}" -subj /CN=bedrock-local -keyout "$TLS/ca.key" -out "$TLS/ca.crt" 2>/dev/null
fi
# `cli` is no process: bedrock-cli reads routing tables, records and volume slots as a `compute` member may.
for node in "${NODES[@]}" "cli compute" "openbao openbao"; do
  read -r name service _ _ <<<"$node"
  [ -f "$TLS/$name.crt" ] && continue
  openssl req -x509 "${ec[@]}" -CA "$TLS/ca.crt" -CAkey "$TLS/ca.key" -subj "/CN=$name" \
    -addext "subjectAltName=URI:bedrock://$service/$CELL/$name,IP:127.0.0.1,DNS:localhost" \
    -addext "extendedKeyUsage=serverAuth,clientAuth" -addext "basicConstraints=critical,CA:FALSE" \
    -keyout "$TLS/$name.key" -out "$TLS/$name.crt" 2>/dev/null
done

s3_table() {
  printf '[s3]\nendpoint = "%s"\nbucket = "%s"\naccess_key_id = "local"\nsecret_access_key = "local"\n' "$S3" "$BUCKET"
}

crypto_table() {
  printf '[crypto.openbao.eu]\naddr = "https://127.0.0.1:8200"\nmount = "transit"\ntoken_file = "%s/token"\ntls_ca_file = "%s/ca.crt"\n' "$OPENBAO" "$TLS"
}

# The keys of one process's config that differ by service: top-level keys first, then tables.
specific() {
  local name=$1 service=$2 listen=$3
  local member="roles = [\"l2\"]
relays = $RELAYS
api = \"127.0.0.1:7002\""
  case $service in
    api)
      printf 'write_listen = "0.0.0.0:7002"\nwrite_token = "%s"\ncontrol_token = "%s"\nrelays = %s\n' "$TOKEN" "$CONTROL_TOKEN" "$RELAYS"
      s3_table
      crypto_table
      ;;
    relay)
      local peers
      peers=$(printf '"127.0.0.1:%s", ' 7300 7310 7320 | sed "s/\"127.0.0.1:$listen\", //; s/, $//")
      printf 'tier = "cell"\nupstreams = ["127.0.0.1:7000"]\nreplay_peers = [%s]\nwrite_token = "%s"\n' "$peers" "$TOKEN"
      printf '[membership]\nbootstrap = true\ngrace_ms = 5000\n[membership.voter_ids]\n'
      printf '"127.0.0.1:7300" = "relay-1"\n"127.0.0.1:7310" = "relay-2"\n"127.0.0.1:7320" = "relay-3"\n'
      ;;
    quicksilver)
      printf '%s\ndatasets = ["quicksilver"]\n' "$member"
      ;;
    cdn)
      printf '%s\ndatasets = ["cdn"]\ncache_mb = 256\n' "$member"
      s3_table
      ;;
    kv)
      printf '%s\ndatasets = []\nmanage_listen = "0.0.0.0:7103"\nwrite_token = "%s"\n' "$member" "$TOKEN"
      ;;
    volume)
      printf '%s\ndatasets = []\ncache_mb = 64\n' "$member"
      s3_table
      ;;
    gateway)
      printf 'relays = %s\npublic_listen = "0.0.0.0:8080"\ndeployments_domain = "localhost"\n' "$RELAYS"
      printf 'api_host = "api.localhost"\napi = ["127.0.0.1:7002"]\nwrite_token = "%s"\n' "$TOKEN"
      ;;
    compute)
      printf 'relays = %s\n[workerd]\nbinary = "/usr/local/bin/workerd"\ndir = "/tmp/bw"\n' "$RELAYS"
      crypto_table
      ;;
  esac
}

config() {
  local name=$1 service=$2 listen=$3 admin=$4
  cat <<TOML
node_id = "$name"
listen = "127.0.0.1:$listen"
advertise = "127.0.0.1:$listen"
admin_listen = "127.0.0.1:$admin"
data_dir = "/data/$name"
$(specific "$name" "$service" "$listen")
[location]
region = "eu"
dc = "arn1"
cell = "$CELL"
[tls]
cert = "$TLS/$name.crt"
key = "$TLS/$name.key"
ca = "$TLS/ca.crt"
TOML
}

cat >/data/cli.toml <<TOML
node_id = "cli"
host = "localhost"
relays = $RELAYS
api = ["127.0.0.1:7002"]
write_token = "$TOKEN"
control_token = "$CONTROL_TOKEN"
kv = "127.0.0.1:7103"
gateway = "http://127.0.0.1:8080"
api_host = "api.localhost"
deployments_url = "http://*.localhost:8080"
api_key = "bdrk_bedrockLocalDevKey000000000000002BEtwj"
tenant = "local"
[location]
region = "eu"
dc = "arn1"
cell = "$CELL"
[tls]
cert = "$TLS/cli.crt"
key = "$TLS/cli.key"
ca = "$TLS/ca.crt"
$(s3_table)
[nodes]
$(for node in "${NODES[@]}"; do read -r name _ _ admin <<<"$node"; echo "$name = \"127.0.0.1:$admin\""; done)
TOML

# SlateDB needs the bucket; creating an existing one is fine.
until code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT "$S3/$BUCKET") && [[ $code == 200 || $code == 409 ]]; do
  echo "waiting for S3 at $S3"
  sleep 1
done

trap 'kill $(jobs -p) 2>/dev/null; wait; exit 0' TERM INT
# Local OpenBao Transit server backing mandatory per-tenant envelope encryption.
cat >"$CONF/openbao.hcl" <<HCL
disable_mlock = true
storage "file" {
  path = "$OPENBAO/data"
}
listener "tcp" {
  address       = "127.0.0.1:8200"
  tls_cert_file = "$TLS/openbao.crt"
  tls_key_file  = "$TLS/openbao.key"
}
HCL
NO_COLOR=1 bao server -config="$CONF/openbao.hcl" > >(sed -u "s/^/[openbao] /") 2>&1 &
BAO_PID=$!
export BAO_ADDR="https://127.0.0.1:8200"
export BAO_CACERT="$TLS/ca.crt"
until code=$(curl -s -o /dev/null -w '%{http_code}' --cacert "$TLS/ca.crt" "$BAO_ADDR/v1/sys/health") \
  && [[ $code == 200 || $code == 501 || $code == 503 ]]; do
  kill -0 "$BAO_PID" 2>/dev/null || { echo "OpenBao exited during startup" >&2; exit 1; }
  sleep 0.5
done
# OpenBao shows its keys only once, so they go straight to disk. A crash before they are written still loses them.
if [ "$code" = 501 ]; then
  (umask 077; NO_COLOR=1 bao operator init -key-shares=1 -key-threshold=1 >"$OPENBAO/init")
fi
unseal=$(sed -n 's/^Unseal Key 1: *//p' "$OPENBAO/init" || true)
token=$(sed -n 's/^Initial Root Token: *//p' "$OPENBAO/init" || true)
if [ -z "$unseal" ] || [ -z "$token" ]; then
  echo "OpenBao is initialized but $OPENBAO/init lacks its unseal key or root token, so its data is lost." >&2
  echo "Reset the local stack: docker compose -f deploy/local/compose.yml down -v" >&2
  exit 1
fi
(umask 077; printf '%s\n' "$token" >"$OPENBAO/token")
if [ "$code" != 200 ]; then
  NO_COLOR=1 bao operator unseal "$unseal" >/dev/null
fi
export BAO_TOKEN=$token
if ! NO_COLOR=1 bao secrets list | grep '^transit/' >/dev/null; then
  NO_COLOR=1 bao secrets enable -path=transit transit >/dev/null
fi
NO_COLOR=1 bao read transit/keys/bedrock-kek >/dev/null 2>&1 \
  || NO_COLOR=1 bao write -f transit/keys/bedrock-kek >/dev/null
unset BAO_TOKEN

for node in "${NODES[@]}"; do
  read -r name service listen admin <<<"$node"
  config "$name" "$service" "$listen" "$admin" >"$CONF/$name.toml"
  mkdir -p "/data/$name"
  BEDROCK_CONFIG="$CONF/$name.toml" NO_COLOR=1 RUST_LOG=${RUST_LOG:-info} \
    "bedrock-$service" > >(sed -u "s/^/[$name] /") 2>&1 &
done

running() { [ "$(jobs -pr | wc -l)" = $((${#NODES[@]} + 1)) ]; }

# What an operator writes once, as protobuf records:
# - the region's topology, which actors (KV, D1, queues, cron, volume) need: format 1, region eu, version 1, one DC
#   arn1 holding cell eu-1a (`bedrock.actors.Topology`);
# - an API key of tenant `local` for the Gateway's D1, Queues and Workflows APIs (`bedrock_lib::auth::ApiKey`, stored
#   under the key's SHA-256). The key is fixed and for local testing only:
#   bdrk_bedrockLocalDevKey000000000000002BEtwj
# seed path file
seed() {
  until curl -fsS -m 10 -o /dev/null --cacert "$TLS/ca.crt" -X PUT --data-binary @"$CONF/$2" \
    -H "authorization: Bearer $TOKEN" -H "idempotency-key: $2" "https://127.0.0.1:7002/v1/$1" 2>/dev/null; do
    running || return 0
    sleep 1
  done
}
printf '\x08\x01\x12\x02eu\x18\x01\x22\x0d\x0a\x04arn1\x12\x05%s' "$CELL" >"$CONF/topology"
printf '\x0a\x05local\x12\x07d1:read\x12\x08d1:write\x12\x0bqueues:read\x12\x0cqueues:write\x12\x0eworkflows:read\x12\x0fworkflows:write\x12\x0dworkers:write' >"$CONF/api-key"
seed quicksilver/infrastructure/topology/region/eu topology
seed auth/keys/e6ccf1fd99077910012c438b93d9d75553aab4c4fc9f1e249995452adbb0a692 api-key
until curl -fsS -m 10 -o /dev/null --cacert "$TLS/ca.crt" -X POST \
  -H "authorization: Bearer $CONTROL_TOKEN" -H 'content-type: application/json' \
  -d '{"kek_ref":"openbao://eu/transit/bedrock-kek"}' \
  "https://127.0.0.1:7002/control/tenants/local/keys/eu" 2>/dev/null; do
  running || break
  sleep 1
done
if running; then echo ok >"$CONF/seeded"; fi

status=0
if running; then wait -n || status=$?; fi
echo "a Bedrock process exited with status $status; stopping the rest" >&2
kill $(jobs -p) 2>/dev/null || true
wait
exit 1
