#!/usr/bin/env bash
# Two-node Arteria broker failover integration test for the arteria-cdc engine.
#
# Scenario:
#   - starts a self-contained Podman Compose project (tests/integration/broker-ha-compose.yml)
#     with a two-node Arteria cluster (arteria-a, arteria-b), MongoDB replica set, Kvrocks and
#     an arteria-cdc engine publishing from MongoDB;
#   - confirms the cluster links are up and the engine is connected to its active entry node;
#   - inserts a baseline batch, then runs a continuous Mongo insert workload while killing
#     (SIGKILL) the active entry node;
#   - verifies the engine client reconnects to the surviving node, publishes/confirms new
#     events there, and advances the checkpoint in Kvrocks while the killed node is still down;
#   - restarts the killed node, waits for the cluster link to recover, and checks the topic
#     across both nodes: every seeded row is present, deduplicated by deterministic event id,
#     with no lost or spurious events.
#
# This uses a dedicated compose file rather than a deploy/compose profile, so the default
# stack is unchanged. It reuses local images (arteria:local, arteria-cdc:local, cached mongo
# and kvrocks images); it never pulls. Overrides:
#   CDC_IT_PROJECT            compose project (default: cdc-broker-ha-$$)
#   CDC_HA_PORT_BASE          base host port (default: 16680):
#                             +0/+1 a client/admin, +2/+3 b client/admin, +5 mongo, +6 kvrocks
#   CDC_HA_PORT_A/B, CDC_HA_ADMIN_A/B, CDC_HA_MONGO_PORT, CDC_HA_KV_PORT
#   CDC_HA_NET_BASE           /24 prefix for the private peer network (default 10.222.<pid%200+20>)
#   CDC_HA_A_IP / CDC_HA_B_IP default ${CDC_HA_NET_BASE}.10 / .11
#   CDC_MONGO_IMAGE           default mongo:8.2.11
#   CDC_HA_KV_IMAGE           default apache/kvrocks:2.11.0
#   CDC_HA_ARTERIA_IMAGE      default: first local arteria:local image found
#   CDC_HA_CDC_IMAGE          default: first local arteria-cdc:local image found
#   CDC_TOKEN / CDC_ADMIN_TOKEN / CDC_HA_CLUSTER_TOKEN (defaults secret/admin-secret/cluster-secret)
#   CDC_HA_KEEP=1             keep the project volumes/containers for inspection
#   ARTERIA_BIN               arteria binary for ctl/hash-token (default PATH or ../arteria/arteria)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/tests/integration/broker-ha-compose.yml"
PROJECT="${CDC_IT_PROJECT:-cdc-broker-ha-$$}"
TMP="$(mktemp -d)"
export CDC_HA_CONFIG_DIR="$TMP/config"
mkdir -p "$CDC_HA_CONFIG_DIR"
chmod 755 "$TMP" "$CDC_HA_CONFIG_DIR"

BASE_PORT="${CDC_HA_PORT_BASE:-16680}"
export CDC_HA_PORT_A="${CDC_HA_PORT_A:-$((BASE_PORT + 0))}"
export CDC_HA_ADMIN_A="${CDC_HA_ADMIN_A:-$((BASE_PORT + 1))}"
export CDC_HA_PORT_B="${CDC_HA_PORT_B:-$((BASE_PORT + 2))}"
export CDC_HA_ADMIN_B="${CDC_HA_ADMIN_B:-$((BASE_PORT + 3))}"
export CDC_HA_MONGO_PORT="${CDC_HA_MONGO_PORT:-$((BASE_PORT + 5))}"
export CDC_HA_KV_PORT="${CDC_HA_KV_PORT:-$((BASE_PORT + 6))}"
export CDC_HA_NET_BASE="${CDC_HA_NET_BASE:-10.222.$(( ($$ % 200) + 20 ))}"
export CDC_HA_A_IP="${CDC_HA_A_IP:-${CDC_HA_NET_BASE}.10}"
export CDC_HA_B_IP="${CDC_HA_B_IP:-${CDC_HA_NET_BASE}.11}"
TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
CLUSTER_TOKEN="${CDC_HA_CLUSTER_TOKEN:-cluster-secret}"
export CDC_TOKEN="$TOKEN"
export CDC_HA_CLUSTER_TOKEN="$CLUSTER_TOKEN"
export CDC_MONGO_IMAGE="${CDC_MONGO_IMAGE:-mongo:8.2.11}"
export CDC_HA_KV_IMAGE="${CDC_HA_KV_IMAGE:-apache/kvrocks:2.11.0}"
SOURCE_ID="${CDC_HA_SOURCE_ID:-ha-engine}"
export CDC_HA_SOURCE_ID="$SOURCE_ID"
export CDC_HA_CDC_IMAGE="${CDC_HA_CDC_IMAGE:-}"
export CDC_HA_ARTERIA_IMAGE="${CDC_HA_ARTERIA_IMAGE:-}"
ADMIN_A="127.0.0.1:${CDC_HA_ADMIN_A}"
ADMIN_B="127.0.0.1:${CDC_HA_ADMIN_B}"
KV_PORT="$CDC_HA_KV_PORT"
TOPIC="cdc.${SOURCE_ID}.orders"

compose() {
  podman compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

find_arteria_bin() {
  if [[ -n "${ARTERIA_BIN:-}" ]]; then return; fi
  if command -v arteria >/dev/null 2>&1; then
    ARTERIA_BIN="$(command -v arteria)"
  elif [[ -x "$ROOT/../arteria/arteria" ]]; then
    ARTERIA_BIN="$ROOT/../arteria/arteria"
  else
    fail "set ARTERIA_BIN=/path/to/arteria (or build ../arteria/arteria)"
  fi
}

image_exists() {
  local desired="$1" img
  while IFS= read -r img; do
    if [[ "$img" == "$desired" ]]; then return 0; fi
  done < <(podman images --format '{{.Repository}}:{{.Tag}}')
  return 1
}

pick_image() {
  local var="$1"
  shift
  local value="${!var:-}"
  if [[ -n "$value" ]]; then
    printf '%s' "$value"
    return
  fi
  local candidate
  for candidate in "$@"; do
    if image_exists "$candidate"; then
      printf '%s' "$candidate"
      return
    fi
  done
  fail "no local image found for $var (tried: $*); set $var explicitly"
}

resolve_images() {
  local resolved
  resolved="$(pick_image CDC_HA_ARTERIA_IMAGE \
    "docker.io/library/arteria:local" "arteria:local" "localhost/arteria:local" \
    "localhost/arteria:latest" "docker.io/library/arteria:latest")"
  export CDC_HA_ARTERIA_IMAGE="$resolved"
  resolved="$(pick_image CDC_HA_CDC_IMAGE \
    "localhost/arteria-cdc:local" "docker.io/library/arteria-cdc:local" "arteria-cdc:local")"
  export CDC_HA_CDC_IMAGE="$resolved"
  if ! image_exists "$CDC_MONGO_IMAGE"; then
    if image_exists "docker.io/library/${CDC_MONGO_IMAGE}"; then
      export CDC_MONGO_IMAGE="docker.io/library/${CDC_MONGO_IMAGE}"
    else
      fail "mongo image $CDC_MONGO_IMAGE not present locally; set CDC_MONGO_IMAGE"
    fi
  fi
  if ! image_exists "$CDC_HA_KV_IMAGE"; then
    if image_exists "docker.io/${CDC_HA_KV_IMAGE}"; then
      export CDC_HA_KV_IMAGE="docker.io/${CDC_HA_KV_IMAGE}"
    else
      fail "kvrocks image $CDC_HA_KV_IMAGE not present locally; set CDC_HA_KV_IMAGE"
    fi
  fi
}

write_node_config() {
  local id="$1" peer_sha="$2" token_sha="$3" admin_sha="$4"
  cat > "$CDC_HA_CONFIG_DIR/${id}.toml" <<EOF
listen = "0.0.0.0:5680"
admin_listen = "0.0.0.0:5681"
data_dir = "/data"
sync = "group"

[limits]
disk_free_limit = 0

[[token]]
name = "cdc-client"
sha256 = "$token_sha"
publish = ["cdc.*"]
consume = ["cdc.*"]
declare = true

[[token]]
name = "admin"
sha256 = "$admin_sha"
admin = true

[[token]]
name = "cluster"
sha256 = "$peer_sha"
peer = true

[cluster]
node = "$id"
peer_heartbeat_ms = 300
forward_timeout_ms = 2000

[[cluster.nodes]]
id = "a"
addr = "${CDC_HA_A_IP}:5680"
admin = "${CDC_HA_A_IP}:5681"

[[cluster.nodes]]
id = "b"
addr = "${CDC_HA_B_IP}:5680"
admin = "${CDC_HA_B_IP}:5681"
EOF
  chmod 644 "$CDC_HA_CONFIG_DIR/${id}.toml"
}

container_for() {
  podman ps -a --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$1" --format '{{.Names}}' | head -1
}

admin_ready() {
  local admin="$1"
  curl -fsS "http://${admin}/ready" >/dev/null 2>&1
}

admin_get() {
  local admin="$1" path="$2"
  curl -fsS -H "Authorization: Bearer ${ADMIN_TOKEN}" "http://${admin}${path}"
}

kv_cmd() {
  podman exec "$KVROCKS" redis-cli -p 6666 --raw "$@"
}

checkpoint_value() {
  kv_cmd get "cdc:v1:checkpoint:${SOURCE_ID}" 2>/dev/null || true
}

wait_until() {
  local seconds="$1"
  shift
  local deadline=$((SECONDS + seconds))
  while (( SECONDS < deadline )); do
    if "$@"; then return 0; fi
    sleep 0.2
  done
  return 1
}

links_up() {
  local admin_json
  admin_json="$(admin_get "$ADMIN_A" /api/cluster 2>/dev/null)" || return 1
  CLUSTER_JSON="$admin_json" python3 - 2>/dev/null <<'PY' || return 1
import json, os
c = json.loads(os.environ["CLUSTER_JSON"])
nodes = {n["node"]: n for n in c.get("nodes", [])}
assert "a" in nodes and "b" in nodes
assert all(n.get("up") for n in nodes.values()), nodes
PY
  admin_json="$(admin_get "$ADMIN_B" /api/cluster 2>/dev/null)" || return 1
  CLUSTER_JSON="$admin_json" python3 - 2>/dev/null <<'PY' || return 1
import json, os
c = json.loads(os.environ["CLUSTER_JSON"])
nodes = {n["node"]: n for n in c.get("nodes", [])}
assert "a" in nodes and "b" in nodes
assert all(n.get("up") for n in nodes.values()), nodes
PY
}

links_down() {
  local admin="$1" peer="$2" admin_json
  admin_json="$(admin_get "$admin" /api/cluster 2>/dev/null)" || return 1
  CLUSTER_JSON="$admin_json" PEER="$peer" python3 - 2>/dev/null <<'PY'
import json, os
c = json.loads(os.environ["CLUSTER_JSON"])
nodes = {n["node"]: n for n in c.get("nodes", [])}
assert nodes.get(os.environ["PEER"], {}).get("up") is False, nodes
PY
}

engine_client_on() {
  local admin="$1" clients
  clients="$(admin_get "$admin" /api/clients 2>/dev/null)" || return 1
  CLIENTS_JSON="$clients" ENGINE_NAME="arteria-cdc-${SOURCE_ID}" python3 - 2>/dev/null <<'PY'
import json, os
items = json.loads(os.environ["CLIENTS_JSON"])
name = os.environ["ENGINE_NAME"]
assert any(c.get("name") == name and c.get("state") == "ready" for c in items), items
PY
}

engine_client_only_on() {
  local on="$1" off="$2"
  if engine_client_on "$on" && ! engine_client_on "$off"; then return 0; fi
  return 1
}

engine_client_on_any() {
  engine_client_on "$ADMIN_A" || engine_client_on "$ADMIN_B"
}

lease_present() {
  [[ "$(kv_cmd EXISTS "cdc:v1:lease:${SOURCE_ID}" 2>/dev/null || true)" == "1" ]]
}

topic_messages() {
  local admin="$1" topics
  topics="$(admin_get "$admin" /api/topics 2>/dev/null)" || return 1
  TOPICS_JSON="$topics" TOPIC="$TOPIC" python3 - <<'PY'
import json, os
items = json.loads(os.environ["TOPICS_JSON"])
for t in items:
    if t.get("name") == os.environ["TOPIC"]:
        print(int(t.get("messages", 0)))
        break
else:
    print(0)
PY
}

topic_messages_both() {
  local a b
  a="$(topic_messages "$ADMIN_A" || echo 0)"
  b="$(topic_messages "$ADMIN_B" || echo 0)"
  echo $((a + b))
}

topic_at_least_both() {
  local minimum="$1" count
  count="$(topic_messages_both)"
  (( count >= minimum ))
}

peek_has_after() {
  local admin="$1" min_id="$2" peek
  peek="$(admin_get "$admin" "/api/peek?topic=${TOPIC}&count=500" 2>/dev/null)" || return 1
  PEEK_JSON="$peek" MIN_ID="$min_id" TOPIC="$TOPIC" python3 - 2>/dev/null <<'PY'
import json, os, re
items = json.loads(os.environ["PEEK_JSON"])
if isinstance(items, list) and items and "result" in items[0]:
    records = items[0]["result"]
else:
    records = items
min_id = int(os.environ["MIN_ID"])
found = set()
for rec in records:
    body = json.loads(rec["body"])
    m = re.search(r"\|_id=i:(\d+)$", body.get("key", ""))
    if m:
        found.add(int(m.group(1)))
assert any(i >= min_id for i in found), (min_id, sorted(found))
PY
}

cleanup_stack() {
  if [[ "${CDC_HA_KEEP:-0}" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
    rm -rf "$TMP"
  else
    echo "keeping project $PROJECT and configs in $TMP (CDC_HA_KEEP=1)"
  fi
}

cleanup() {
  if [[ -n "${MID_PID:-}" ]] && kill -0 "$MID_PID" 2>/dev/null; then
    kill "$MID_PID" 2>/dev/null || true
  fi
  cleanup_stack
}

trap cleanup EXIT

find_arteria_bin
resolve_images
echo "==> HA project=${PROJECT} arteria_image=${CDC_HA_ARTERIA_IMAGE} cdc_image=${CDC_HA_CDC_IMAGE}"
echo "    ports a=${CDC_HA_PORT_A}/${CDC_HA_ADMIN_A} b=${CDC_HA_PORT_B}/${CDC_HA_ADMIN_B} mongo=${CDC_HA_MONGO_PORT} kv=${KV_PORT}"

(
  peer_sha="$("$ARTERIA_BIN" hash-token "$CLUSTER_TOKEN")"
  token_sha="$("$ARTERIA_BIN" hash-token "$TOKEN")"
  admin_sha="$("$ARTERIA_BIN" hash-token "$ADMIN_TOKEN")"
  write_node_config a "$peer_sha" "$token_sha" "$admin_sha"
  write_node_config b "$peer_sha" "$token_sha" "$admin_sha"
)

echo "==> Starting two-node Arteria cluster, MongoDB, Kvrocks and engine"
if ! compose up -d --wait; then
  compose ps >&2 || true
  fail "compose stack did not become ready"
fi

ENGINE="$(container_for engine)"
A_CONTAINER="$(container_for arteria-a)"
B_CONTAINER="$(container_for arteria-b)"
MONGO="$(container_for mongo)"
KVROCKS="$(container_for kvrocks)"
[[ -n "$ENGINE" && -n "$A_CONTAINER" && -n "$B_CONTAINER" && -n "$MONGO" && -n "$KVROCKS" ]] \
  || fail "compose containers not found for project $PROJECT"

wait_until 30 links_up || {
  podman logs "$A_CONTAINER" 2>&1 | tail -20 >&2 || true
  podman logs "$B_CONTAINER" 2>&1 | tail -20 >&2 || true
  fail "cluster peer links did not come up"
}
echo "==> Cluster links up on both nodes"

# Wait for the engine to acquire its lease and start its Mongo change stream. The short settle
# wait lets the initial change-stream watch start before inserts.
wait_until 30 lease_present \
  || { podman logs "$ENGINE" 2>&1 | tail -20 >&2 || true; fail "engine did not acquire its lease"; }
sleep 2

# Baseline: seed five rows and wait until they are stored in the cluster. The engine client is
# lazy, so its first declare/publish is what connects it to the active entry node.
echo "==> Seeding baseline rows 1000..1004"
podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval \
  'for (let i = 1000; i < 1005; i++) { db.orders.insertOne({_id: i, phase: "pre"}); }' >/dev/null
wait_until 25 topic_at_least_both 5 \
  || { podman logs "$ENGINE" 2>&1 | tail -20 >&2 || true; fail "baseline events were not published"; }
wait_until 20 engine_client_on_any \
  || { podman logs "$ENGINE" 2>&1 | tail -20 >&2 || true; fail "engine did not connect to an entry node"; }

# Identify the active entry node for the engine client.
if engine_client_only_on "$ADMIN_A" "$ADMIN_B"; then
  ACTIVE_NAME="a"; ACTIVE_ADMIN="$ADMIN_A"; SURVIVOR_ADMIN="$ADMIN_B"
  ACTIVE_CONTAINER="$A_CONTAINER"
else
  engine_client_on "$ADMIN_B" || fail "could not identify active entry node"
  engine_client_only_on "$ADMIN_B" "$ADMIN_A" || fail "engine client was on both or neither node"
  ACTIVE_NAME="b"; ACTIVE_ADMIN="$ADMIN_B"; SURVIVOR_ADMIN="$ADMIN_A"
  ACTIVE_CONTAINER="$B_CONTAINER"
fi
echo "==> Active entry node: arteria-${ACTIVE_NAME} (admin ${ACTIVE_ADMIN})"
SURV_BEFORE="$(topic_messages "$SURVIVOR_ADMIN")"
CP_AT_KILL="$(checkpoint_value)"
[[ -n "$CP_AT_KILL" ]] || fail "checkpoint missing before failover"

# Continuous workload: 30 inserts over ~1.5 s while we kill the active entry node after at
# least one of them has been confirmed.
echo "==> Starting mid-workload inserts 1005..1034 and killing active entry node"
podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval \
  'for (let i = 1005; i < 1035; i++) { db.orders.insertOne({_id: i, phase: "mid"}); sleep(50); }' >/dev/null &
MID_PID=$!
wait_until 20 topic_at_least_both 6 \
  || { podman logs "$ENGINE" 2>&1 | tail -20 >&2 || true; fail "mid-workload inserts did not start publishing"; }

PODMAN_KILL_OUT="$(podman kill -s KILL "$ACTIVE_CONTAINER" 2>&1)"
echo "    killed ${ACTIVE_CONTAINER}: ${PODMAN_KILL_OUT}"
wait "$MID_PID"
MID_PID=""

# Meanwhile insert a post-kill batch that must land on the surviving node while the active node
# is down.
echo "==> Seeding post-kill rows 1035..1044 while active node is down"
podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval \
  'for (let i = 1035; i < 1045; i++) { db.orders.insertOne({_id: i, phase: "after"}); }' >/dev/null

wait_until 15 links_down "$SURVIVOR_ADMIN" "$ACTIVE_NAME" \
  || fail "surviving node did not notice the killed peer link"

wait_until 30 engine_client_on "$SURVIVOR_ADMIN" \
  || { podman logs "$ENGINE" 2>&1 | tail -30 >&2 || true; fail "engine client did not reconnect to surviving node"; }
wait_until 30 peek_has_after "$SURVIVOR_ADMIN" 1035 \
  || { podman logs "$ENGINE" 2>&1 | tail -30 >&2 || true; fail "post-kill events were not stored on surviving node"; }

# Insert one final row and require a checkpoint advance after its publish/confirm on the
# survivor. Wait briefly so the checkpoint reflects all earlier work before sampling it.
echo "==> Seeding final row 2000 while active node is still down"
sleep 1
CP_BEFORE_FINAL="$(checkpoint_value)"
podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval \
  'db.orders.insertOne({_id: 2000, phase: "final"});' >/dev/null
wait_until 30 peek_has_after "$SURVIVOR_ADMIN" 2000 \
  || { podman logs "$ENGINE" 2>&1 | tail -30 >&2 || true; fail "final event was not stored on surviving node"; }
checkpoint_advanced() {
  local current
  current="$(checkpoint_value)"
  [[ -n "$current" && "$current" != "$CP_BEFORE_FINAL" && "$current" != "$CP_AT_KILL" ]]
}
wait_until 20 checkpoint_advanced \
  || fail "checkpoint did not advance after failover publish"
CP_AFTER_FAILOVER="$(checkpoint_value)"
[[ "$CP_AFTER_FAILOVER" != "$CP_AT_KILL" ]] || fail "checkpoint unchanged after failover"
echo "    engine reconnected to survivor and checkpoint advanced"

# Restart the killed node and wait for the link/topology to recover, then inspect both nodes.
echo "==> Restarting killed node and waiting for cluster links"
podman start "$ACTIVE_CONTAINER" >/dev/null
wait_until 30 admin_ready "$ACTIVE_ADMIN" || fail "restarted node did not become ready"
wait_until 30 links_up || fail "cluster links did not recover after restart"

engine_client_on "$SURVIVOR_ADMIN" || fail "engine client is no longer on the surviving node"

# Collect the topic from both nodes and verify every seeded row is present exactly once after
# event-id dedup (at-least-once duplicates from a pre-confirm failover are allowed, but must
# carry the same deterministic event id and key).
echo "==> Verifying no lost or duplicate events across both nodes"
"$ARTERIA_BIN" ctl --admin "$ADMIN_A,$ADMIN_B" --token "$ADMIN_TOKEN" \
  peek "$TOPIC" --count 500 > "$TMP/peek.json"
"$ARTERIA_BIN" ctl --admin "$ADMIN_A,$ADMIN_B" --token "$ADMIN_TOKEN" \
  topics > "$TMP/topics.json"

PEEK_JSON="$TMP/peek.json" TOPICS_JSON="$TMP/topics.json" SOURCE_ID="$SOURCE_ID" TOPIC="$TOPIC" python3 - <<'PY'
import json, os, re
raw = json.load(open(os.environ["PEEK_JSON"]))
if isinstance(raw, list) and raw and isinstance(raw[0], dict) and "result" in raw[0]:
    records = []
    for entry in raw:
        records.extend(entry.get("result", []))
else:
    records = raw
source = os.environ["SOURCE_ID"]
expected_ids = set(range(1000, 1005)) | set(range(1005, 1035)) | set(range(1035, 1045)) | {2000}
by_event = {}
by_key = {}
raw_keys = []
for rec in records:
    body = json.loads(rec["body"])
    assert body["source"] == source, body
    assert body["table"] == "orders", body
    ev = body["event_id"]
    key = body["key"]
    m = re.search(r"\|_id=i:(\d+)$", key)
    assert m, key
    doc_id = int(m.group(1))
    raw_keys.append((doc_id, ev))
    prev = by_event.get(ev)
    if prev is not None:
        assert prev == body, ("conflicting duplicate event", prev, body)
    else:
        by_event[ev] = body
    prev_key = by_key.get(key)
    if prev_key is not None:
        assert prev_key == ev, ("conflicting duplicate key", key, prev_key, ev)
    else:
        by_key[key] = ev

dedup_ids = set()
for body in by_event.values():
    m = re.search(r"\|_id=i:(\d+)$", body["key"])
    dedup_ids.add(int(m.group(1)))
missing = expected_ids - dedup_ids
extra = dedup_ids - expected_ids
assert not missing, ("missing events", sorted(missing))
assert not extra, ("unexpected events", sorted(extra))
assert len(by_event) == len(expected_ids), len(by_event)
assert len(by_key) == len(expected_ids), len(by_key)
duplicates = len(records) - len(by_event)
print(f"HA topic verified: raw={len(records)} dedup={len(by_event)} duplicates={duplicates} ids={len(dedup_ids)}")
PY

echo "==> Broker HA failover test passed (project $PROJECT)"
