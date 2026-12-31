#!/usr/bin/env bash
# Live embedded-KV + blobd integration test for arteria-cdc (testing-plan T13 embedded path).
#
# Runs a one-off engine snapshot and a one-off live poll against a minimal compose stack
# (MongoDB + Arteria; no Kvrocks) with ARTERIA_CDC_KV_KIND=embedded and an isolated host state
# directory, so checkpoints, snapshot state and all blobs live in the embedded pkg/kv directory.
# It verifies:
#   - ref and chunked ref envelopes are produced;
#   - `arteria-cdc status` reads the checkpoint from the embedded state dir and the lease is gone;
#   - `arteria-cdc blobd` serves every produced root/chunk key over HTTP GET /blob/<key> with
#     exact header/chunk/zstd/SHA-256 integrity and 404 for a missing key;
#   - the gated .NET EventIdIntegrationTests test consumes the engine messages via the real
#     broker and verifies delivery Id.Hi/Lo equals the first/last 8 big-endian event_id bytes.
#
# Standalone by default (unique project/ports, cached local images only). Reuse an existing
# deploy/compose stack with CDC_EMBEDDED_USE_EXISTING=1 and matching CDC_IT_PROJECT/ports.
# Overrides:
#   CDC_IT_PROJECT              compose project (default cdc-embedded-blobd-$$)
#   CDC_EMBEDDED_USE_EXISTING   1 reuses an existing project (does not tear it down)
#   CDC_EMBEDDED_KEEP           1 keeps containers/volumes/state for inspection
#   CDC_ARTERIA_PORT            default 15780
#   CDC_ARTERIA_ADMIN_PORT      default 15781
#   CDC_MONGO_PORT              default 17037
#   CDC_EMBEDDED_BLOBD_PORT     host port for blobd, default 15790
#   CDC_ENGINE_IMAGE            default first local arteria-cdc:local image
#   CDC_TOKEN / CDC_ADMIN_TOKEN default secret / admin-secret
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/deploy/compose/docker-compose.yml"
PROJECT="${CDC_IT_PROJECT:-cdc-embedded-blobd-$$}"
USE_EXISTING="${CDC_EMBEDDED_USE_EXISTING:-0}"
KEEP="${CDC_EMBEDDED_KEEP:-0}"

export CDC_ARTERIA_PORT="${CDC_ARTERIA_PORT:-15780}"
export CDC_ARTERIA_ADMIN_PORT="${CDC_ARTERIA_ADMIN_PORT:-15781}"
export CDC_MONGO_PORT="${CDC_MONGO_PORT:-17037}"
export CDC_MONGO_IMAGE="${CDC_MONGO_IMAGE:-mongo:8.2.11}"
export CDC_MINIO_IMAGE="${CDC_MINIO_IMAGE:-pgsty/minio:latest}"
export CDC_MC_IMAGE="${CDC_MC_IMAGE:-pgsty/minio:latest}"

TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
ADMIN="127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}"
BLOBD_PORT="${CDC_EMBEDDED_BLOBD_PORT:-15790}"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/cdc-embedded-blobd.XXXXXX")"
STATE="$TMP/state"
mkdir -p "$STATE/kv"
chmod 755 "$TMP" "$STATE"

compose() {
  podman compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

wait_until() {
  local seconds="$1"
  shift
  local deadline=$((SECONDS + seconds))
  while (( SECONDS < deadline )); do
    if "$@"; then return 0; fi
    sleep 0.25
  done
  return 1
}

image_exists() {
  local desired="$1" img
  while IFS= read -r img; do
    if [[ "$img" == "$desired" ]]; then return 0; fi
  done < <(podman images --format '{{.Repository}}:{{.Tag}}')
  return 1
}

resolve_engine_image() {
  local candidate
  for candidate in \
    "${CDC_ENGINE_IMAGE:-}" \
    "localhost/arteria-cdc:local" \
    "docker.io/library/arteria-cdc:local" \
    "arteria-cdc:local"; do
    if [[ -n "$candidate" ]] && image_exists "$candidate"; then
      ENGINE_IMAGE="$candidate"
      return 0
    fi
  done
  fail "no local arteria-cdc:local image found; set CDC_ENGINE_IMAGE"
}

container_for() {
  local svc="$1"
  podman ps --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$svc" --format '{{.Names}}' | head -1
}

BLOBD_NAME=""
MONGO=""
cleanup() {
  local status=$?
  if [[ -n "$BLOBD_NAME" ]]; then
    podman rm -f "$BLOBD_NAME" >/dev/null 2>&1 || true
  fi
  if [[ "$USE_EXISTING" != "1" && "$KEEP" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  if [[ "$KEEP" != "1" ]]; then
    rm -rf "$TMP" 2>/dev/null || true
  else
    echo "kept state: $TMP"
  fi
  exit "$status"
}
trap cleanup EXIT

command -v dotnet >/dev/null 2>&1 || fail "dotnet is required for the gated event-id test"
resolve_engine_image

if [[ "$USE_EXISTING" != "1" ]]; then
  echo "==> Up minimal compose stack (project $PROJECT: mongo + arteria; no Kvrocks)"
  compose up -d --wait mongo mongo-init arteria
fi

MONGO="$(container_for mongo)"
ARTERIA="$(container_for arteria)"
[[ -n "$MONGO" && -n "$ARTERIA" ]] || fail "compose mongo/arteria containers not found for project $PROJECT"
NETWORK="$(podman inspect "$ARTERIA" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')"
[[ -n "$NETWORK" ]] || fail "cannot resolve compose network for project $PROJECT"

wait_until 30 bash -c "curl -fsS 'http://${ADMIN}/ready' >/dev/null 2>&1" \
  || fail "Arteria admin endpoint is not ready at $ADMIN"

RUN_ID="$(date +%s%N)"
SOURCE_ID="emb${RUN_ID}"
COLL="blobs_${RUN_ID}"
TOPIC="cdc.${SOURCE_ID}.${COLL}"
[[ "$TOPIC" =~ ^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$ ]] || fail "unsafe topic name $TOPIC"

echo "==> Writing Mongo fixture and expected event identities"
python3 - "$TMP/seed.js" "$TMP/insert-live.js" "$TMP/expected.json" "$SOURCE_ID" "$COLL" <<'PY'
import base64, hashlib, json, sys

seed_path, live_path, expected_path, source, coll = sys.argv[1:6]
# Incompressible payload so the compressed record needs many 4 KiB chunks.
big = hashlib.shake_256(b"arteria-cdc-embedded-blobd-fixture").digest(120_000)
payload = base64.b64encode(big).decode()

def js(s):
    return json.dumps(s, ensure_ascii=False)

with open(seed_path, "w", encoding="utf-8") as f:
    f.write(f"const c = db.getCollection({js(coll)});\n")
    f.write(f"c.drop();\n")
    f.write(f"db.createCollection({js(coll)}, {{ changeStreamPreAndPostImages: {{ enabled: true }} }});\n")
    f.write(f"c.insertOne({{ _id: 1, status: 'small-snapshot', payload: 'small' }});\n")
    f.write(f"c.insertOne({{ _id: 2, status: 'large-snapshot', payload: {js(payload)} }});\n")

with open(live_path, "w", encoding="utf-8") as f:
    f.write(f"db.getCollection({js(coll)}).insertOne({{ _id: 3, status: 'live-insert', payload: 'live' }});\n")

expected = {
    "topics": [f"cdc.{source}.{coll}"],
    "events": [
        {"record": {"source": source, "table": coll, "op": "r", "key": f"cdc_test.{coll}|_id=i:1"}},
        {"record": {"source": source, "table": coll, "op": "r", "key": f"cdc_test.{coll}|_id=i:2"}},
        {"record": {"source": source, "table": coll, "op": "c", "key": f"cdc_test.{coll}|_id=i:3"}},
    ],
}
with open(expected_path, "w", encoding="utf-8") as f:
    json.dump(expected, f, indent=2)
PY

echo "==> Seed MongoDB collection ${COLL}"
podman exec -i "$MONGO" mongosh --quiet --port 27017 cdc_test < "$TMP/seed.js" >/dev/null

ENGINE_ENV=(
  -e "ARTERIA_CDC_SOURCE_ID=${SOURCE_ID}"
  -e "ARTERIA_CDC_SOURCE_KIND=mongodb"
  -e "ARTERIA_CDC_SOURCE_URL=mongodb://mongo:27017/?replicaSet=rs0"
  -e "ARTERIA_CDC_SOURCE_MONGO_DATABASE=cdc_test"
  -e "ARTERIA_CDC_SOURCE_MONGO_COLLECTION=${COLL}"
  -e "ARTERIA_CDC_ARTERIA_NODES=arteria:5680"
  -e "ARTERIA_CDC_ARTERIA_TOKEN=${TOKEN}"
  -e "ARTERIA_CDC_KV_KIND=embedded"
  -e "ARTERIA_CDC_STATE_DIR=/state"
  -e "ARTERIA_CDC_METRICS_LISTEN="
  -e "ARTERIA_CDC_LEASE_TTL_MS=5000"
  -e "ARTERIA_CDC_INLINE_MAX_BYTES=0"
  -e "ARTERIA_CDC_CHUNK_SIZE=4096"
)

run_engine() {
  podman run --rm --pull=never --network "$NETWORK" --user 0:0 \
    -v "$STATE:/state:rw,z" \
    -v "$ROOT/deploy/arteria-cdc.toml:/etc/arteria-cdc/arteria-cdc.toml:ro,z" \
    "${ENGINE_ENV[@]}" \
    --entrypoint /usr/local/bin/arteria-cdc "$ENGINE_IMAGE" "$@"
}

topic_messages() {
  curl -fsS -H "Authorization: Bearer ${ADMIN_TOKEN}" \
    "http://${ADMIN}/api/topics" 2>/dev/null | TOPIC="$TOPIC" python3 -c '
import json, os, sys
data = json.load(sys.stdin)
for item in data:
    if item.get("name") == os.environ["TOPIC"]:
        print(int(item.get("messages", 0)))
        sys.exit(0)
print(0)
'
}

wait_topic_at_least() {
  local minimum="$1" seconds="${2:-20}"
  local deadline=$((SECONDS + seconds)) count
  while (( SECONDS < deadline )); do
    count="$(topic_messages || echo 0)"
    if (( count >= minimum )); then return 0; fi
    sleep 0.25
  done
  return 1
}

echo "==> Run one-off engine snapshot with embedded KV (inline_max=0, chunk_size=4096)"
SNAP_OUT="$(run_engine snapshot --config /etc/arteria-cdc/arteria-cdc.toml --table "$COLL" --once)"
echo "$SNAP_OUT"
grep -q 'done=true' <<<"$SNAP_OUT" || fail "snapshot did not complete: $SNAP_OUT"
wait_topic_at_least 2 20 || fail "snapshot topic did not receive 2 ref messages"

echo "==> Insert a live document and run one-off engine poll with embedded KV"
podman exec -i "$MONGO" mongosh --quiet --port 27017 cdc_test < "$TMP/insert-live.js" >/dev/null
RUN_OUT="$(run_engine run --config /etc/arteria-cdc/arteria-cdc.toml --once)"
echo "$RUN_OUT"
grep -qE 'published=[1-9]' <<<"$RUN_OUT" || fail "live poll did not publish the inserted document: $RUN_OUT"
wait_topic_at_least 3 20 || fail "topic did not receive the live insert event"

echo "==> Verify embedded state files and status (checkpoint in embedded KV)"
find "$STATE/kv" -maxdepth 2 -type f -printf '  %P (%s bytes)\n' | sort | head -20
[[ -n "$(find "$STATE/kv" -type f -print -quit)" ]] || fail "embedded KV directory is empty"
STATUS_OUT="$(run_engine status --config /etc/arteria-cdc/arteria-cdc.toml)"
echo "$STATUS_OUT"
grep -q "source=${SOURCE_ID} checkpoint={" <<<"$STATUS_OUT" || fail "embedded checkpoint missing: $STATUS_OUT"
grep -q '"kind":"mongo_db"' <<<"$STATUS_OUT" || fail "embedded checkpoint is not a Mongo position: $STATUS_OUT"
grep -q 'lease=none' <<<"$STATUS_OUT" || fail "embedded lease was not released: $STATUS_OUT"

echo "==> Peek topic messages and verify ref/chunked envelopes"
PEEK_URL="http://${ADMIN}/api/peek?topic=$(TOPIC="$TOPIC" python3 -c 'import os,urllib.parse; print(urllib.parse.quote(os.environ["TOPIC"], safe=""))')&count=20"
curl -fsS -H "Authorization: Bearer ${ADMIN_TOKEN}" "$PEEK_URL" > "$TMP/peek.json"

echo "==> Start blobd over the embedded KV directory on 127.0.0.1:${BLOBD_PORT}"
BLOBD_NAME="${PROJECT}-blobd"
podman rm -f "$BLOBD_NAME" >/dev/null 2>&1 || true
podman run -d --name "$BLOBD_NAME" --pull=never --network "$NETWORK" \
  --user 0:0 \
  -p "127.0.0.1:${BLOBD_PORT}:8080" \
  -v "$STATE:/state:rw,z" \
  -v "$ROOT/deploy/arteria-cdc.toml:/etc/arteria-cdc/arteria-cdc.toml:ro,z" \
  "${ENGINE_ENV[@]}" \
  --entrypoint /usr/local/bin/arteria-cdc "$ENGINE_IMAGE" \
  blobd --config /etc/arteria-cdc/arteria-cdc.toml --listen 0.0.0.0:8080 >/dev/null

blobd_ready() {
  local code
  code="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${BLOBD_PORT}/blob/not-a-real-key" || true)"
  [[ "$code" == "404" ]]
}
if ! wait_until 20 blobd_ready; then
  podman logs "$BLOBD_NAME" >&2 || true
  fail "blobd did not become ready on 127.0.0.1:${BLOBD_PORT}"
fi
podman logs "$BLOBD_NAME" 2>&1 | grep -q 'serving /blob/' || fail "blobd did not log its route"

python3 - "$TMP/peek.json" "$SOURCE_ID" "$COLL" "$BLOBD_PORT" <<'PY'
import hashlib, json, struct, sys, urllib.error, urllib.request

peek_path, source, coll, port_arg = sys.argv[1:5]
port = int(port_arg)
messages = json.load(open(peek_path, encoding="utf-8"))
assert len(messages) >= 3, f"expected >=3 topic messages, got {len(messages)}"
base = f"http://127.0.0.1:{port}/blob/"

def http_get(key):
    url = base + key
    with urllib.request.urlopen(url, timeout=10) as r:
        assert r.status == 200, (key, r.status)
        return r.read()

rows = []
for item in messages:
    env = json.loads(item["body"])
    assert env["source"] == source, env
    assert env["table"] == coll, env
    assert env["op"] in ("r", "c"), env
    payload = env["payload"]
    assert payload["mode"] == "ref", payload
    assert len(env["event_id"]) == 32, env
    expected_key = f"cdc:v1:blob:{source}:{env['event_id']}"
    assert payload["key"] == expected_key, (payload["key"], expected_key)
    rows.append(env)

assert any(row["payload"]["chunked"] is True for row in rows), "no chunked ref envelope produced"
assert any(row["op"] == "c" and row["payload"]["chunked"] is False for row in rows), \
    "live insert did not produce a non-chunked ref envelope"
seen = {(row["key"], row["op"]) for row in rows}
for key, op in (
    (f"cdc_test.{coll}|_id=i:1", "r"),
    (f"cdc_test.{coll}|_id=i:2", "r"),
    (f"cdc_test.{coll}|_id=i:3", "c"),
):
    assert (key, op) in seen, f"missing expected envelope {op} {key}; got {sorted(seen)}"

import zstandard
inflated = 0
fetched_keys = 0
for env in rows:
    payload = env["payload"]
    root = payload["key"]
    root_bytes = http_get(root)
    fetched_keys += 1
    magic, version, codec, flags, ulen, ccount, reserved = struct.unpack(">HBBBIHH", root_bytes[:13])
    assert magic == 0x4143 and version == 1 and codec == 1 and reserved == 0, (magic, version, codec, reserved)
    assert ulen == payload["uncompressed_len"], (ulen, payload)
    assert ccount == payload["chunk_count"], (ccount, payload)
    header_hash = root_bytes[13:45]
    assert header_hash.hex() == payload["sha256"].lower(), (header_hash.hex(), payload)
    chunked = bool(flags & 1)
    assert chunked == payload["chunked"], (chunked, payload)
    if chunked:
        assert len(root_bytes) == 45, len(root_bytes)
        assert ccount > 1, ccount
        compressed = b""
        for idx in range(ccount):
            piece = http_get(f"{root}:{idx}")
            fetched_keys += 1
            compressed += piece
    else:
        assert ccount == 0, ccount
        compressed = root_bytes[45:]
    assert len(compressed) == payload["compressed_len"], (len(compressed), payload)
    raw = zstandard.ZstdDecompressor().decompress(compressed, max_output_size=ulen)
    assert len(raw) == ulen and hashlib.sha256(raw).hexdigest() == header_hash.hex()
    record = json.loads(raw.decode())
    assert record["source"] == source and record["table"] == coll, record
    inflated += 1

try:
    urllib.request.urlopen(base + "cdc:v1:blob:missing:00000000000000000000000000000000", timeout=10)
    raise AssertionError("missing key did not return 404")
except urllib.error.HTTPError as e:
    assert e.code == 404, e.code

print(f"blobd verified {inflated} ref envelopes ({fetched_keys} HTTP GETs: "
      f"root+chunk keys, header/chunk/zstd/SHA-256 exact; missing key -> 404)")
PY

echo "==> Run gated .NET deterministic ArteriaId vs envelope event_id test"
(
  cd "$ROOT"
  CDC_EVENT_ID_EXPECTED="$TMP/expected.json" \
  CDC_LIVE_ARTERIA="127.0.0.1:${CDC_ARTERIA_PORT}" \
  CDC_LIVE_TOKEN="$TOKEN" \
  dotnet test hydrate/dotnet/Arteria.Cdc.Tests/Arteria.Cdc.Tests.csproj --nologo \
    --filter "FullyQualifiedName~EventIdIntegrationTests.Live_engine_messages_arteria_id_matches_envelope_event_id"
)

echo "==> Embedded KV + blobd + event-id test passed"
