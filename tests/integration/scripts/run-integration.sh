#!/usr/bin/env bash
# End-to-end smoke integration test against the Podman Compose stack in deploy/compose.
# Builds/pulls images as needed, runs SQL Server + MongoDB CDC through Arteria/Kvrocks,
# verifies metrics, a broker restart, and the live Blood/.NET hydration tests.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/deploy/compose/docker-compose.yml"
PROJECT="${CDC_IT_PROJECT:-cdc-it}"

export CDC_ARTERIA_PORT="${CDC_ARTERIA_PORT:-15680}"
export CDC_ARTERIA_ADMIN_PORT="${CDC_ARTERIA_ADMIN_PORT:-15681}"
export CDC_MONGO_IMAGE="${CDC_MONGO_IMAGE:-mongo:7}"
export CDC_MINIO_IMAGE="${CDC_MINIO_IMAGE:-minio/minio:latest}"
export CDC_MC_IMAGE="${CDC_MC_IMAGE:-minio/mc:latest}"

SQL_METRICS_PORT="${CDC_SQL_METRICS_PORT:-9101}"
MONGO_METRICS_PORT="${CDC_MONGO_METRICS_PORT:-9102}"
TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
ADMIN="127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}"
BROKER="127.0.0.1:${CDC_ARTERIA_PORT}"
KV_PORT="${CDC_KV_PORT:-6666}"
MSSQL_PORT="${CDC_MSSQL_PORT:-1433}"
MONGO_PORT="${CDC_MONGO_PORT:-27017}"
MINIO_PORT="${CDC_MINIO_PORT:-9000}"
KV="redis://127.0.0.1:${KV_PORT}"

compose() {
  podman compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
}

cleanup() {
  if [[ -n "${T06_JSON:-}" ]]; then
    rm -f "$T06_JSON" 2>/dev/null || true
  fi
  if [[ -n "${LC_CONTAINER:-}" ]]; then
    podman rm -f "$LC_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [[ "${CDC_IT_KEEP:-0}" != "1" ]]; then
    compose --profile ha down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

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
    sleep 1
  done
  return 1
}

broker_ready() {
  curl -fsS "http://${ADMIN}/ready" >/dev/null 2>&1
}

sql_checkpoint_present() {
  podman exec "$SQL_CDC" /usr/local/bin/arteria-cdc status --config /etc/arteria-cdc/arteria-cdc.toml 2>/dev/null | grep 'checkpoint={'
}

# Use arteria binary from PATH or a local build, keeping the script usable on hosts with only Podman.
ARTERIA_BIN="${ARTERIA_BIN:-}"
if [[ -z "$ARTERIA_BIN" ]]; then
  if command -v arteria >/dev/null 2>&1; then
    ARTERIA_BIN="$(command -v arteria)"
  elif [[ -x "$ROOT/../arteria/arteria" ]]; then
    ARTERIA_BIN="$ROOT/../arteria/arteria"
  else
    fail "set ARTERIA_BIN=/path/to/arteria (or build ../arteria/arteria)"
  fi
fi

ctl_topics() {
  "$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" topics 2>/dev/null
}

ctl_subscriptions() {
  "$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" subscriptions 2>/dev/null
}

messages_for() {
  local topics_json="$1" wanted="$2"
  TOPICS_JSON="$topics_json" WANTED="$wanted" python3 - <<'PY'
import json, os, sys
try:
    data = json.loads(os.environ["TOPICS_JSON"])
except Exception:
    sys.exit(2)
for item in data:
    if item.get("name") == os.environ["WANTED"]:
        print(int(item.get("messages", 0)))
        sys.exit(0)
print(0)
PY
}

wait_topic_at_least() {
  local topic="$1" minimum="$2" seconds="${3:-20}"
  local deadline=$((SECONDS + seconds)) count
  while (( SECONDS < deadline )); do
    count="$(messages_for "$(ctl_topics)" "$topic")"
    if (( count >= minimum )); then return 0; fi
    sleep 1
  done
  return 1
}

echo "==> Up compose stack (project $PROJECT)"
compose up -d --wait

SQL_CDC="$(podman ps --filter "label=com.docker.compose.project=$PROJECT" --filter "label=com.docker.compose.service=arteria-cdc" --format '{{.Names}}' | head -1)"
MONGO_CDC="$(podman ps --filter "label=com.docker.compose.project=$PROJECT" --filter "label=com.docker.compose.service=arteria-cdc-mongo" --format '{{.Names}}' | head -1)"
MSSQL="$(podman ps --filter "label=com.docker.compose.project=$PROJECT" --filter "label=com.docker.compose.service=mssql" --format '{{.Names}}' | head -1)"
MONGO="$(podman ps --filter "label=com.docker.compose.project=$PROJECT" --filter "label=com.docker.compose.service=mongo" --format '{{.Names}}' | head -1)"
KVROCKS="$(podman ps --filter "label=com.docker.compose.project=$PROJECT" --filter "label=com.docker.compose.service=kvrocks" --format '{{.Names}}' | head -1)"
[[ -n "$SQL_CDC" && -n "$MONGO_CDC" && -n "$MSSQL" && -n "$MONGO" && -n "$KVROCKS" ]] || fail "compose containers not found"

echo "==> T01 config checks"
podman exec "$SQL_CDC" /usr/local/bin/arteria-cdc check --config /etc/arteria-cdc/arteria-cdc.toml | grep 'ok: arteria-cdc config valid' >/dev/null
podman exec "$MONGO_CDC" /usr/local/bin/arteria-cdc check --config /etc/arteria-cdc/arteria-cdc.toml | grep 'ok: arteria-cdc config valid' >/dev/null

echo "==> T01 metrics endpoint health"
curl -fsS "http://127.0.0.1:${SQL_METRICS_PORT}/health" | grep 'ok' >/dev/null
curl -fsS "http://127.0.0.1:${MONGO_METRICS_PORT}/health" | grep 'ok' >/dev/null
curl -fsS "http://127.0.0.1:${SQL_METRICS_PORT}/metrics" | grep '^arteria_cdc_events_published_total' >/dev/null
curl -fsS "http://127.0.0.1:${MONGO_METRICS_PORT}/metrics" | grep '^arteria_cdc_events_published_total' >/dev/null

SQL_TOPIC="cdc.siscred.dbo.Orders"
MONGO_TOPIC="cdc.mongo-it.orders"

echo "==> T03 SQL Server and MongoDB events publish to Arteria"
podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'ChangeMe_Cdc_12345!' -d cdc_test \
  -Q "INSERT INTO dbo.Orders (id,status,amount,updated_at) VALUES (101,N'integration',CAST('42.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());" >/dev/null
podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test \
  --eval 'db.orders.insertOne({_id:101,status:"integration"});' >/dev/null

wait_topic_at_least "$SQL_TOPIC" 1 25 || fail "SQL topic did not receive events"
wait_topic_at_least "$MONGO_TOPIC" 1 25 || fail "Mongo topic did not receive events"
echo "SQL messages: $(messages_for "$(ctl_topics)" "$SQL_TOPIC"), Mongo messages: $(messages_for "$(ctl_topics)" "$MONGO_TOPIC")"
curl -fsS "http://127.0.0.1:${SQL_METRICS_PORT}/metrics" | grep '^arteria_cdc_events_published_total [1-9]' >/dev/null
curl -fsS "http://127.0.0.1:${MONGO_METRICS_PORT}/metrics" | grep '^arteria_cdc_events_published_total [1-9]' >/dev/null

echo "==> T02 snapshot both sources with one-off engine processes"
RUN_ID="$(date +%s%N)"
SQL_SNAP_ID="mssql-snap-${RUN_ID}"
MONGO_SNAP_ID="mongo-snap-${RUN_ID}"
podman exec -e "ARTERIA_CDC_SOURCE_ID=${SQL_SNAP_ID}" "$SQL_CDC"   /usr/local/bin/arteria-cdc snapshot --config /etc/arteria-cdc/arteria-cdc.toml --table dbo.Orders --once   | grep 'done=true' >/dev/null
podman exec -e "ARTERIA_CDC_SOURCE_ID=${MONGO_SNAP_ID}" "$MONGO_CDC"   /usr/local/bin/arteria-cdc snapshot --config /etc/arteria-cdc/arteria-cdc.toml --table orders --once   | grep 'done=true' >/dev/null
wait_topic_at_least "cdc.${SQL_SNAP_ID}.dbo.Orders" 3 15 || fail "SQL snapshot topic missing rows"
wait_topic_at_least "cdc.${MONGO_SNAP_ID}.orders" 2 15 || fail "Mongo snapshot topic missing docs"
podman exec -e "ARTERIA_CDC_SOURCE_ID=${SQL_SNAP_ID}" "$SQL_CDC"   /usr/local/bin/arteria-cdc status --config /etc/arteria-cdc/arteria-cdc.toml | grep 'checkpoint={' >/dev/null

echo "==> T06 offloaded blob header and SHA-256 integrity (RESP)"
T06_ID="t06-snap-${RUN_ID}"
compose run --rm --no-deps -T \
  -e "ARTERIA_CDC_SOURCE_ID=${T06_ID}" \
  -e "ARTERIA_CDC_INLINE_MAX_BYTES=0" \
  -e "ARTERIA_CDC_CHUNK_SIZE=64" \
  -e "ARTERIA_CDC_METRICS_LISTEN=" \
  --entrypoint /usr/local/bin/arteria-cdc arteria-cdc \
  snapshot --config /etc/arteria-cdc/arteria-cdc.toml --table dbo.Orders --once | grep 'done=true' >/dev/null
T06_TOPIC="cdc.${T06_ID}.dbo.Orders"
wait_topic_at_least "$T06_TOPIC" 3 15 || fail "T06 snapshot topic missing rows"
T06_KEYS="$(podman exec "$KVROCKS" redis-cli -p 6666 --raw keys "cdc:v1:blob:${T06_ID}:*")"
T06_JSON="$(mktemp)"
"$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" peek "$T06_TOPIC" --count 10 > "$T06_JSON"
T06_KEYS="$T06_KEYS" T06_ID="$T06_ID" KV_PORT="$KV_PORT" T06_MESSAGES="$T06_JSON" python3 - <<'PY'
import hashlib, json, os, socket, struct, sys
import zstandard

keys = [k for k in os.environ.get("T06_KEYS", "").splitlines() if k]
if not keys:
    sys.exit("no offloaded blob keys found")
messages = json.load(open(os.environ["T06_MESSAGES"]))
source = os.environ["T06_ID"]
prefix = "cdc:v1:blob:" + source + ":"

class Resp:
    def __init__(self):
        self.sock = socket.create_connection(("127.0.0.1", int(os.environ.get("KV_PORT", "6666"))), timeout=5)
        self.fh = self.sock.makefile("rb")

    def cmd(self, *args):
        out = b"*%d\r\n" % len(args)
        for arg in args:
            data = arg.encode() if isinstance(arg, str) else arg
            out += b"$%d\r\n" % len(data) + data + b"\r\n"
        self.sock.sendall(out)
        return self.read()

    def read(self):
        line = self.fh.readline()
        if not line:
            raise RuntimeError("unexpected EOF from RESP")
        kind, rest = line[:1], line[1:].rstrip(b"\r\n")
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            raise RuntimeError("RESP error: " + rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = self.fh.read(n)
            self.fh.read(2)
            return data
        if kind == b"*":
            n = int(rest)
            return [self.read() for _ in range(n)] if n >= 0 else None
        raise RuntimeError("bad RESP reply: " + repr(line))

resp = Resp()
envelopes = []
for item in messages:
    echo = json.loads(item["body"])
    assert echo["source"] == source, echo
    payload = echo["payload"]
    assert payload["mode"] == "ref", payload
    assert payload.get("chunked") is True, payload
    envelopes.append(echo)
assert len(envelopes) >= 3, len(envelopes)

roots = set()
chunks = {}
for key in keys:
    assert key.startswith(prefix), key
    tail = key[len(prefix):]
    if ":" in tail:
        root, idx = key.rsplit(":", 1)
        chunks.setdefault(root, {})[int(idx)] = key
    else:
        roots.add(key)
assert len(roots) == len(envelopes), (len(roots), len(envelopes))

for echo in envelopes:
    payload = echo["payload"]
    root = payload["key"]
    assert root in roots, root
    root_bytes = resp.cmd("GET", root)
    assert root_bytes is not None and len(root_bytes) == 45, len(root_bytes or b"")
    magic, version, codec, flags, ulen, ccount, reserved = struct.unpack(">HBBBIHH", root_bytes[:13])
    assert magic == 0x4143 and version == 1 and codec == 1 and (flags & 1) != 0 and reserved == 0
    assert ulen == payload["uncompressed_len"], (ulen, payload)
    assert ccount == payload["chunk_count"], (ccount, payload)
    header_hash = root_bytes[13:45]
    assert header_hash.hex() == payload["sha256"].lower(), (header_hash.hex(), payload)
    root_chunks = chunks.get(root, {})
    assert sorted(root_chunks) == list(range(ccount)), (sorted(root_chunks), ccount)
    compressed = b"".join(resp.cmd("GET", root_chunks[i]) for i in range(ccount))
    assert len(compressed) == payload["compressed_len"], (len(compressed), payload)
    raw = zstandard.ZstdDecompressor().decompress(compressed, max_output_size=ulen)
    assert len(raw) == ulen and hashlib.sha256(raw).hexdigest() == header_hash.hex()
    record = json.loads(raw.decode())
    assert record["source"] == source and record["table"] == "dbo.Orders"
    assert resp.cmd("TTL", root) > 0
print(f"T06 verified {len(envelopes)} chunked refs across {len(keys)} RESP keys")
PY

echo "==> T12 Mongo lifecycle drop/rename and invalidate resume"
LC_DB="cdc_lifecycle"
LC_ID="mongo-lc-${RUN_ID}"
LC_CONTAINER="cdc-it-mongo-lifecycle-${RUN_ID}"
LC_NETWORK="$(podman inspect "$MONGO_CDC" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')"
LC_IMAGE="$(podman inspect "$MONGO_CDC" --format '{{.Image}}')"
[[ -n "$LC_NETWORK" && -n "$LC_IMAGE" ]] || fail "cannot resolve compose network/image for Mongo lifecycle test"
podman exec "$MONGO" mongosh --quiet --port 27017 --eval "
  const d = db.getSiblingDB('${LC_DB}');
  d.dropDatabase();
  d.createCollection('events', { changeStreamPreAndPostImages: { enabled: true } });
" >/dev/null
podman run -d --name "$LC_CONTAINER" --network "$LC_NETWORK" \
  --entrypoint /usr/local/bin/arteria-cdc \
  -e "ARTERIA_CDC_SOURCE_ID=${LC_ID}" \
  -e "ARTERIA_CDC_SOURCE_KIND=mongodb" \
  -e "ARTERIA_CDC_ARTERIA_NODES=arteria:5680" \
  -e "ARTERIA_CDC_ARTERIA_TOKEN=${TOKEN}" \
  -e "ARTERIA_CDC_KV_ENDPOINT=redis://kvrocks:6666" \
  -e "ARTERIA_CDC_SOURCE_URL=mongodb://mongo:27017/?replicaSet=rs0" \
  -e "ARTERIA_CDC_SOURCE_MONGO_DATABASE=${LC_DB}" \
  -e "ARTERIA_CDC_SOURCE_MONGO_COLLECTION=events" \
  -e "ARTERIA_CDC_STATE_DIR=/tmp/state" \
  -e "ARTERIA_CDC_METRICS_LISTEN=" \
  -e "ARTERIA_CDC_LEASE_TTL_MS=5000" \
  -v "$ROOT/deploy/arteria-cdc.toml:/etc/arteria-cdc/arteria-cdc.toml:ro,z" \
  "$LC_IMAGE" run --config /etc/arteria-cdc/arteria-cdc.toml >/dev/null
wait_until 15 bash -c "podman exec '$KVROCKS' redis-cli -p 6666 --raw get 'cdc:v1:lease:${LC_ID}' | grep -q ." \
  || { podman logs "$LC_CONTAINER" 2>&1 | tail -20 >&2; fail "Mongo lifecycle engine did not acquire its lease"; }
LC_TOPIC="cdc.${LC_ID}.events"
podman exec "$MONGO" mongosh --quiet --port 27017 --eval "db.getSiblingDB('${LC_DB}').events.insertOne({_id:1,status:'live'});" >/dev/null
wait_topic_at_least "$LC_TOPIC" 1 20 || fail "Mongo lifecycle insert event missing"
podman exec "$MONGO" mongosh --quiet --port 27017 --eval "db.getSiblingDB('${LC_DB}').events.drop();" >/dev/null
wait_topic_at_least "$LC_TOPIC" 2 20 || fail "Mongo lifecycle drop event missing"
podman exec "$MONGO" mongosh --quiet --port 27017 --eval "db.getSiblingDB('${LC_DB}').events.insertOne({_id:2,status:'after-drop'});" >/dev/null
wait_topic_at_least "$LC_TOPIC" 3 20 || fail "Mongo engine did not resume after drop invalidate"
podman exec "$MONGO" mongosh --quiet --port 27017 --eval "db.getSiblingDB('${LC_DB}').events.renameCollection('events_v2');" >/dev/null
wait_topic_at_least "$LC_TOPIC" 4 20 || fail "Mongo lifecycle rename event missing"
podman exec "$MONGO" mongosh --quiet --port 27017 --eval "db.getSiblingDB('${LC_DB}').events.insertOne({_id:3,status:'after-rename'});" >/dev/null
wait_topic_at_least "$LC_TOPIC" 5 20 || fail "Mongo engine did not resume after rename invalidate"
LC_JSON="$(mktemp)"
"$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" peek "$LC_TOPIC" --count 10 > "$LC_JSON"
LC_ID="$LC_ID" LC_JSON="$LC_JSON" python3 - <<'PY'
import json, os, sys
messages = json.load(open(os.environ["LC_JSON"]))
envs = [json.loads(item["body"]) for item in messages]
assert len(envs) == 5, [e.get("op") for e in envs]
ops = [e["op"] for e in envs]
assert ops == ["c", "t", "c", "t", "c"], ops
keys = [e["key"] for e in envs if e["op"] == "t"]
assert any(k.endswith("|lifecycle:drop") for k in keys), keys
assert any(k.endswith("|lifecycle:rename") for k in keys), keys
assert all(e["source"] == os.environ["LC_ID"] and e["table"] == "events" for e in envs)
print(f"Mongo lifecycle verified: {ops} keys={keys}")
PY
rm -f "$LC_JSON"
podman exec "$KVROCKS" redis-cli -p 6666 --raw get "cdc:v1:checkpoint:${LC_ID}" | grep 'resume_token' >/dev/null \
  || fail "Mongo lifecycle checkpoint missing after invalidate resume"
podman rm -f "$LC_CONTAINER" >/dev/null
LC_CONTAINER=""

echo "==> T04/T05 SQL and Mongo update/delete events"
SQL_BEFORE_CRUD="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
MONGO_BEFORE_CRUD="$(messages_for "$(ctl_topics)" "$MONGO_TOPIC")"
podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'ChangeMe_Cdc_12345!' -d cdc_test   -Q "UPDATE dbo.Orders SET status=N'updated' WHERE id=101; DELETE FROM dbo.Orders WHERE id=101;" >/dev/null
podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test \
  --eval 'db.orders.updateOne({_id:101},{$set:{status:"updated"}}); db.orders.deleteOne({_id:101});' >/dev/null
wait_topic_at_least "$SQL_TOPIC" "$((SQL_BEFORE_CRUD + 2))" 25 || fail "SQL update/delete events missing"
wait_topic_at_least "$MONGO_TOPIC" "$((MONGO_BEFORE_CRUD + 2))" 25 || fail "Mongo update/delete events missing"

echo "==> T12 SQL capture-instance rotation and retention gap fail closed"
ROT_ID="mssql-rot-${RUN_ID}"
podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'ChangeMe_Cdc_12345!' -d cdc_test -Q \
  "IF OBJECT_ID('dbo.RotationProbe','U') IS NOT NULL DROP TABLE dbo.RotationProbe; CREATE TABLE dbo.RotationProbe (id INT PRIMARY KEY, v INT); INSERT INTO dbo.RotationProbe VALUES (1,10); EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='RotationProbe', @role_name=NULL, @capture_instance='dbo_RotationProbe'; EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='RotationProbe', @role_name=NULL, @capture_instance='dbo_RotationProbe_v2';" >/dev/null
if ROT_OUT="$(podman exec -e "ARTERIA_CDC_SOURCE_ID=${ROT_ID}" -e 'ARTERIA_CDC_SOURCE_TABLE=dbo.RotationProbe' -e 'ARTERIA_CDC_SOURCE_CAPTURE_INSTANCE=dbo_RotationProbe' -e 'ARTERIA_CDC_METRICS_LISTEN=' "$SQL_CDC" /usr/local/bin/arteria-cdc run --config /etc/arteria-cdc/arteria-cdc.toml --once 2>&1)"; then
  fail "SQL rotation was not surfaced"
fi
echo "$ROT_OUT" | grep 'pending rotation' >/dev/null || fail "SQL rotation error missing: $ROT_OUT"
podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'ChangeMe_Cdc_12345!' -d cdc_test -Q \
  "EXEC sys.sp_cdc_disable_table @source_schema='dbo', @source_name='RotationProbe', @capture_instance='dbo_RotationProbe_v2'; EXEC sys.sp_cdc_disable_table @source_schema='dbo', @source_name='RotationProbe', @capture_instance='dbo_RotationProbe'; DROP TABLE dbo.RotationProbe;" >/dev/null
GAP_ID="mssql-gap-${RUN_ID}"
podman exec "$KVROCKS" redis-cli -p 6666 SET "cdc:v1:checkpoint:${GAP_ID}" '{"kind":"sql_server","lsn":"00000000000000000001","seqval":"00000000000000000000"}' >/dev/null
if GAP_OUT="$(podman exec -e "ARTERIA_CDC_SOURCE_ID=${GAP_ID}" -e 'ARTERIA_CDC_METRICS_LISTEN=' "$SQL_CDC" /usr/local/bin/arteria-cdc run --config /etc/arteria-cdc/arteria-cdc.toml --once 2>&1)"; then
  fail "SQL retention gap was not rejected"
fi
echo "$GAP_OUT" | grep 'RetentionGap' >/dev/null || fail "SQL retention gap error missing: $GAP_OUT"
podman exec "$KVROCKS" redis-cli -p 6666 DEL "cdc:v1:checkpoint:${GAP_ID}" >/dev/null

echo "==> T11 rewind + replay on SQL Server source"
SQL_BEFORE_REWIND="$(podman exec "$SQL_CDC" /usr/local/bin/arteria-cdc status --config /etc/arteria-cdc/arteria-cdc.toml)"
echo "$SQL_BEFORE_REWIND" | grep 'checkpoint={' >/dev/null
compose stop arteria-cdc >/dev/null
REWIND_OUT="$(compose run --rm --no-deps --entrypoint /usr/local/bin/arteria-cdc arteria-cdc   rewind --config /etc/arteria-cdc/arteria-cdc.toml --earliest)"
echo "$REWIND_OUT" | grep 'rewound source=siscred mode=earliest' >/dev/null
podman exec "$KVROCKS" redis-cli -p 6666 --raw get cdc:v1:rewind:siscred | grep '"mode":"earliest"' >/dev/null
compose start arteria-cdc >/dev/null
wait_until 25 sql_checkpoint_present || fail "SQL engine did not replay/checkpoint after rewind"
curl -fsS "http://127.0.0.1:${SQL_METRICS_PORT}/metrics" | grep '^arteria_cdc_events_published_total [1-9]' >/dev/null

echo "==> T09 SIGKILL crash recovery and checkpoint continuity"
SQL_BEFORE_KILL="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
podman kill -s KILL "$SQL_CDC" >/dev/null
wait_until 10 bash -c "! podman inspect -f '{{.State.Running}}' '$SQL_CDC' 2>/dev/null | grep true >/dev/null" || fail "SQL engine did not die on SIGKILL"
podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'ChangeMe_Cdc_12345!' -d cdc_test \
  -Q "INSERT INTO dbo.Orders (id,status,amount,updated_at) VALUES (103,N'after-sigkill',CAST('44.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());" >/dev/null
compose start arteria-cdc >/dev/null
wait_topic_at_least "$SQL_TOPIC" "$((SQL_BEFORE_KILL + 1))" 25 || fail "SQL engine did not recover after SIGKILL"
sleep 1
SQL_AFTER_KILL="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
[[ "$SQL_AFTER_KILL" -eq "$((SQL_BEFORE_KILL + 1))" ]] || fail "SQL SIGKILL recovery produced unexpected message count: $SQL_AFTER_KILL vs $((SQL_BEFORE_KILL + 1))"
podman exec "$SQL_CDC" /usr/local/bin/arteria-cdc status --config /etc/arteria-cdc/arteria-cdc.toml | grep 'checkpoint={' >/dev/null

echo "==> T09 SIGKILL Mongo crash recovery and checkpoint continuity"
MONGO_BEFORE_KILL="$(messages_for "$(ctl_topics)" "$MONGO_TOPIC")"
podman kill -s KILL "$MONGO_CDC" >/dev/null
wait_until 10 bash -c "! podman inspect -f '{{.State.Running}}' '$MONGO_CDC' 2>/dev/null | grep true >/dev/null" || fail "Mongo engine did not die on SIGKILL"
podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test   --eval 'db.orders.insertOne({_id:104,status:"after-sigkill"});' >/dev/null
compose start arteria-cdc-mongo >/dev/null
wait_topic_at_least "$MONGO_TOPIC" "$((MONGO_BEFORE_KILL + 1))" 25 || fail "Mongo engine did not recover after SIGKILL"
sleep 1
MONGO_AFTER_KILL="$(messages_for "$(ctl_topics)" "$MONGO_TOPIC")"
[[ "$MONGO_AFTER_KILL" -eq "$((MONGO_BEFORE_KILL + 1))" ]] || fail "Mongo SIGKILL recovery produced unexpected message count: $MONGO_AFTER_KILL vs $((MONGO_BEFORE_KILL + 1))"
podman exec "$MONGO_CDC" /usr/local/bin/arteria-cdc status --config /etc/arteria-cdc/arteria-cdc.toml | grep 'checkpoint={' >/dev/null

echo "==> Broker restart: engines retry/reconnect and resume publishing"
SQL_BEFORE="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
MONGO_BEFORE="$(messages_for "$(ctl_topics)" "$MONGO_TOPIC")"
compose restart arteria >/dev/null
wait_until 20 broker_ready || fail "broker did not become ready"
sleep 1
podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'ChangeMe_Cdc_12345!' -d cdc_test \
  -Q "INSERT INTO dbo.Orders (id,status,amount,updated_at) VALUES (102,N'after-restart',CAST('43.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());" >/dev/null
podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test \
  --eval 'db.orders.insertOne({_id:102,status:"after-restart"});' >/dev/null
wait_topic_at_least "$SQL_TOPIC" "$((SQL_BEFORE + 1))" 25 || fail "SQL engine did not resume after broker restart"
wait_topic_at_least "$MONGO_TOPIC" "$((MONGO_BEFORE + 1))" 25 || fail "Mongo engine did not resume after broker restart"

echo "==> T13 S3/MinIO KV backend"
S3_SNAP_ID="s3-snap-${RUN_ID}"
compose run --rm --no-deps -T \
  -e "ARTERIA_CDC_SOURCE_ID=${S3_SNAP_ID}" \
  -e "ARTERIA_CDC_KV_KIND=s3" \
  -e "ARTERIA_CDC_KV_S3_ENDPOINT=http://minio:9000" \
  -e "ARTERIA_CDC_KV_S3_BUCKET=cdc-kv" \
  -e "ARTERIA_CDC_KV_S3_ACCESS_KEY=minioadmin" \
  -e "ARTERIA_CDC_KV_S3_SECRET_KEY=minioadmin" \
  --entrypoint /usr/local/bin/arteria-cdc arteria-cdc \
  snapshot --config /etc/arteria-cdc/arteria-cdc.toml --table dbo.Orders --once | grep 'done=true' >/dev/null
podman run --rm --network host -e "MINIO_PORT=${MINIO_PORT}" --entrypoint /bin/sh "$CDC_MC_IMAGE" -c \
  'mc alias set local http://127.0.0.1:${MINIO_PORT} minioadmin minioadmin >/dev/null && mc ls --recursive local/cdc-kv' \
  | grep 'cdc:v1:checkpoint:' >/dev/null
wait_topic_at_least "cdc.${S3_SNAP_ID}.dbo.Orders" 3 15 || fail "S3 KV snapshot topic missing rows"

echo "==> T13 HA Kvrocks replica, read-only hydration source and endpoint rotation"
compose --profile ha up -d --wait kvrocks-replica >/dev/null
KV_REPLICA="$(podman ps --filter "label=com.docker.compose.project=$PROJECT" --filter "label=com.docker.compose.service=kvrocks-replica" --format '{{.Names}}' | head -1)"
[[ -n "$KV_REPLICA" ]] || fail "kvrocks-replica container not found"
podman exec "$KV_REPLICA" redis-cli -p 6666 INFO replication | tr -d '\r' | grep -q 'master_link_status:up' || fail "Kvrocks replica link is not up"
SOME_KEY="$(podman exec "$KVROCKS" redis-cli -p 6666 --raw keys 'cdc:v1:checkpoint:*' | head -1)"
[[ -n "$SOME_KEY" ]] || fail "no checkpoint key available to verify replica"
wait_until 20 bash -c "podman exec '$KV_REPLICA' redis-cli -p 6666 --raw exists '$SOME_KEY' | grep -q '^1$'" \
  || fail "Kvrocks replica did not replicate $SOME_KEY"
if podman exec "$KV_REPLICA" redis-cli -p 6666 SET cdc:ha:write-test 1 2>&1 | grep -q 'READONLY'; then :; else fail "Kvrocks replica accepted a write"; fi
HA_SNAP_ID="ha-snap-${RUN_ID}"
compose run --rm --no-deps -T \
  -e "ARTERIA_CDC_SOURCE_ID=${HA_SNAP_ID}" \
  -e "ARTERIA_CDC_KV_ENDPOINT=redis://127.0.0.1:1,redis://kvrocks:6666" \
  -e "ARTERIA_CDC_METRICS_LISTEN=" \
  --entrypoint /usr/local/bin/arteria-cdc arteria-cdc \
  snapshot --config /etc/arteria-cdc/arteria-cdc.toml --table dbo.Orders --once | grep 'done=true' >/dev/null
wait_topic_at_least "cdc.${HA_SNAP_ID}.dbo.Orders" 3 15 || fail "dead-first endpoint rotation snapshot missing rows"
HA_BAD_ID="ha-bad-${RUN_ID}"
if compose run --rm --no-deps -T \
  -e "ARTERIA_CDC_SOURCE_ID=${HA_BAD_ID}" \
  -e "ARTERIA_CDC_KV_ENDPOINT=redis://127.0.0.1:1" \
  -e "ARTERIA_CDC_METRICS_LISTEN=" \
  --entrypoint /usr/local/bin/arteria-cdc arteria-cdc \
  snapshot --config /etc/arteria-cdc/arteria-cdc.toml --table dbo.Orders --once >/dev/null 2>&1; then
  fail "snapshot with a dead-only KV endpoint succeeded"
fi
podman exec "$KVROCKS" redis-cli -p 6666 --raw exists "cdc:v1:checkpoint:${HA_BAD_ID}" | grep -q '^0$' || fail "dead KV endpoint advanced checkpoint"
echo "HA replica read-only and endpoint rotation verified"

echo "==> T13 MinIO backup -> wipe -> restore drill"
SNAP_PATH="$("$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" snapshot | python3 -c 'import json,sys; print(json.load(sys.stdin)["path"])')"
[[ -n "$SNAP_PATH" ]] || fail "snapshot path missing"
podman run --rm --network host -e "MINIO_PORT=${MINIO_PORT}" -v "${PROJECT}_arteria-backups:/backups" --entrypoint /bin/sh "$CDC_MC_IMAGE" -c \
  'mc alias set local http://127.0.0.1:${MINIO_PORT} minioadmin minioadmin >/dev/null && mc mirror --overwrite /backups local/arteria-cdc-backups/arteria-snapshots' >/dev/null
podman run --rm --network host -e "MINIO_PORT=${MINIO_PORT}" -v "${PROJECT}_arteria-backups:/backups" --entrypoint /bin/sh "$CDC_MC_IMAGE" -c \
  'mc alias set local http://127.0.0.1:${MINIO_PORT} minioadmin minioadmin >/dev/null && mc ls --recursive local/arteria-cdc-backups/arteria-snapshots' \
  | grep 'topology.json' >/dev/null
SQL_BEFORE_RESTORE="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
MONGO_BEFORE_RESTORE="$(messages_for "$(ctl_topics)" "$MONGO_TOPIC")"
compose stop arteria >/dev/null
podman run --rm --user 0:0 -v "${PROJECT}_arteria-data:/data" --entrypoint /bin/sh "$CDC_MC_IMAGE" -c 'rm -rf /data/*' >/dev/null
podman run --rm --network host -e "MINIO_PORT=${MINIO_PORT}" -v "${PROJECT}_arteria-backups:/backups" --entrypoint /bin/sh "$CDC_MC_IMAGE" -c \
  'mc alias set local http://127.0.0.1:${MINIO_PORT} minioadmin minioadmin >/dev/null && rm -rf /backups/restored && mc mirror --overwrite local/arteria-cdc-backups/arteria-snapshots /backups/restored' >/dev/null
SNAP_NAME="$(basename "$SNAP_PATH")"
[[ -n "$SNAP_NAME" ]] || fail "restored snapshot directory missing"
podman run --rm --user 0:0 -v "${PROJECT}_arteria-data:/data" -v "${PROJECT}_arteria-backups:/backups" --entrypoint /bin/sh "$CDC_MC_IMAGE" -c \
  "cp -a /backups/restored/${SNAP_NAME}/. /data/ && chmod -R a+rwX /data" >/dev/null
compose start arteria >/dev/null
wait_until 20 broker_ready || fail "broker did not become ready after restore"
wait_topic_at_least "$SQL_TOPIC" "$SQL_BEFORE_RESTORE" 15 || fail "SQL topic missing after restore"
wait_topic_at_least "$MONGO_TOPIC" "$MONGO_BEFORE_RESTORE" 15 || fail "Mongo topic missing after restore"

echo "==> Live Blood hydration tests"
if command -v blood >/dev/null 2>&1; then
  (cd "$ROOT" && ARTERIA_TEST="$BROKER" ARTERIA_TEST_KV="$KV" ARTERIA_TEST_TOKEN="$TOKEN" \
    ARTERIA_TEST_ADMIN="$ADMIN" ARTERIA_TEST_ADMIN_TOKEN="$ADMIN_TOKEN" \
    blood test hydrate/blood -k live) || fail "live Blood hydration tests failed"
else
  echo "SKIP: blood CLI not found"
fi

echo "==> T10 retention floor and arteria ctl replay"
if command -v blood >/dev/null 2>&1; then
  SUBS_JSON="$(ctl_subscriptions)"
  TOPICS_JSON="$(ctl_topics)"
  SUB_NAME="$(SUBS_JSON="$SUBS_JSON" TOPICS_JSON="$TOPICS_JSON" python3 - <<'PY'
import json, os, sys
subs = json.loads(os.environ["SUBS_JSON"])
topics = {t["name"]: t for t in json.loads(os.environ["TOPICS_JSON"])}
candidates = [s for s in subs if s.get("lag", 0) == 0 and s.get("delivered", 0) >= 1]
candidates.sort(key=lambda s: (0 if s.get("name", "").startswith("cdc.live-cdc-replay") else 1, s.get("name", "")))
for s in candidates:
    if not s.get("name", "").startswith("cdc.live-cdc"):
        continue
    ts = s.get("topics", [])
    if ts and all(topics.get(t, {}).get("min_age_ms", 0) > 0 for t in ts):
        print(s["name"])
        sys.exit(0)
sys.exit(1)
PY
)" || SUB_NAME=""
  [[ -n "$SUB_NAME" ]] || fail "no idle ACKed live subscription with min_age_ms retained for replay"
  REPLAY_JSON="$("$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" replay "$SUB_NAME" --earliest)"
  echo "$REPLAY_JSON" | SUB_NAME="$SUB_NAME" python3 -c '
import json, os, sys
r = json.load(sys.stdin)
assert r["subscription"] == os.environ["SUB_NAME"], r
assert r["earliest"] is True and len(r["streams"]) >= 1, r
print("replayed", r["subscription"], "streams", len(r["streams"]))
'
  SUBS_AFTER="$(ctl_subscriptions)"
  SUBS_AFTER="$SUBS_AFTER" SUB_NAME="$SUB_NAME" python3 - <<'PY'
import json, os, sys
subs = json.loads(os.environ["SUBS_AFTER"])
match = [s for s in subs if s["name"] == os.environ["SUB_NAME"]]
assert match and match[0]["lag"] >= 1, match
print("lag after replay:", match[0]["lag"])
PY
else
  echo "SKIP: blood CLI not found; no live subscription fixture for replay"
fi

echo "==> Data fidelity DB -> CDC -> Arteria -> C# client (live + snapshot)"
if command -v dotnet >/dev/null 2>&1; then
  (cd "$ROOT" && CDC_IT_PROJECT="$PROJECT" CDC_FIDELITY_USE_EXISTING=1 \
    CDC_TOKEN="$TOKEN" CDC_ADMIN_TOKEN="$ADMIN_TOKEN" ARTERIA_BIN="$ARTERIA_BIN" \
    bash tests/integration/scripts/run-fidelity.sh) \
    || fail "data fidelity test failed"
else
  echo "SKIP: dotnet not found"
fi

echo "==> Live C# hydration test"
if command -v dotnet >/dev/null 2>&1; then
  (cd "$ROOT" && CDC_LIVE_ARTERIA="$BROKER" CDC_LIVE_KV="$KV" CDC_LIVE_TOKEN="$TOKEN" \
    dotnet test hydrate/dotnet/Arteria.Cdc.Tests/Arteria.Cdc.Tests.csproj --nologo --filter Live_csharp) \
    || fail "live C# hydration test failed"
else
  echo "SKIP: dotnet not found"
fi

if [[ "${CDC_IT_SKIP_EXTENDED:-0}" != "1" ]]; then
  echo "==> Extended: live Wolverine + DLQ/redrive"
  if command -v dotnet >/dev/null 2>&1; then
    (cd "$ROOT" && CDC_IT_PROJECT="$PROJECT" CDC_IT_USE_EXISTING=1 \
      CDC_TOKEN="$TOKEN" CDC_ADMIN_TOKEN="$ADMIN_TOKEN" ARTERIA_BIN="$ARTERIA_BIN" \
      bash tests/integration/scripts/run-wolverine-dlq.sh) \
      || fail "live Wolverine/DLQ test failed"
  else
    echo "SKIP: dotnet not found"
  fi

  echo "==> Extended: MongoDB 286 retention gap fail-closed"
  (cd "$ROOT" && CDC_IT_PROJECT="$PROJECT" CDC_FIDELITY_USE_EXISTING=1 \
    CDC_TOKEN="$TOKEN" CDC_ADMIN_TOKEN="$ADMIN_TOKEN" ARTERIA_BIN="$ARTERIA_BIN" \
    bash tests/integration/scripts/run-mongo-retention.sh) \
    || fail "MongoDB retention-gap test failed"

  echo "==> Extended: Blood consumer broker-process restart"
  if command -v blood >/dev/null 2>&1; then
    (cd "$ROOT" && CDC_IT_PROJECT="${PROJECT}-blood-restart" \
      CDC_TOKEN="$TOKEN" CDC_ADMIN_TOKEN="$ADMIN_TOKEN" ARTERIA_BIN="$ARTERIA_BIN" \
      bash tests/integration/scripts/run-blood-broker-restart.sh) \
      || fail "Blood broker restart test failed"
  else
    echo "SKIP: blood CLI not found"
  fi

  echo "==> Extended: multi-node Arteria broker HA failover"
  (cd "$ROOT" && CDC_IT_PROJECT="${PROJECT}-broker-ha" \
    CDC_TOKEN="$TOKEN" CDC_ADMIN_TOKEN="$ADMIN_TOKEN" ARTERIA_BIN="$ARTERIA_BIN" \
    bash tests/integration/scripts/run-broker-ha.sh) \
    || fail "multi-node Arteria failover test failed"

  echo "==> Extended: embedded KV + blobd + deterministic ArteriaId"
  if command -v dotnet >/dev/null 2>&1; then
    (cd "$ROOT" && CDC_IT_PROJECT="$PROJECT" CDC_EMBEDDED_USE_EXISTING=1 \
      CDC_TOKEN="$TOKEN" CDC_ADMIN_TOKEN="$ADMIN_TOKEN" ARTERIA_BIN="$ARTERIA_BIN" \
      bash tests/integration/scripts/run-embedded-blobd.sh) \
      || fail "embedded KV/blobd/event-id test failed"
  else
    echo "SKIP: dotnet not found"
  fi

  echo "==> Extended: restore failure variants (older snapshot + corrupt/partial S3)"
  (cd "$ROOT" && CDC_IT_PROJECT="$PROJECT" CDC_RESTORE_USE_EXISTING=1 \
    CDC_TOKEN="$TOKEN" CDC_ADMIN_TOKEN="$ADMIN_TOKEN" ARTERIA_BIN="$ARTERIA_BIN" \
    bash tests/integration/scripts/run-restore-failures.sh) \
    || fail "restore failure variant test failed"
else
  echo "SKIP: CDC_IT_SKIP_EXTENDED=1"
fi

echo "==> Integration smoke passed"
