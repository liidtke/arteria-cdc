#!/usr/bin/env bash
# Live MongoDB retention-gap test for arteria-cdc.
#
# Exercises a real MongoDB Change Streams watch through libmongoc + the C shim + Blood source
# mapping, with MongoDB error 286 (ChangeStreamHistoryLost) injected by the server-side
# `failCommand` failpoint on the aggregate/getMore command for the test namespace. This is
# deterministic driver-error injection rather than a physical oplog rollover (the latter needs
# an oplog overwrite cycle and is not practical in a short integration test).
#
# Asserts that `arteria-cdc run --once`:
#   - exits non-zero and surfaces SourceError.RetentionGap,
#   - leaves cdc:v1:checkpoint:<source> byte-for-byte unchanged,
#   - publishes no messages to the source topic.
# It then disables the failpoint and verifies the pending event is captured from that same
# checkpoint, proving the fail-closed path did not corrupt or advance the resume position.
#
# Standalone by default (minimal compose services: mongo + mongo-init + kvrocks + arteria).
# Reuse an existing compose project with CDC_FIDELITY_USE_EXISTING=1 (or the alias
# CDC_MONGO_RETENTION_USE_EXISTING=1) and CDC_IT_PROJECT=<project>. Existing projects expect the
# same CDC_* port overrides used when the stack was started. If the reused mongo service was not
# started with enableTestCommands=1, the script starts a temporary test-only mongo sidecar on the
# existing compose network and removes it on exit (the compose broker/KV are still reused).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/deploy/compose/docker-compose.yml"
PROJECT="${CDC_IT_PROJECT:-cdc-mongo-retention}"
USE_EXISTING="${CDC_FIDELITY_USE_EXISTING:-${CDC_MONGO_RETENTION_USE_EXISTING:-0}}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FIXTURE="$SCRIPT_DIR/mongo-retention-fixture.js"

export CDC_ARTERIA_PORT="${CDC_ARTERIA_PORT:-15680}"
export CDC_ARTERIA_ADMIN_PORT="${CDC_ARTERIA_ADMIN_PORT:-15681}"
export CDC_MONGO_PORT="${CDC_MONGO_PORT:-27017}"
export CDC_KV_PORT="${CDC_KV_PORT:-6666}"
export CDC_MONGO_IMAGE="${CDC_MONGO_IMAGE:-mongo:8.2.11}"
export CDC_MINIO_IMAGE="${CDC_MINIO_IMAGE:-pgsty/minio:latest}"
export CDC_MC_IMAGE="${CDC_MC_IMAGE:-pgsty/minio:latest}"

TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
ADMIN="127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}"
RUN_ID="$(date +%s%N)"

COMPOSE_ARGS=(-p "$PROJECT" -f "$COMPOSE_FILE")
compose() {
  podman compose "${COMPOSE_ARGS[@]}" "$@"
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

container_for() {
  local svc="$1"
  podman ps --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$svc" --format '{{.Names}}' | head -1
}

TMP="$(mktemp -d "${TMPDIR:-/tmp}/cdc-mongo-retention.XXXXXX")"
BG_ENGINE=""
FG_ENGINE=""
TEMP_MONGO=""
FAILPOINT_ENABLED=0

disable_failpoint() {
  if [[ "$FAILPOINT_ENABLED" == "1" && -n "${MONGO:-}" ]]; then
    podman exec "$MONGO" mongosh --quiet --port 27017 --eval \
      'const r = db.getSiblingDB("admin").runCommand({configureFailPoint:"failCommand", mode:"off"}); if (!r.ok) { quit(1); }' \
      >/dev/null 2>&1 || true
    FAILPOINT_ENABLED=0
  fi
}

cleanup() {
  disable_failpoint
  if [[ -n "$FG_ENGINE" ]]; then
    podman rm -f "$FG_ENGINE" >/dev/null 2>&1 || true
  fi
  if [[ -n "$BG_ENGINE" ]]; then
    podman rm -f "$BG_ENGINE" >/dev/null 2>&1 || true
  fi
  if [[ -n "$TEMP_MONGO" ]]; then
    podman rm -f -v "$TEMP_MONGO" >/dev/null 2>&1 || true
  fi
  if [[ "$USE_EXISTING" != "1" && "${CDC_MONGO_RETENTION_KEEP:-0}" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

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
    count="$(messages_for "$(ctl_topics)" "$topic" || echo 0)"
    if (( count >= minimum )); then return 0; fi
    sleep 0.5
  done
  return 1
}

if [[ "$USE_EXISTING" != "1" ]]; then
  # Sensible failpoints (configureFailPoint) require MongoDB's test commands. Add that startup
  # parameter through a temporary compose override instead of modifying the checked-in compose
  # file. (An already-running reuse stack must have been started with the same parameter.)
  cat > "$TMP/compose-override.yml" <<'YAML'
services:
  mongo:
    command: ["--replSet", "rs0", "--bind_ip_all", "--setParameter", "enableTestCommands=1"]
YAML
  COMPOSE_ARGS+=(-f "$TMP/compose-override.yml")
  echo "==> Up minimal compose stack (project $PROJECT, ports mongo=$CDC_MONGO_PORT kv=$CDC_KV_PORT arteria=$CDC_ARTERIA_PORT)"
  compose up -d --wait mongo mongo-init kvrocks arteria
fi

MONGO="$(container_for mongo)"
KVROCKS="$(container_for kvrocks)"
ARTERIA="$(container_for arteria)"
[[ -n "$MONGO" && -n "$KVROCKS" && -n "$ARTERIA" ]] \
  || fail "compose containers not found for project $PROJECT"

NETWORK="$(podman inspect "$ARTERIA" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')"
[[ -n "$NETWORK" ]] || fail "cannot resolve compose network for project $PROJECT"

MONGO_HOST="mongo"
if [[ "$USE_EXISTING" == "1" ]]; then
  if ! podman exec "$MONGO" mongosh --quiet --port 27017 --eval \
    'const r=db.getSiblingDB("admin").runCommand({configureFailPoint:"failCommand",mode:"off"}); if (!r.ok) quit(1);' \
    >/dev/null 2>&1; then
    TEMP_MONGO="mongo-retention-sidecar-${RUN_ID}"
    echo "==> Reused mongo lacks test commands; starting temporary sidecar $TEMP_MONGO"
    podman run -d --name "$TEMP_MONGO" --network "$NETWORK" \
      "$CDC_MONGO_IMAGE" --replSet rs0 --bind_ip_all --setParameter enableTestCommands=1 >/dev/null
    wait_until 30 bash -c "podman exec '$TEMP_MONGO' mongosh --quiet --eval 'db.adminCommand({ping:1}).ok' >/dev/null 2>&1" \
      || fail "temporary MongoDB sidecar did not start"
    podman exec "$TEMP_MONGO" mongosh --quiet --eval \
      "try { rs.initiate({_id:'rs0',members:[{_id:0,host:'${TEMP_MONGO}:27017'}]}); } catch (e) {}" >/dev/null
    wait_until 30 bash -c "[[ \"\$(podman exec '$TEMP_MONGO' mongosh --quiet --eval 'db.hello().isWritablePrimary' 2>/dev/null)\" == 'true' ]]" \
      || fail "temporary MongoDB sidecar replica set did not become writable primary"
    MONGO="$TEMP_MONGO"
    MONGO_HOST="$TEMP_MONGO"
  fi
fi
MONGO_URI="mongodb://${MONGO_HOST}:27017/?replicaSet=rs0"

EXISTING_ENGINE="$(container_for arteria-cdc-mongo || true)"
if [[ -n "$EXISTING_ENGINE" ]]; then
  ENGINE_IMAGE="$(podman inspect "$EXISTING_ENGINE" --format '{{.Image}}')"
else
  ENGINE_IMAGE="${CDC_ENGINE_IMAGE:-arteria-cdc:local}"
fi
[[ -n "$ENGINE_IMAGE" ]] || fail "cannot resolve arteria-cdc engine image"

wait_until 30 bash -c "curl -fsS 'http://${ADMIN}/ready' >/dev/null 2>&1" \
  || fail "Arteria broker admin endpoint is not ready at $ADMIN"

SOURCE_ID="mongo-retention-${RUN_ID}"
DB_NAME="cdc_retention_${RUN_ID}"
COLL_NAME="events"
TOPIC="cdc.${SOURCE_ID}.${COLL_NAME}"

mongo_fixture() {
  local mode="$1"; shift
  local out rc
  set +e
  out="$(podman exec -i \
    -e "RET_MODE=$mode" \
    -e "RET_DB=$DB_NAME" \
    -e "RET_COLL=$COLL_NAME" \
    "$@" \
    "$MONGO" mongosh --quiet --port 27017 < "$FIXTURE" 2>&1)"
  rc=$?
  set -e
  if [[ "$rc" -ne 0 ]] || ! grep -q 'RET_FIXTURE_OK' <<<"$out"; then
    fail "MongoDB fixture mode $mode failed (rc=$rc): $out"
  fi
}

echo "==> Seed MongoDB collection ${DB_NAME}.${COLL_NAME}"
mongo_fixture seed >/dev/null

echo "==> Start a live engine stream to capture a real resume-token checkpoint"
BG_ENGINE="mongo-retention-seed-${RUN_ID}"
podman run -d --name "$BG_ENGINE" --network "$NETWORK" \
  --entrypoint /usr/local/bin/arteria-cdc \
  -e "ARTERIA_CDC_SOURCE_ID=${SOURCE_ID}" \
  -e "ARTERIA_CDC_SOURCE_KIND=mongodb" \
  -e "ARTERIA_CDC_ARTERIA_NODES=arteria:5680" \
  -e "ARTERIA_CDC_ARTERIA_TOKEN=${TOKEN}" \
  -e "ARTERIA_CDC_KV_ENDPOINT=redis://kvrocks:6666" \
  -e "ARTERIA_CDC_SOURCE_URL=${MONGO_URI}" \
  -e "ARTERIA_CDC_SOURCE_MONGO_DATABASE=${DB_NAME}" \
  -e "ARTERIA_CDC_SOURCE_MONGO_COLLECTION=${COLL_NAME}" \
  -e "ARTERIA_CDC_STATE_DIR=/tmp/state" \
  -e "ARTERIA_CDC_METRICS_LISTEN=" \
  -e "ARTERIA_CDC_LEASE_TTL_MS=5000" \
  -v "$ROOT/deploy/arteria-cdc.toml:/etc/arteria-cdc/arteria-cdc.toml:ro,z" \
  "$ENGINE_IMAGE" run --config /etc/arteria-cdc/arteria-cdc.toml >/dev/null

wait_until 15 bash -c "podman exec '$KVROCKS' redis-cli -p 6666 --raw exists 'cdc:v1:lease:${SOURCE_ID}' | grep -q '^1$'" \
  || { podman logs "$BG_ENGINE" 2>&1 | tail -30 >&2; fail "engine did not acquire its lease"; }

# Insert after the lease so the watch is live (or becomes live within this short loop); keep
# inserting until one real change event is captured and checkpointed.
CAPTURED=0
for i in $(seq 1 12); do
  sleep 0.5
  mongo_fixture insert -e "RET_DOC_ID=$((100 + i))" -e "RET_STATUS=checkpoint-seed" >/dev/null
  sleep 1
  COUNT="$(messages_for "$(ctl_topics)" "$TOPIC" 2>/dev/null || echo 0)"
  CP_EXISTS="$(podman exec "$KVROCKS" redis-cli -p 6666 --raw exists "cdc:v1:checkpoint:${SOURCE_ID}" | tr -d '\r')"
  if (( COUNT >= 1 )) && [[ "$CP_EXISTS" == "1" ]]; then
    CAPTURED=1
    break
  fi
done
if [[ "$CAPTURED" != "1" ]]; then
  podman logs "$BG_ENGINE" 2>&1 | tail -30 >&2
  fail "engine did not capture a live event and persist a checkpoint"
fi

podman stop -t 5 "$BG_ENGINE" >/dev/null 2>&1 || true
podman rm -f "$BG_ENGINE" >/dev/null 2>&1 || true
BG_ENGINE=""
wait_until 10 bash -c "! podman exec '$KVROCKS' redis-cli -p 6666 --raw exists 'cdc:v1:lease:${SOURCE_ID}' | tr -d '\r' | grep -q '^1$'" \
  || fail "background engine did not release its lease"

CHECKPOINT_BEFORE="$TMP/checkpoint-before.json"
podman exec "$KVROCKS" redis-cli -p 6666 --raw GET "cdc:v1:checkpoint:${SOURCE_ID}" > "$CHECKPOINT_BEFORE"
grep -q '"kind":"mongo_db"' "$CHECKPOINT_BEFORE" || fail "checkpoint is not a MongoDB resume position"
grep -q '"resume_token"' "$CHECKPOINT_BEFORE" || fail "checkpoint has no resume token"
HASH_BEFORE="$(sha256sum "$CHECKPOINT_BEFORE" | awk '{print $1}')"
TOPIC_BEFORE="$(messages_for "$(ctl_topics)" "$TOPIC")"
echo "checkpoint before: $(cat "$CHECKPOINT_BEFORE")"
echo "topic messages before: $TOPIC_BEFORE"

# Queue work behind the checkpoint so a broken engine would advance it / publish.
mongo_fixture insert -e "RET_DOC_ID=900" -e "RET_STATUS=pending-after-checkpoint" >/dev/null

echo "==> Inject MongoDB error 286 (ChangeStreamHistoryLost) via server failCommand failpoint"
mongo_fixture enable-286 >/dev/null
FAILPOINT_ENABLED=1

FG_ENGINE="mongo-retention-gap-${RUN_ID}"
set +e
GAP_OUT="$(timeout 30 podman run --rm --name "$FG_ENGINE" --network "$NETWORK" \
  --entrypoint /usr/local/bin/arteria-cdc \
  -e "ARTERIA_CDC_SOURCE_ID=${SOURCE_ID}" \
  -e "ARTERIA_CDC_SOURCE_KIND=mongodb" \
  -e "ARTERIA_CDC_ARTERIA_NODES=arteria:5680" \
  -e "ARTERIA_CDC_ARTERIA_TOKEN=${TOKEN}" \
  -e "ARTERIA_CDC_KV_ENDPOINT=redis://kvrocks:6666" \
  -e "ARTERIA_CDC_SOURCE_URL=${MONGO_URI}" \
  -e "ARTERIA_CDC_SOURCE_MONGO_DATABASE=${DB_NAME}" \
  -e "ARTERIA_CDC_SOURCE_MONGO_COLLECTION=${COLL_NAME}" \
  -e "ARTERIA_CDC_STATE_DIR=/tmp/state" \
  -e "ARTERIA_CDC_METRICS_LISTEN=" \
  -e "ARTERIA_CDC_LEASE_TTL_MS=5000" \
  -v "$ROOT/deploy/arteria-cdc.toml:/etc/arteria-cdc/arteria-cdc.toml:ro,z" \
  "$ENGINE_IMAGE" run --config /etc/arteria-cdc/arteria-cdc.toml --once 2>&1)"
GAP_RC=$?
set -e
FG_ENGINE=""
disable_failpoint

if [[ "$GAP_RC" -eq 0 ]]; then
  fail "run --once succeeded despite injected 286: $GAP_OUT"
fi
if ! grep -q 'RetentionGap' <<<"$GAP_OUT"; then
  fail "run --once failed without surfacing RetentionGap (rc=$GAP_RC): $GAP_OUT"
fi
echo "run --once failed as expected (rc=$GAP_RC): $GAP_OUT"

CHECKPOINT_AFTER="$TMP/checkpoint-after.json"
podman exec "$KVROCKS" redis-cli -p 6666 --raw GET "cdc:v1:checkpoint:${SOURCE_ID}" > "$CHECKPOINT_AFTER"
HASH_AFTER="$(sha256sum "$CHECKPOINT_AFTER" | awk '{print $1}')"
[[ "$HASH_BEFORE" == "$HASH_AFTER" ]] \
  || fail "checkpoint changed on RetentionGap: before=$(cat "$CHECKPOINT_BEFORE") after=$(cat "$CHECKPOINT_AFTER")"
TOPIC_AFTER="$(messages_for "$(ctl_topics)" "$TOPIC")"
[[ "$TOPIC_AFTER" -eq "$TOPIC_BEFORE" ]] \
  || fail "topic published messages on RetentionGap: before=$TOPIC_BEFORE after=$TOPIC_AFTER"
echo "checkpoint unchanged (sha256=$HASH_BEFORE), topic messages unchanged ($TOPIC_AFTER)"

echo "==> Disable failpoint and verify the pending event resumes from the same checkpoint"
FG_ENGINE="mongo-retention-recover-${RUN_ID}"
RECOVER_OUT="$(timeout 30 podman run --rm --name "$FG_ENGINE" --network "$NETWORK" \
  --entrypoint /usr/local/bin/arteria-cdc \
  -e "ARTERIA_CDC_SOURCE_ID=${SOURCE_ID}" \
  -e "ARTERIA_CDC_SOURCE_KIND=mongodb" \
  -e "ARTERIA_CDC_ARTERIA_NODES=arteria:5680" \
  -e "ARTERIA_CDC_ARTERIA_TOKEN=${TOKEN}" \
  -e "ARTERIA_CDC_KV_ENDPOINT=redis://kvrocks:6666" \
  -e "ARTERIA_CDC_SOURCE_URL=${MONGO_URI}" \
  -e "ARTERIA_CDC_SOURCE_MONGO_DATABASE=${DB_NAME}" \
  -e "ARTERIA_CDC_SOURCE_MONGO_COLLECTION=${COLL_NAME}" \
  -e "ARTERIA_CDC_STATE_DIR=/tmp/state" \
  -e "ARTERIA_CDC_METRICS_LISTEN=" \
  -e "ARTERIA_CDC_LEASE_TTL_MS=5000" \
  -v "$ROOT/deploy/arteria-cdc.toml:/etc/arteria-cdc/arteria-cdc.toml:ro,z" \
  "$ENGINE_IMAGE" run --config /etc/arteria-cdc/arteria-cdc.toml --once 2>&1)"
FG_ENGINE=""
echo "$RECOVER_OUT"
wait_topic_at_least "$TOPIC" "$((TOPIC_BEFORE + 1))" 15 \
  || fail "engine did not capture the pending event after disabling the failpoint"
HASH_RECOVER="$(podman exec "$KVROCKS" redis-cli -p 6666 --raw GET "cdc:v1:checkpoint:${SOURCE_ID}" | sha256sum | awk '{print $1}')"
[[ "$HASH_RECOVER" != "$HASH_BEFORE" ]] \
  || fail "checkpoint did not advance after successful recovery run"

podman exec "$KVROCKS" redis-cli -p 6666 DEL \
  "cdc:v1:checkpoint:${SOURCE_ID}" "cdc:v1:lease:${SOURCE_ID}" >/dev/null
podman exec "$MONGO" mongosh --quiet --port 27017 --eval \
  "db.getSiblingDB('${DB_NAME}').dropDatabase()" >/dev/null

echo "MongoDB retention-gap test passed (286 -> RetentionGap, checkpoint unchanged, no publish)"
