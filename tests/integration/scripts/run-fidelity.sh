#!/usr/bin/env bash
# End-to-end data fidelity check: generated SQL Server/MongoDB fixtures go through the real
# sources, CDC engine, Kvrocks offload, Arteria broker and C# hydration client; the test compares
# every delivered record field-for-field with the generated source values (including snapshots).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/deploy/compose/docker-compose.yml"
PROJECT="${CDC_IT_PROJECT:-cdc-fidelity}"
USE_EXISTING="${CDC_FIDELITY_USE_EXISTING:-0}"

export CDC_ARTERIA_PORT="${CDC_ARTERIA_PORT:-15680}"
export CDC_ARTERIA_ADMIN_PORT="${CDC_ARTERIA_ADMIN_PORT:-15681}"
export CDC_MONGO_IMAGE="${CDC_MONGO_IMAGE:-mongo:7}"
export CDC_MINIO_IMAGE="${CDC_MINIO_IMAGE:-minio/minio:latest}"
export CDC_MC_IMAGE="${CDC_MC_IMAGE:-minio/mc:latest}"
export CDC_MSSQL_PORT="${CDC_MSSQL_PORT:-1433}"
export CDC_MONGO_PORT="${CDC_MONGO_PORT:-27017}"
export CDC_KV_PORT="${CDC_KV_PORT:-6666}"
export CDC_MINIO_PORT="${CDC_MINIO_PORT:-9000}"
export CDC_MINIO_CONSOLE_PORT="${CDC_MINIO_CONSOLE_PORT:-9001}"
export CDC_SQL_METRICS_PORT="${CDC_SQL_METRICS_PORT:-9101}"
export CDC_MONGO_METRICS_PORT="${CDC_MONGO_METRICS_PORT:-9102}"

TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
ADMIN="127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}"
BROKER="127.0.0.1:${CDC_ARTERIA_PORT}"
KV="redis://127.0.0.1:${CDC_KV_PORT}"
SQL_TOPIC="cdc.siscred.dbo.Orders"
MONGO_TOPIC="cdc.mongo-it.orders"

compose() {
  podman compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

TMP_ROOT="${TMPDIR:-/tmp}"
mkdir -p "$TMP_ROOT"
TMP="$(mktemp -d "$TMP_ROOT/cdc-fidelity.XXXXXX")"
cleanup() {
  rm -rf "$TMP"
  if [[ "$USE_EXISTING" != "1" && "${CDC_FIDELITY_KEEP:-0}" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [[ "$USE_EXISTING" != "1" ]]; then
  echo "==> Up compose stack (project $PROJECT)"
  compose up -d --wait
fi

container_for() {
  local svc="$1"
  podman ps --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$svc" --format '{{.Names}}' | head -1
}

SQL_CDC="$(container_for arteria-cdc)"
MONGO_CDC="$(container_for arteria-cdc-mongo)"
MSSQL="$(container_for mssql)"
MONGO="$(container_for mongo)"
[[ -n "$SQL_CDC" && -n "$MONGO_CDC" && -n "$MSSQL" && -n "$MONGO" ]] \
  || fail "compose containers not found for project $PROJECT"

ARTERIA_BIN="${ARTERIA_BIN:-}"
if [[ -z "$ARTERIA_BIN" ]]; then
  if command -v arteria >/dev/null 2>&1; then
    ARTERIA_BIN="$(command -v arteria)"
  elif [[ -x "$ROOT/../arteria/arteria" ]]; then
    ARTERIA_BIN="$ROOT/../arteria/arteria"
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
  local topic="$1" minimum="$2" seconds="${3:-60}"
  local deadline=$((SECONDS + seconds)) count
  while (( SECONDS < deadline )); do
    count="$(messages_for "$(ctl_topics)" "$topic")"
    if (( count >= minimum )); then return 0; fi
    sleep 1
  done
  return 1
}

META_GET() {
  python3 - "$TMP/meta.json" "$1" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    print(json.load(f)[sys.argv[2]])
PY
}

RUN_ID="$(date +%s%N)"
SEED="${CDC_FIDELITY_SEED:-${RUN_ID}}"
SQL_SNAP_ID="mssql-fid-snap-${RUN_ID}"
MONGO_SNAP_ID="mongo-fid-snap-${RUN_ID}"
SQL_ID_BASE="${CDC_FIDELITY_SQL_ID_BASE:-$(SEED="$SEED" python3 - <<'PY'
import hashlib, os
seed = os.environ["SEED"].encode()
n = int.from_bytes(hashlib.sha256(seed + b":sql-id").digest()[:4], "big")
print(100_000_000 + (n % 500_000_000))
PY
)}"

SQL_BEFORE=0
MONGO_BEFORE=0
if [[ -n "$ARTERIA_BIN" ]]; then
  SQL_BEFORE="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
  MONGO_BEFORE="$(messages_for "$(ctl_topics)" "$MONGO_TOPIC")"
fi

echo "==> Generate fidelity fixture (seed=$SEED, sql_id_base=$SQL_ID_BASE)"
python3 "$ROOT/tests/integration/scripts/fidelity-fixture.py" \
  --seed "$SEED" \
  --sql-id-base "$SQL_ID_BASE" \
  --sql-snap-source "$SQL_SNAP_ID" \
  --mongo-snap-source "$MONGO_SNAP_ID" \
  --sql-out "$TMP/fixture.sql" \
  --mongo-out "$TMP/fixture.js" \
  --expected-out "$TMP/expected.json" \
  --meta-out "$TMP/meta.json"

echo "==> Seed SQL Server and MongoDB source data"
podman exec -i "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'ChangeMe_Cdc_12345!' \
  -d cdc_test -b < "$TMP/fixture.sql" >/dev/null
podman exec -i "$MONGO" mongosh --quiet --port 27017 cdc_test < "$TMP/fixture.js" >/dev/null

echo "==> Capture snapshots with one-off engine processes"
podman exec -e "ARTERIA_CDC_SOURCE_ID=${SQL_SNAP_ID}" -e "ARTERIA_CDC_METRICS_LISTEN=" \
  "$SQL_CDC" /usr/local/bin/arteria-cdc snapshot --config /etc/arteria-cdc/arteria-cdc.toml \
  --table dbo.Orders --once | grep 'done=true' >/dev/null
podman exec -e "ARTERIA_CDC_SOURCE_ID=${MONGO_SNAP_ID}" -e "ARTERIA_CDC_METRICS_LISTEN=" \
  "$MONGO_CDC" /usr/local/bin/arteria-cdc snapshot --config /etc/arteria-cdc/arteria-cdc.toml \
  --table orders --once | grep 'done=true' >/dev/null

SQL_LIVE="$(META_GET sqlLiveEvents)"
MONGO_LIVE="$(META_GET mongoLiveEvents)"
SQL_SNAP="$(META_GET sqlSnapshotEvents)"
MONGO_SNAP="$(META_GET mongoSnapshotEvents)"
if [[ -n "$ARTERIA_BIN" ]]; then
  echo "==> Wait for live and snapshot topics to receive fixture events"
  wait_topic_at_least "$SQL_TOPIC" "$((SQL_BEFORE + SQL_LIVE))" 60 \
    || fail "SQL live topic did not reach $((SQL_BEFORE + SQL_LIVE)) messages"
  wait_topic_at_least "$MONGO_TOPIC" "$((MONGO_BEFORE + MONGO_LIVE))" 60 \
    || fail "Mongo live topic did not reach $((MONGO_BEFORE + MONGO_LIVE)) messages"
  wait_topic_at_least "cdc.${SQL_SNAP_ID}.dbo.Orders" "$SQL_SNAP" 30 \
    || fail "SQL snapshot topic missing fixture rows"
  wait_topic_at_least "cdc.${MONGO_SNAP_ID}.orders" "$MONGO_SNAP" 30 \
    || fail "Mongo snapshot topic missing fixture docs"
fi

command -v dotnet >/dev/null 2>&1 || fail "dotnet is required for the client fidelity test"
echo "==> Deliver through Arteria + Kvrocks into C# hydration client and compare field-for-field"
(
  cd "$ROOT"
  CDC_FIDELITY_EXPECTED="$TMP/expected.json" \
  CDC_LIVE_ARTERIA="$BROKER" \
  CDC_LIVE_KV="$KV" \
  CDC_LIVE_TOKEN="$TOKEN" \
  dotnet test hydrate/dotnet/Arteria.Cdc.Tests/Arteria.Cdc.Tests.csproj --nologo \
    --filter "FullyQualifiedName~Live_data_fidelity_from_databases_arrives_in_csharp_consumer"
)

echo "==> Data fidelity test passed"
