#!/usr/bin/env bash
# Live single-node reliability + 300-table scale test for arteria-cdc.
#
# Covers the verification sections of docs/reliability-plan.md:
#   Phase 2: idle connection survival past 3 heartbeats, transient restarts of SQL Server,
#            MongoDB, Kvrocks and the Arteria broker during active CDC, and SIGTERM during a
#            broker outage (must exit promptly without advancing an unconfirmed checkpoint).
#   Phase 3: one multi-table engine over 300 SQL Server CDC tables sharing one ODBC connection,
#            lease, client and KV (per-table checkpoints, fair topic delivery), plus one MongoDB
#            database-watch engine over 300 collections sharing one cursor/resume token.
#
# Minimal compose stack (mssql, mongo, kvrocks) + the locally built hardened Arteria broker and
# arteria-cdc binaries mounted into local runtime images (no image rebuild / network pull needed).
#
# Overrides:
#   CDC_RELIABILITY_PROJECT       compose project (default cdc-rel-$$)
#   CDC_RELIABILITY_KEEP=1        keep containers/volumes/state for inspection
#   CDC_RELIABILITY_TABLES        SQL tables / Mongo collections (default 300)
#   CDC_RELIABILITY_IDLE_SECONDS  idle survival check (default 65)
#   CDC_RELIABILITY_TIMEOUT       per-wait timeout seconds (default 120)
#   CDC_RELIABILITY_SKIP_SCALE=1  run only the chaos/idle matrix
#   CDC_RELIABILITY_SKIP_CHAOS=1  run only the 300-table/collection scale test
#   CDC_ARTERIA_CDC_BIN           default $ROOT/main
#   ARTERIA_BIN                   default $ROOT/../arteria/arteria
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/deploy/compose/docker-compose.yml"
PROJECT="${CDC_RELIABILITY_PROJECT:-cdc-rel-$$}"
KEEP="${CDC_RELIABILITY_KEEP:-0}"
TABLES="${CDC_RELIABILITY_TABLES:-300}"
IDLE_SECONDS="${CDC_RELIABILITY_IDLE_SECONDS:-65}"
WAIT_SECONDS="${CDC_RELIABILITY_TIMEOUT:-120}"
SKIP_CHAOS="${CDC_RELIABILITY_SKIP_CHAOS:-0}"
SKIP_SCALE="${CDC_RELIABILITY_SKIP_SCALE:-0}"

export CDC_MSSQL_PORT="${CDC_MSSQL_PORT:-14339}"
export CDC_MONGO_PORT="${CDC_MONGO_PORT:-27039}"
export CDC_KV_PORT="${CDC_KV_PORT:-16669}"
export CDC_ARTERIA_PORT="${CDC_ARTERIA_PORT:-15780}"
export CDC_ARTERIA_ADMIN_PORT="${CDC_ARTERIA_ADMIN_PORT:-15781}"
export CDC_MONGO_IMAGE="${CDC_MONGO_IMAGE:-mongo:8.2.11}"
export CDC_MINIO_IMAGE="${CDC_MINIO_IMAGE:-pgsty/minio:latest}"
export CDC_MC_IMAGE="${CDC_MC_IMAGE:-pgsty/minio:latest}"

TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
ADMIN="127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}"
MSSQL_HOST="127.0.0.1:${CDC_MSSQL_PORT}"
MONGO_HOST="127.0.0.1:${CDC_MONGO_PORT}"
SA_PASSWORD="ChangeMe_Cdc_12345!"
SQL_DSN="Driver=FreeTDS;Server=mssql;Port=1433;Database=cdc_test;UID=sa;PWD=${SA_PASSWORD};TDS_Version=7.4;Encrypt=no;TrustServerCertificate=yes"
SQL_SCALE_DSN="Driver=FreeTDS;Server=mssql;Port=1433;Database=cdc_scale;UID=sa;PWD=${SA_PASSWORD};TDS_Version=7.4;Encrypt=no;TrustServerCertificate=yes"
MONGO_URI="mongodb://mongo:27017/?replicaSet=rs0"
RUN_ID="$(date +%s%N)"

TMP="$(mktemp -d "${TMPDIR:-/tmp}/cdc-reliability.XXXXXX")"
ENGINE_CONTAINERS=()
BROKER_CONTAINER=""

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
    sleep 0.5
  done
  return 1
}

image_exists() {
  local desired="$1" img
  while IFS= read -r img; do
    [[ "$img" == "$desired" ]] && return 0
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
  fail "no local arteria-cdc runtime image found; set CDC_ENGINE_IMAGE"
}

cleanup() {
  local status=$?
  for c in "${ENGINE_CONTAINERS[@]:-}"; do
    [[ -n "$c" ]] && podman rm -f "$c" >/dev/null 2>&1 || true
  done
  if [[ -n "$BROKER_CONTAINER" ]]; then
    podman rm -f "$BROKER_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [[ "$KEEP" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
    rm -rf "$TMP"
  else
    echo "kept project=$PROJECT tmp=$TMP"
  fi
  exit "$status"
}
trap cleanup EXIT

CDC_BIN="${CDC_ARTERIA_CDC_BIN:-$ROOT/main}"
ARTERIA_BIN="${ARTERIA_BIN:-$ROOT/../arteria/arteria}"
[[ -x "$CDC_BIN" ]] || fail "missing $CDC_BIN (run blood build arteria.cdc.main.main)"
[[ -x "$ARTERIA_BIN" ]] || fail "missing $ARTERIA_BIN (build ../arteria broker)"
CDC_BIN="$(realpath "$CDC_BIN")"
ARTERIA_BIN="$(realpath "$ARTERIA_BIN")"
resolve_engine_image

container_for() {
  local svc="$1"
  podman ps --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$svc" --format '{{.Names}}' | head -1
}

ctl_topics() {
  "$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" topics 2>/dev/null || true
}

topic_messages() {
  local wanted="$1"
  ctl_topics | python3 -c '
import json, sys
wanted = sys.argv[1]
try:
    data = json.load(sys.stdin)
except Exception:
    print(0); sys.exit(0)
for item in data:
    if item.get("name") == wanted:
        print(int(item.get("messages", 0))); sys.exit(0)
print(0)
' "$wanted" 2>/dev/null || echo 0
}

wait_topic_at_least() {
  local topic="$1" minimum="$2" seconds="${3:-$WAIT_SECONDS}"
  local deadline=$((SECONDS + seconds)) count
  while (( SECONDS < deadline )); do
    count="$(topic_messages "$topic")"
    if (( count >= minimum )); then return 0; fi
    sleep 0.5
  done
  return 1
}

wait_topic_exact() {
  local topic="$1" expected="$2" seconds="${3:-30}"
  local deadline=$((SECONDS + seconds)) count
  while (( SECONDS < deadline )); do
    count="$(topic_messages "$topic")"
    if (( count == expected )); then return 0; fi
    sleep 0.5
  done
  local got
  got="$(topic_messages "$topic")"
  echo "topic $topic count=$got expected=$expected" >&2
  return 1
}

prefix_delivered_count() {
  local prefix="$1"
  ctl_topics | python3 -c '
import json, sys
p = sys.argv[1]
try:
    data = json.load(sys.stdin)
except Exception:
    print(0); sys.exit(0)
print(sum(1 for item in data if item.get("name", "").startswith(p) and int(item.get("messages", 0)) >= 1))
' "$prefix" 2>/dev/null || echo 0
}

wait_prefix_delivered() {
  local prefix="$1" expected="$2" seconds="${3:-$WAIT_SECONDS}"
  local deadline=$((SECONDS + seconds)) count
  while (( SECONDS < deadline )); do
    count="$(prefix_delivered_count "$prefix")"
    if (( count >= expected )); then return 0; fi
    sleep 1
  done
  echo "prefix $prefix delivered=$count expected=$expected" >&2
  return 1
}

kv_get() {
  podman exec "$KVROCKS" redis-cli -p 6666 --raw GET "$1" 2>/dev/null | tr -d '\r'
}

kv_exists() {
  [[ "$(podman exec "$KVROCKS" redis-cli -p 6666 --raw EXISTS "$1" 2>/dev/null | tr -d '\r')" == "1" ]]
}

sql_exec() {
  local db="$1" sql="$2"
  podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -b -S localhost -U sa -P "$SA_PASSWORD" \
    -d "$db" -Q "$sql" >/dev/null
}

sql_ready() {
  podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" \
    -Q 'SELECT 1' >/dev/null 2>&1
}

sql_db_ready() {
  podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" \
    -d cdc_test -Q 'SELECT 1' >/dev/null 2>&1
}

mongo_ready() {
  podman exec "$MONGO" mongosh --quiet --port 27017 --eval 'db.hello().isWritablePrimary' 2>/dev/null | grep -q true
}

kv_ready() {
  podman exec "$KVROCKS" redis-cli -p 6666 ping 2>/dev/null | grep -q PONG
}

broker_ready() {
  curl -fsS "http://${ADMIN}/ready" >/dev/null 2>&1
}

write_base_config() {
  local cfg="$1" source_id="$2" kind="$3" connection="$4" extra_source="${5:-}" extra_pipeline="${6:-}"
  cat > "$cfg" <<EOF
[source]
id = "${source_id}"
kind = "${kind}"
connection = "${connection}"
${extra_source}

[arteria]
nodes = "arteria:5680"
token = "${TOKEN}"
topic_prefix = "cdc"

[kv]
kind = "resp"
endpoint = "redis://kvrocks:6666"

[pipeline]
inline_max_bytes = 65536
chunk_size = 262144
max_events = 64
max_bytes = 4194304
poll_wait_ms = 200
lease_ttl_ms = 30000
${extra_pipeline}

[state]
dir = "/state"

[metrics]
listen = "0.0.0.0:9100"

[log]
format = "logfmt"
level = "info"
EOF
}

# start_engine NAME CONFIG_PATH STATE_DIR METRICS_PORT -> container name
start_engine() {
  local name="$1" cfg="$2" state="$3" mport="$4"
  mkdir -p "$state"
  podman run -d --name "$name" --network "$NETWORK" --user 0:0 --security-opt label=disable \
    -v "${CDC_BIN}:/usr/local/bin/arteria-cdc:ro" \
    -v "${cfg}:/etc/arteria-cdc/arteria-cdc.toml:ro" \
    -v "${state}:/state" \
    -p "127.0.0.1:${mport}:9100" \
    -e "ARTERIA_CDC_ARTERIA_TOKEN=${TOKEN}" \
    --entrypoint /usr/local/bin/arteria-cdc "$ENGINE_IMAGE" \
    run --config /etc/arteria-cdc/arteria-cdc.toml >/dev/null
  ENGINE_CONTAINERS+=("$name")
  echo "$name"
}

wait_engine_ready() {
  local name="$1" source_id="$2" mport="$3" seconds="${4:-60}"
  wait_until "$seconds" bash -c "curl -fsS 'http://127.0.0.1:${mport}/health' >/dev/null 2>&1" \
    || { podman logs "$name" 2>&1 | tail -30 >&2; fail "engine $name metrics /health not ready"; }
  wait_until "$seconds" bash -c "podman exec '$KVROCKS' redis-cli -p 6666 --raw EXISTS 'cdc:v1:lease:${source_id}' | grep -q '^1$'" \
    || { podman logs "$name" 2>&1 | tail -30 >&2; fail "engine $name did not acquire lease for $source_id"; }
}

assert_running() {
  local name="$1"
  podman inspect -f '{{.State.Running}}' "$name" 2>/dev/null | grep -q true \
    || { podman logs "$name" 2>&1 | tail -40 >&2; fail "engine $name exited"; }
}

echo "==> Up minimal compose stack (project $PROJECT, ports mssql=$CDC_MSSQL_PORT mongo=$CDC_MONGO_PORT kv=$CDC_KV_PORT)"
compose up -d mssql mssql-init mongo mongo-init kvrocks
MSSQL="$(container_for mssql)"
MONGO="$(container_for mongo)"
KVROCKS="$(container_for kvrocks)"
[[ -n "$MSSQL" && -n "$MONGO" && -n "$KVROCKS" ]] || fail "compose services not found"
NETWORK="$(podman inspect "$MSSQL" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')"
[[ -n "$NETWORK" ]] || fail "cannot resolve compose network"
sql_init_ready() {
  podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" \
    -d cdc_test -Q "IF OBJECT_ID(N'cdc.dbo_Orders_CT', N'U') IS NULL THROW 50002, 'not ready', 1;" >/dev/null 2>&1
}
mongo_init_ready() {
  podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval 'if (db.orders.countDocuments() < 1) quit(1);' >/dev/null 2>&1
}
sql_chaos_ready() {
  sql_exec cdc_test "SET NOCOUNT ON; IF OBJECT_ID(N'cdc.dbo_ChaosOrders_CT', N'U') IS NULL THROW 50003, 'chaos capture table not ready', 1; IF sys.fn_cdc_get_max_lsn() IS NULL THROW 50004, 'no max lsn', 1;"
}
wait_until 90 sql_ready || fail "SQL Server did not become ready"
wait_until 90 mongo_ready || fail "MongoDB did not become ready"
wait_until 90 kv_ready || fail "Kvrocks did not become ready"
wait_until 90 sql_init_ready || fail "SQL Server init did not finish"
wait_until 90 mongo_init_ready || fail "MongoDB init did not finish"

echo "==> Start hardened Arteria broker from local binary"
BROKER_CONTAINER="${PROJECT}-arteria"
podman run -d --name "$BROKER_CONTAINER" --network "$NETWORK" --network-alias arteria --user 0:0 --security-opt label=disable \
  -p "127.0.0.1:${CDC_ARTERIA_PORT}:5680" -p "127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}:5681" \
  -e "ARTERIA_CONFIG=/etc/arteria-cdc/arteria.toml" \
  -e "ARTERIA_LISTEN=0.0.0.0:5680" -e "ARTERIA_ADMIN_LISTEN=0.0.0.0:5681" \
  -e "ARTERIA_DATA_DIR=/data" -e "ARTERIA_BACKUP_DIR=/backups" \
  -v "${ARTERIA_BIN}:/usr/local/bin/arteria:ro" \
  -v "${ROOT}/deploy/arteria.toml:/etc/arteria-cdc/arteria.toml:ro" \
  --entrypoint /usr/local/bin/arteria "$ENGINE_IMAGE" serve >/dev/null
wait_until 30 broker_ready || fail "broker did not become ready"
echo "    broker ready at $ADMIN"

if [[ "$SKIP_CHAOS" != "1" ]]; then
  echo "==> Phase 2: single-node chaos matrix + idle keepalive (${IDLE_SECONDS}s idle)"
  SQL_CHAOS_ID="rel_sql_${RUN_ID}"
  MONGO_CHAOS_ID="rel_mongo_${RUN_ID}"
  SQL_CHAOS_CFG="$TMP/sql-chaos.toml"
  MONGO_CHAOS_CFG="$TMP/mongo-chaos.toml"
  sql_exec cdc_test "IF OBJECT_ID(N'dbo.ChaosOrders', N'U') IS NULL CREATE TABLE dbo.ChaosOrders (id INT NOT NULL PRIMARY KEY, status NVARCHAR(64) NOT NULL, amount DECIMAL(18,4) NOT NULL, updated_at DATETIME2 NOT NULL); IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = N'dbo_ChaosOrders') EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'ChaosOrders', @role_name=NULL, @capture_instance=N'dbo_ChaosOrders', @supports_net_changes=0; EXEC sys.sp_cdc_change_job @job_type=N'capture', @pollinginterval=1, @maxtrans=1000, @maxscans=10;"
  wait_until 60 sql_chaos_ready || fail "SQL Server chaos capture table did not become ready"
  podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval 'if (!db.getCollectionNames().includes("chaos_orders")) db.createCollection("chaos_orders", {changeStreamPreAndPostImages:{enabled:true}});' >/dev/null
  write_base_config "$SQL_CHAOS_CFG" "$SQL_CHAOS_ID" sqlserver "$SQL_DSN" \
    'table = "dbo.ChaosOrders"
capture_instance = "dbo_ChaosOrders"
error_policy = "fail_fast"' ""
  write_base_config "$MONGO_CHAOS_CFG" "$MONGO_CHAOS_ID" mongodb "$MONGO_URI" \
    'mongo_database = "cdc_test"
mongo_collection = "chaos_orders"
error_policy = "fail_fast"' ""

  SQL_ENGINE="${PROJECT}-sql-chaos"
  MONGO_ENGINE="${PROJECT}-mongo-chaos"
  start_engine "$SQL_ENGINE" "$SQL_CHAOS_CFG" "$TMP/state-sql-chaos" 19101 >/dev/null
  start_engine "$MONGO_ENGINE" "$MONGO_CHAOS_CFG" "$TMP/state-mongo-chaos" 19102 >/dev/null
  wait_engine_ready "$SQL_ENGINE" "$SQL_CHAOS_ID" 19101
  wait_engine_ready "$MONGO_ENGINE" "$MONGO_CHAOS_ID" 19102

  SQL_TOPIC="cdc.${SQL_CHAOS_ID}.dbo.ChaosOrders"
  MONGO_TOPIC="cdc.${MONGO_CHAOS_ID}.chaos_orders"
  expected_sql=0
  expected_mongo=0

  echo "    initial events"
  sql_exec cdc_test "INSERT INTO dbo.ChaosOrders (id,status,amount,updated_at) VALUES (91001,N'initial',CAST('1.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());"
  podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval 'db.chaos_orders.insertOne({_id:91001,status:"initial"});' >/dev/null
  expected_sql=$((expected_sql + 1)); expected_mongo=$((expected_mongo + 1))
  wait_topic_at_least "$SQL_TOPIC" "$expected_sql" || fail "SQL initial event missing"
  wait_topic_at_least "$MONGO_TOPIC" "$expected_mongo" || fail "Mongo initial event missing"

  echo "    idle ${IDLE_SECONDS}s (> 3 heartbeat keepalive window)"
  sleep "$IDLE_SECONDS"
  sql_exec cdc_test "INSERT INTO dbo.ChaosOrders (id,status,amount,updated_at) VALUES (91002,N'after-idle',CAST('2.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());"
  podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval 'db.chaos_orders.insertOne({_id:91002,status:"after-idle"});' >/dev/null
  expected_sql=$((expected_sql + 1)); expected_mongo=$((expected_mongo + 1))
  wait_topic_at_least "$SQL_TOPIC" "$expected_sql" 30 || { podman logs "$SQL_ENGINE" 2>&1 | tail -30 >&2; fail "SQL idle keepalive failed"; }
  wait_topic_at_least "$MONGO_TOPIC" "$expected_mongo" 30 || fail "Mongo idle event missing"
  assert_running "$SQL_ENGINE"; assert_running "$MONGO_ENGINE"
  echo "    idle keepalive OK (SQL=$expected_sql Mongo=$expected_mongo)"

  echo "    restart SQL Server during active CDC"
  podman restart -t 30 "$MSSQL" >/dev/null
  wait_until 120 sql_ready || fail "SQL Server did not return after restart"
  wait_until 120 sql_db_ready || fail "SQL Server cdc_test database did not come online after restart"
  sql_exec cdc_test "INSERT INTO dbo.ChaosOrders (id,status,amount,updated_at) VALUES (91003,N'after-sql-restart',CAST('3.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());"
  expected_sql=$((expected_sql + 1))
  wait_topic_at_least "$SQL_TOPIC" "$expected_sql" 90 || { podman logs "$SQL_ENGINE" 2>&1 | tail -40 >&2; fail "SQL engine did not recover from SQL Server restart"; }
  assert_running "$SQL_ENGINE"
  echo "    SQL Server restart recovery OK"

  echo "    restart MongoDB during active CDC"
  podman restart "$MONGO" >/dev/null
  wait_until 90 mongo_ready || fail "MongoDB did not return after restart"
  podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval 'db.chaos_orders.insertOne({_id:91003,status:"after-mongo-restart"});' >/dev/null
  expected_mongo=$((expected_mongo + 1))
  wait_topic_at_least "$MONGO_TOPIC" "$expected_mongo" 90 || { podman logs "$MONGO_ENGINE" 2>&1 | tail -40 >&2; fail "Mongo engine did not recover from MongoDB restart"; }
  assert_running "$MONGO_ENGINE"
  echo "    MongoDB restart recovery OK"

  echo "    restart Kvrocks during active CDC"
  podman restart "$KVROCKS" >/dev/null
  wait_until 60 kv_ready || fail "Kvrocks did not return after restart"
  sql_exec cdc_test "INSERT INTO dbo.ChaosOrders (id,status,amount,updated_at) VALUES (91004,N'after-kv-restart',CAST('4.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());"
  podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval 'db.chaos_orders.insertOne({_id:91004,status:"after-kv-restart"});' >/dev/null
  expected_sql=$((expected_sql + 1)); expected_mongo=$((expected_mongo + 1))
  wait_topic_at_least "$SQL_TOPIC" "$expected_sql" 90 || { podman logs "$SQL_ENGINE" 2>&1 | tail -40 >&2; fail "SQL engine did not recover from Kvrocks restart"; }
  wait_topic_at_least "$MONGO_TOPIC" "$expected_mongo" 90 || fail "Mongo engine did not recover from Kvrocks restart"
  assert_running "$SQL_ENGINE"; assert_running "$MONGO_ENGINE"
  echo "    Kvrocks restart recovery OK"

  echo "    restart Arteria broker during active CDC"
  podman restart "$BROKER_CONTAINER" >/dev/null
  wait_until 60 broker_ready || fail "broker did not return after restart"
  sql_exec cdc_test "INSERT INTO dbo.ChaosOrders (id,status,amount,updated_at) VALUES (91005,N'after-broker-restart',CAST('5.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());"
  podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval 'db.chaos_orders.insertOne({_id:91005,status:"after-broker-restart"});' >/dev/null
  expected_sql=$((expected_sql + 1)); expected_mongo=$((expected_mongo + 1))
  wait_topic_at_least "$SQL_TOPIC" "$expected_sql" 90 || { podman logs "$SQL_ENGINE" 2>&1 | tail -40 >&2; fail "SQL engine did not resume after broker restart"; }
  wait_topic_at_least "$MONGO_TOPIC" "$expected_mongo" 90 || fail "Mongo engine did not resume after broker restart"
  assert_running "$SQL_ENGINE"; assert_running "$MONGO_ENGINE"
  echo "    broker restart recovery OK"

  echo "    SIGTERM during broker outage (SQL engine, unconfirmed checkpoint must not advance)"
  cp_before="$(kv_get "cdc:v1:checkpoint:${SQL_CHAOS_ID}")"
  podman stop "$BROKER_CONTAINER" >/dev/null
  wait_until 10 bash -c "! curl -fsS 'http://${ADMIN}/ready' >/dev/null 2>&1" || fail "broker did not stop"
  sql_exec cdc_test "INSERT INTO dbo.ChaosOrders (id,status,amount,updated_at) VALUES (91006,N'during-broker-outage',CAST('6.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());"
  sleep 2
  podman kill -s TERM "$SQL_ENGINE" >/dev/null
  wait_until 15 bash -c "! podman inspect -f '{{.State.Running}}' '$SQL_ENGINE' 2>/dev/null | grep -q true" \
    || { podman logs "$SQL_ENGINE" 2>&1 | tail -30 >&2; fail "SQL engine hung on SIGTERM during broker outage"; }
  echo "    SQL engine exited on SIGTERM (exit=$(podman inspect -f '{{.State.ExitCode}}' "$SQL_ENGINE" 2>/dev/null || echo unknown))"
  cp_after="$(kv_get "cdc:v1:checkpoint:${SQL_CHAOS_ID}")"
  [[ "$cp_after" == "$cp_before" ]] || fail "unconfirmed checkpoint advanced during broker outage: $cp_before -> $cp_after"
  echo "    checkpoint unchanged during outage OK"

  echo "    restart broker + SQL engine; outage event must replay with no loss"
  podman start "$BROKER_CONTAINER" >/dev/null
  wait_until 60 broker_ready || fail "broker did not restart after outage"
  podman rm -f "$SQL_ENGINE" >/dev/null 2>&1 || true
  start_engine "$SQL_ENGINE" "$SQL_CHAOS_CFG" "$TMP/state-sql-chaos" 19101 >/dev/null
  wait_engine_ready "$SQL_ENGINE" "$SQL_CHAOS_ID" 19101
  expected_sql=$((expected_sql + 1))
  wait_topic_at_least "$SQL_TOPIC" "$expected_sql" 90 || { podman logs "$SQL_ENGINE" 2>&1 | tail -40 >&2; fail "SQL engine did not replay outage event after restart"; }
  assert_running "$SQL_ENGINE"
  wait_topic_exact "$SQL_TOPIC" "$expected_sql" 20 || fail "SQL event count mismatch after outage/replay"
  wait_topic_exact "$MONGO_TOPIC" "$expected_mongo" 20 || fail "Mongo event count mismatch after chaos matrix"
  echo "    Phase 2 chaos matrix OK: SQL events=$expected_sql Mongo events=$expected_mongo"

  podman rm -f "$SQL_ENGINE" "$MONGO_ENGINE" >/dev/null 2>&1 || true
  ENGINE_CONTAINERS=()
fi

if [[ "$SKIP_SCALE" != "1" ]]; then
  [[ "$TABLES" -ge 1 ]] || fail "CDC_RELIABILITY_TABLES must be positive"
  echo "==> Phase 3: ${TABLES}-table SQL Server multi-table scale test"

  echo "    creating database cdc_scale, ${TABLES} tables and CDC capture instances"
  {
    cat <<SQL
IF DB_ID(N'cdc_scale') IS NULL CREATE DATABASE cdc_scale;
GO
ALTER DATABASE cdc_scale SET ALLOW_SNAPSHOT_ISOLATION ON;
GO
ALTER DATABASE cdc_scale SET READ_COMMITTED_SNAPSHOT ON;
GO
USE cdc_scale;
GO
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'cdc_scale' AND is_cdc_enabled = 1)
  EXEC sys.sp_cdc_enable_db;
GO
DECLARE @i INT = 0;
DECLARE @tbl sysname;
DECLARE @ci sysname;
DECLARE @ddl nvarchar(max);
WHILE @i < ${TABLES}
BEGIN
  SET @tbl = N'T' + RIGHT(N'000' + CAST(@i AS nvarchar(10)), 3);
  SET @ci = N'dbo_' + @tbl;
  SET @ddl = N'IF OBJECT_ID(N''dbo.' + @tbl + N''', N''U'') IS NULL CREATE TABLE dbo.' + QUOTENAME(@tbl) + N' (id INT NOT NULL PRIMARY KEY, v NVARCHAR(64) NOT NULL);';
  EXEC sp_executesql @ddl;
  IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = @ci)
    EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = @tbl, @role_name = NULL, @capture_instance = @ci, @supports_net_changes = 0;
  SET @i += 1;
END
GO
IF EXISTS (SELECT 1 FROM cdc.change_tables)
  EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 1, @maxtrans = 1000, @maxscans = 10;
GO
SQL
  } > "$TMP/create-scale.sql"
  podman exec -i "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -b -S localhost -U sa -P "$SA_PASSWORD" -i /dev/stdin < "$TMP/create-scale.sql" >/dev/null \
    || fail "failed to create SQL Server scale tables/CDC"

  SCALE_SQL_ID="scale_sql_${RUN_ID}"
  SCALE_SQL_CFG="$TMP/scale-sql.toml"
  python3 - "$SCALE_SQL_CFG" "$SCALE_SQL_ID" "$SQL_SCALE_DSN" "$TABLES" <<'PY'
import sys
cfg, source_id, dsn, n = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
with open(cfg, "w") as f:
    f.write(f'''[source]
id = "{source_id}"
kind = "sqlserver"
connection = "{dsn}"
error_policy = "quarantine_table"
metadata_refresh_cycles = 100
''')
    for i in range(n):
        t = f"T{i:03d}"
        f.write(f'\n[[source.tables]]\ntable = "dbo.{t}"\ncapture_instance = "dbo_{t}"\n')
    f.write('''
[arteria]
nodes = "arteria:5680"
token = "secret"
topic_prefix = "cdc"

[kv]
kind = "resp"
endpoint = "redis://kvrocks:6666"

[pipeline]
inline_max_bytes = 65536
chunk_size = 262144
max_events = 16
max_bytes = 4194304
poll_wait_ms = 200
lease_ttl_ms = 30000
topic_partitions = 1
topic_min_age_ms = 60000

[state]
dir = "/state"

[metrics]
listen = "0.0.0.0:9100"

[log]
format = "logfmt"
level = "info"
''')
PY

  SCALE_SQL_ENGINE="${PROJECT}-scale-sql"
  start_engine "$SCALE_SQL_ENGINE" "$SCALE_SQL_CFG" "$TMP/state-scale-sql" 19103 >/dev/null
  wait_engine_ready "$SCALE_SQL_ENGINE" "$SCALE_SQL_ID" 19103 120

  echo "    inserting one row into each of ${TABLES} tables"
  {
    cat <<SQL
USE cdc_scale;
GO
DECLARE @i INT = 0;
DECLARE @tbl sysname;
DECLARE @dml nvarchar(max);
WHILE @i < ${TABLES}
BEGIN
  SET @tbl = N'T' + RIGHT(N'000' + CAST(@i AS nvarchar(10)), 3);
  SET @dml = N'INSERT INTO dbo.' + QUOTENAME(@tbl) + N' (id, v) VALUES (1, N''scale'');';
  EXEC sp_executesql @dml;
  SET @i += 1;
END
GO
SQL
  } > "$TMP/insert-scale.sql"
  podman exec -i "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -b -S localhost -U sa -P "$SA_PASSWORD" -i /dev/stdin < "$TMP/insert-scale.sql" >/dev/null \
    || fail "failed to insert rows into scale tables"

  echo "    waiting for all ${TABLES} SQL topics to receive events"
  wait_prefix_delivered "cdc.${SCALE_SQL_ID}.dbo.T" "$TABLES" "$WAIT_SECONDS" \
    || { podman logs "$SCALE_SQL_ENGINE" 2>&1 | tail -60 >&2; fail "not all SQL scale topics received events"; }
  assert_running "$SCALE_SQL_ENGINE"
  ckpt_count="$(podman exec "$KVROCKS" redis-cli -p 6666 --raw KEYS "cdc:v1:checkpoint:${SCALE_SQL_ID}:*" 2>/dev/null | grep -c '^cdc:v1:checkpoint:' || true)"
  [[ "$ckpt_count" -eq "$TABLES" ]] || fail "expected ${TABLES} per-table SQL checkpoints, got $ckpt_count"
  curl -fsS "http://127.0.0.1:19103/metrics" | grep -q '^arteria_cdc_events_published_total ' || fail "SQL multi engine metrics missing"
  sql_fd="$(podman exec "$SCALE_SQL_ENGINE" sh -c 'ls /proc/1/fd 2>/dev/null | wc -l' | tr -d ' ')"
  broker_fd="$(podman exec "$BROKER_CONTAINER" sh -c 'ls /proc/1/fd 2>/dev/null | wc -l' | tr -d ' ')"
  echo "    SQL scale OK: ${TABLES} topics/topics + ${ckpt_count} per-table checkpoints; engine_fds=${sql_fd} broker_fds=${broker_fd}"

  podman rm -f "$SCALE_SQL_ENGINE" >/dev/null 2>&1 || true

  echo "==> Phase 3: ${TABLES}-collection MongoDB database-watch scale test"
  SCALE_MONGO_ID="scale_mongo_${RUN_ID}"
  SCALE_MONGO_DB="scale_mongo"
  podman exec "$MONGO" mongosh --quiet --port 27017 --eval \
    "const d=db.getSiblingDB('${SCALE_MONGO_DB}'); d.dropDatabase(); for (let i=0;i<${TABLES};i++){ const c='c'+String(i).padStart(3,'0'); d.createCollection(c,{changeStreamPreAndPostImages:{enabled:true}}); }" >/dev/null
  SCALE_MONGO_CFG="$TMP/scale-mongo.toml"
  python3 - "$SCALE_MONGO_CFG" "$SCALE_MONGO_ID" "$MONGO_URI" "$SCALE_MONGO_DB" "$TABLES" <<'PY'
import sys
cfg, source_id, uri, db, n = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5])
with open(cfg, "w") as f:
    f.write(f'''[source]
id = "{source_id}"
kind = "mongodb"
connection = "{uri}"
mongo_database = "{db}"
mongo_collection = "c000"
mongo_watch_database = true
error_policy = "quarantine_table"
''')
    for i in range(n):
        c = f"c{i:03d}"
        f.write(f'\n[[source.tables]]\ncollection = "{c}"\n')
    f.write('''
[arteria]
nodes = "arteria:5680"
token = "secret"
topic_prefix = "cdc"

[kv]
kind = "resp"
endpoint = "redis://kvrocks:6666"

[pipeline]
inline_max_bytes = 65536
chunk_size = 262144
max_events = 64
max_bytes = 4194304
poll_wait_ms = 200
lease_ttl_ms = 30000
topic_partitions = 1
topic_min_age_ms = 60000

[state]
dir = "/state"

[metrics]
listen = "0.0.0.0:9100"

[log]
format = "logfmt"
level = "info"
''')
PY

  SCALE_MONGO_ENGINE="${PROJECT}-scale-mongo"
  start_engine "$SCALE_MONGO_ENGINE" "$SCALE_MONGO_CFG" "$TMP/state-scale-mongo" 19104 >/dev/null
  wait_engine_ready "$SCALE_MONGO_ENGINE" "$SCALE_MONGO_ID" 19104 120

  echo "    inserting one document into each of ${TABLES} collections"
  python3 - "$TMP/insert-mongo.js" "$SCALE_MONGO_DB" "$TABLES" <<'PY'
import sys
path, db, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
with open(path, "w") as f:
    f.write(f"const d=db.getSiblingDB({db!r});\n")
    f.write(f"for (let i=0;i<{n};i++){{ const c='c'+String(i).padStart(3,'0'); d.getCollection(c).insertOne({{_id:1,v:'scale'}}); }}\n")
PY
  podman exec -i "$MONGO" mongosh --quiet --port 27017 < "$TMP/insert-mongo.js" >/dev/null

  echo "    waiting for all ${TABLES} MongoDB collection topics to receive events"
  wait_prefix_delivered "cdc.${SCALE_MONGO_ID}.c" "$TABLES" "$WAIT_SECONDS" \
    || { podman logs "$SCALE_MONGO_ENGINE" 2>&1 | tail -60 >&2; fail "not all Mongo scale topics received events"; }
  assert_running "$SCALE_MONGO_ENGINE"
  kv_exists "cdc:v1:checkpoint:${SCALE_MONGO_ID}" || fail "Mongo database-watch shared checkpoint missing"
  curl -fsS "http://127.0.0.1:19104/metrics" | grep -q '^arteria_cdc_events_published_total ' || fail "Mongo database-watch metrics missing"
  mongo_fd="$(podman exec "$SCALE_MONGO_ENGINE" sh -c 'ls /proc/1/fd 2>/dev/null | wc -l' | tr -d ' ')"
  echo "    Mongo scale OK: ${TABLES} collection topics over one database watch cursor/resume token; engine_fds=${mongo_fd}"

  podman rm -f "$SCALE_MONGO_ENGINE" >/dev/null 2>&1 || true
fi

echo "==> Reliability test passed (project=$PROJECT)"
