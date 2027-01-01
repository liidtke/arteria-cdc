#!/usr/bin/env bash
# Max-throughput benchmark for the 300-table multi-table SQL Server engine format.
#
# Creates 300 CDC-enabled tables in one database, runs one multi-table arteria-cdc engine
# (one shared ODBC connection/lease/broker client/KV) against a single-node Arteria broker and
# Kvrocks, and measures confirmed messages/sec from `arteria_cdc_events_published_total`:
#   - default sustained mode keeps a closed-loop full load running for 5 minutes
#     (CDC_BENCH_DURATION_SECONDS=300), with bounded unconfirmed backlog, then drains;
#   - CDC_BENCH_MODE=preload loads a fixed rows/table workload, waits for SQL CDC capture, then
#     starts the engine to measure a clean drain burst.
#
# Output: JSON summary on stdout (and optional CDC_BENCH_OUTPUT file).
# Overrides:
#   CDC_BENCH_MODE              sustained (default) | preload
#   CDC_BENCH_TABLES            default 300
#   CDC_BENCH_ROWS_PER_TABLE    preload rows/table (default 100)
#   CDC_BENCH_DURATION_SECONDS  sustained full-load duration (default 300 = 5 minutes)
#   CDC_BENCH_BATCH_ROWS_PER_TABLE sustained rows per table per round (default 30)
#   CDC_BENCH_MAX_BACKLOG       sustained closed-loop unconfirmed backlog cap (default 300000)
#   CDC_BENCH_MAX_EVENTS        engine pipeline.max_events per tick budget (default 6000)
#   CDC_BENCH_POLL_WAIT_MS      engine idle poll wait (default 25)
#   CDC_BENCH_TIMEOUT           drain timeout seconds (default 240)
#   CDC_BENCH_PROJECT           compose project (default cdc-bench300-$$)
#   CDC_BENCH_KEEP=1            keep containers/volumes
#   CDC_ARTERIA_CDC_BIN         default $ROOT/main
#   ARTERIA_BIN                 default $ROOT/../arteria/arteria
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/deploy/compose/docker-compose.yml"
PROJECT="${CDC_BENCH_PROJECT:-cdc-bench300-$$}"
KEEP="${CDC_BENCH_KEEP:-0}"
TABLES="${CDC_BENCH_TABLES:-300}"
ROWS_PER_TABLE="${CDC_BENCH_ROWS_PER_TABLE:-100}"
MAX_EVENTS="${CDC_BENCH_MAX_EVENTS:-6000}"
POLL_WAIT_MS="${CDC_BENCH_POLL_WAIT_MS:-25}"
DRAIN_TIMEOUT="${CDC_BENCH_TIMEOUT:-240}"
OUTPUT="${CDC_BENCH_OUTPUT:-}"

export CDC_MSSQL_PORT="${CDC_MSSQL_PORT:-14349}"
export CDC_MONGO_PORT="${CDC_MONGO_PORT:-27049}"
export CDC_KV_PORT="${CDC_KV_PORT:-16679}"
export CDC_ARTERIA_PORT="${CDC_ARTERIA_PORT:-15790}"
export CDC_ARTERIA_ADMIN_PORT="${CDC_ARTERIA_ADMIN_PORT:-15791}"
export CDC_MONGO_IMAGE="${CDC_MONGO_IMAGE:-mongo:8.2.11}"
export CDC_MINIO_IMAGE="${CDC_MINIO_IMAGE:-pgsty/minio:latest}"
export CDC_MC_IMAGE="${CDC_MC_IMAGE:-pgsty/minio:latest}"

TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
ADMIN="127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}"
SA_PASSWORD="ChangeMe_Cdc_12345!"
SQL_DSN="Driver=FreeTDS;Server=mssql;Port=1433;Database=cdc_bench;UID=sa;PWD=${SA_PASSWORD};TDS_Version=7.4;Encrypt=no;TrustServerCertificate=yes"
RUN_ID="$(date +%s%N)"

TMP="$(mktemp -d "${TMPDIR:-/tmp}/cdc-bench300.XXXXXX")"
ENGINE_NAME=""
BROKER_NAME=""

compose() {
  podman compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

wait_until() {
  local seconds="$1"; shift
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
  [[ -n "$ENGINE_NAME" ]] && podman rm -f "$ENGINE_NAME" >/dev/null 2>&1 || true
  [[ -n "$BROKER_NAME" ]] && podman rm -f "$BROKER_NAME" >/dev/null 2>&1 || true
  if [[ "$KEEP" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
    rm -rf "$TMP"
  else
    echo "kept project=$PROJECT tmp=$TMP" >&2
  fi
  exit "$status"
}
trap cleanup EXIT

CDC_BIN="${CDC_ARTERIA_CDC_BIN:-$ROOT/main}"
ARTERIA_BIN="${ARTERIA_BIN:-$ROOT/../arteria/arteria}"
[[ -x "$CDC_BIN" ]] || fail "missing $CDC_BIN"
[[ -x "$ARTERIA_BIN" ]] || fail "missing $ARTERIA_BIN"
CDC_BIN="$(realpath "$CDC_BIN")"
ARTERIA_BIN="$(realpath "$ARTERIA_BIN")"
resolve_engine_image

container_for() {
  podman ps --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$1" --format '{{.Names}}' | head -1
}

sql_ready() {
  podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" -Q 'SELECT 1' >/dev/null 2>&1
}
redis_ready() {
  podman exec "$KVROCKS" redis-cli -p 6666 ping 2>/dev/null | grep -q PONG
}
broker_ready() {
  curl -fsS "http://${ADMIN}/ready" >/dev/null 2>&1
}
metric_published() {
  curl -fsS "http://127.0.0.1:${METRICS_PORT}/metrics" 2>/dev/null \
    | awk '$1 == "arteria_cdc_events_published_total" { print $2; exit }' || echo 0
}

echo "==> Starting minimal stack (project $PROJECT)" >&2
compose up -d mssql mssql-init mongo mongo-init kvrocks >&2
MSSQL="$(container_for mssql)"
MONGO="$(container_for mongo)"
KVROCKS="$(container_for kvrocks)"
[[ -n "$MSSQL" && -n "$MONGO" && -n "$KVROCKS" ]] || fail "compose services not found"
NETWORK="$(podman inspect "$MSSQL" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')"
[[ -n "$NETWORK" ]] || fail "cannot resolve compose network"
wait_until 120 sql_ready || fail "SQL Server not ready"
wait_until 60 redis_ready || fail "Kvrocks not ready"
# Wait for mssql-init to finish (creates cdc_test and confirms CDC capture job alive).
wait_until 240 bash -c "podman exec '$MSSQL' /opt/mssql-tools18/bin/sqlcmd -C -b -S localhost -U sa -P '${SA_PASSWORD}' -d cdc_test -Q \"IF OBJECT_ID(N'cdc.dbo_Orders_CT', N'U') IS NULL THROW 50001, 'init', 1;\" >/dev/null 2>&1" \
  || fail "mssql-init did not finish"

echo "==> Starting hardened broker and 300-table benchmark engine" >&2
BROKER_NAME="${PROJECT}-arteria"
podman run -d --name "$BROKER_NAME" --network "$NETWORK" --network-alias arteria --user 0:0 --security-opt label=disable \
  -p "127.0.0.1:${CDC_ARTERIA_PORT}:5680" -p "127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}:5681" \
  -e "ARTERIA_CONFIG=/etc/arteria-cdc/arteria.toml" \
  -e "ARTERIA_LISTEN=0.0.0.0:5680" -e "ARTERIA_ADMIN_LISTEN=0.0.0.0:5681" \
  -e "ARTERIA_DATA_DIR=/data" -e "ARTERIA_BACKUP_DIR=/backups" \
  -v "${ARTERIA_BIN}:/usr/local/bin/arteria:ro" \
  -v "${ROOT}/deploy/arteria.toml:/etc/arteria-cdc/arteria.toml:ro" \
  --entrypoint /usr/local/bin/arteria "$ENGINE_IMAGE" serve >/dev/null
wait_until 30 broker_ready || fail "broker did not become ready"

DB="cdc_bench"
{
  cat <<SQL
IF DB_ID(N'${DB}') IS NULL CREATE DATABASE ${DB};
GO
ALTER DATABASE ${DB} SET ALLOW_SNAPSHOT_ISOLATION ON;
GO
ALTER DATABASE ${DB} SET READ_COMMITTED_SNAPSHOT ON;
GO
USE ${DB};
GO
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'${DB}' AND is_cdc_enabled = 1)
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
} > "$TMP/create.sql"
echo "    creating ${TABLES} CDC tables in ${DB}" >&2
podman exec -i "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -b -S localhost -U sa -P "$SA_PASSWORD" -i /dev/stdin < "$TMP/create.sql" >/dev/null \
  || fail "failed to create benchmark tables"

SOURCE_ID="bench_sql_${RUN_ID}"
CFG="$TMP/bench.toml"
python3 - "$CFG" "$SOURCE_ID" "$SQL_DSN" "$TABLES" "$MAX_EVENTS" "$POLL_WAIT_MS" <<'PY'
import sys
cfg, source_id, dsn, n, max_events, poll_wait = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6])
with open(cfg, "w") as f:
    f.write(f'''[source]
id = "{source_id}"
kind = "sqlserver"
connection = "{dsn}"
error_policy = "quarantine_table"
metadata_refresh_cycles = 100000
''')
    for i in range(n):
        t = f"T{i:03d}"
        f.write(f'\n[[source.tables]]\ntable = "dbo.{t}"\ncapture_instance = "dbo_{t}"\n')
    f.write(f'''
[arteria]
nodes = "arteria:5680"
token = "{source_id}"
topic_prefix = "cdc"

[kv]
kind = "resp"
endpoint = "redis://kvrocks:6666"

[pipeline]
inline_max_bytes = 65536
chunk_size = 262144
max_events = {max_events}
max_bytes = 67108864
poll_wait_ms = {poll_wait}
lease_ttl_ms = 30000
topic_partitions = 1
topic_min_age_ms = 0

[state]
dir = "/state"

[metrics]
listen = "0.0.0.0:9100"

[log]
format = "logfmt"
level = "warn"
''')
PY
# Token in config must match broker "secret" token.
sed -i "s/^token = \"${SOURCE_ID}\"/token = \"${TOKEN}\"/" "$CFG"

METRICS_PORT=19120
MODE="${CDC_BENCH_MODE:-sustained}"
DURATION_SECONDS="${CDC_BENCH_DURATION_SECONDS:-300}"
MAX_BACKLOG="${CDC_BENCH_MAX_BACKLOG:-300000}"
BATCH_ROWS="${CDC_BENCH_BATCH_ROWS_PER_TABLE:-30}"

mkdir -p "$TMP/state"
ENGINE_NAME="${PROJECT}-engine"

start_engine() {
  engine_start_ms="$(python3 -c 'import time; print(int(time.time()*1000))')"
  podman run -d --name "$ENGINE_NAME" --network "$NETWORK" --user 0:0 --security-opt label=disable \
    -v "${CDC_BIN}:/usr/local/bin/arteria-cdc:ro" \
    -v "${CFG}:/etc/arteria-cdc/arteria-cdc.toml:ro" \
    -v "${TMP}/state:/state" \
    -p "127.0.0.1:${METRICS_PORT}:9100" \
    --entrypoint /usr/local/bin/arteria-cdc "$ENGINE_IMAGE" run --config /etc/arteria-cdc/arteria-cdc.toml >/dev/null
  wait_until 120 bash -c "curl -fsS 'http://127.0.0.1:${METRICS_PORT}/health' >/dev/null 2>&1" \
    || { podman logs "$ENGINE_NAME" >&2 || true; fail "engine health not ready"; }
  wait_until 120 bash -c "podman exec '$KVROCKS' redis-cli -p 6666 --raw EXISTS 'cdc:v1:lease:${SOURCE_ID}' | grep -q '^1$'" \
    || { podman logs "$ENGINE_NAME" >&2 || true; fail "engine lease not acquired"; }
}

# Starts a metrics poller in the background. It polls until the file `$3.target` exists and the
# published counter reaches the target (or timeout), writing samples to `$3`.
start_poller() {
  local files_base="$1" target_path="$2" poll_timeout="${3:-$DRAIN_TIMEOUT}"
  python3 - "$METRICS_PORT" "$poll_timeout" "$files_base" "$target_path" <<'PY' &
import json, os, sys, time, urllib.request
port, timeout, out, target_path = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4]
url = f"http://127.0.0.1:{port}/metrics"
samples = []
start_abs = time.time() * 1000.0
deadline = start_abs + timeout * 1000.0
target = None
def read():
    try:
        with urllib.request.urlopen(url, timeout=1) as r:
            for line in r.read().decode().splitlines():
                if line.startswith("arteria_cdc_events_published_total "):
                    return float(line.split()[1])
    except Exception:
        pass
    return None
last = 0.0
while True:
    now_abs = time.time() * 1000.0
    v = read()
    if v is not None:
        last = v
        samples.append([round(now_abs - start_abs, 1), v])
    if target is None and os.path.exists(target_path):
        try:
            target = int(open(target_path).read().strip())
        except Exception:
            target = None
    if target is not None and last >= target:
        break
    if now_abs >= deadline:
        break
    time.sleep(0.05)
with open(out, "w") as f:
    json.dump({"startMs": start_abs, "endMs": time.time() * 1000.0, "last": last, "target": target, "samples": samples}, f)
PY
  POLL_PID=$!
}

verify_topics_and_checkpoints() {
  local total="$1"
  local published
  published="$(metric_published)"
  [[ "${published%.*}" -ge "$total" ]] || fail "published metric ${published} < ${total}"
  ckpt_count="$(podman exec "$KVROCKS" redis-cli -p 6666 --raw KEYS "cdc:v1:checkpoint:${SOURCE_ID}:*" 2>/dev/null | grep -c '^cdc:v1:checkpoint:' || true)"
  [[ "$ckpt_count" -eq "$TABLES" ]] || fail "expected ${TABLES} per-table checkpoints, got $ckpt_count"
  "$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" topics 2>/dev/null | python3 -c '
import json, sys
prefix = sys.argv[1]
data = json.load(sys.stdin)
msgs = sum(int(x.get("messages", 0)) for x in data if x.get("name", "").startswith(prefix))
topics = sum(1 for x in data if x.get("name", "").startswith(prefix) and int(x.get("messages", 0)) > 0)
print(f"{topics} {msgs}")
' "cdc.${SOURCE_ID}.dbo.T" > "$TMP/topics.txt"
  read -r delivered_topics delivered_msgs < "$TMP/topics.txt"
  [[ "$delivered_topics" -eq "$TABLES" ]] || fail "expected ${TABLES} delivered topics, got $delivered_topics"
  [[ "$delivered_msgs" -eq "$total" ]] || fail "expected ${total} stored messages, got $delivered_msgs"
}

if [[ "$MODE" == "preload" ]]; then
  TOTAL=$((TABLES * ROWS_PER_TABLE))
  echo "    benchmark workload: ${TABLES} tables x ${ROWS_PER_TABLE} rows = ${TOTAL} CDC events (preload mode)" >&2
  {
    echo "SET NOCOUNT ON;"
    for ((i=0; i<TABLES; i++)); do
      t="$(printf 'T%03d' "$i")"
      cat <<SQL
WITH n AS (SELECT TOP (${ROWS_PER_TABLE}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS r FROM sys.all_objects a CROSS JOIN sys.all_objects b)
INSERT INTO dbo.[${t}] (id, v) SELECT r, N'bench' FROM n;
SQL
    done
  } > "$TMP/insert.sql"
  ct_row_sum() {
    podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" -d "$DB" -h -1 -W -Q \
      "SET NOCOUNT ON; SELECT COALESCE(SUM(ps.row_count),0) FROM sys.dm_db_partition_stats ps JOIN sys.tables t ON t.object_id=ps.object_id JOIN sys.schemas s ON s.schema_id=t.schema_id WHERE s.name=N'cdc' AND t.name LIKE N'dbo[_]T%[_]CT' AND ps.index_id < 2;" 2>/dev/null | tr -d '[:space:]' | head -c 20
  }
  write_start_ms="$(python3 -c 'import time; print(int(time.time()*1000))')"
  podman exec -i "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -b -S localhost -U sa -P "$SA_PASSWORD" -d "$DB" -i /dev/stdin < "$TMP/insert.sql" >/dev/null \
    || fail "benchmark insert failed"
  write_end_ms="$(python3 -c 'import time; print(int(time.time()*1000))')"
  echo "    waiting for SQL Server CDC capture to populate all ${TOTAL} change-table rows" >&2
  wait_ct_rows() { local n; n="$(ct_row_sum)"; [[ "$n" =~ ^[0-9]+$ ]] && (( n >= TOTAL )); }
  wait_until "$DRAIN_TIMEOUT" wait_ct_rows || fail "SQL CDC capture did not reach ${TOTAL} rows (at $(ct_row_sum))"
  ct_ready_ms="$(python3 -c 'import time; print(int(time.time()*1000))')"
  rm -f "$TMP/samples.target"
  start_poller "$TMP/samples.json" "$TMP/samples.target"
  start_engine
  echo "$TOTAL" > "$TMP/samples.target"
  wait "$POLL_PID" || fail "metrics poller failed"
  echo "    verifying ${TABLES} topics / per-table checkpoints" >&2
  verify_topics_and_checkpoints "$TOTAL"
  python3 - "$TMP/samples.json" "$write_start_ms" "$write_end_ms" "$ct_ready_ms" "$engine_start_ms" "$TOTAL" "$TABLES" "$ROWS_PER_TABLE" "$MAX_EVENTS" "$SOURCE_ID" "${OUTPUT:-}" <<'PY'
import json, sys
samples_path, ws, we, ctr, es, total, tables, rows, max_events, source, output = sys.argv[1:]
ws, we, ctr, es, total, tables, rows, max_events = map(int, (ws, we, ctr, es, total, tables, rows, max_events))
d = json.load(open(samples_path))
samples = d["samples"]; start_abs = d["startMs"]; end_ms = d["endMs"]
assert int(d["last"]) >= total, (d["last"], total)
write_s = max(0.001, (we - ws) / 1000.0)
capture_wait_s = max(0.0, (ctr - we) / 1000.0)
engine_s = max(0.001, (end_ms - es) / 1000.0)
peak = 0.0; j = 0
for i in range(len(samples)):
    while j < len(samples) and samples[j][0] - samples[i][0] < 500.0: j += 1
    if j < len(samples):
        dt = (samples[j][0] - samples[i][0]) / 1000.0
        dv = samples[j][1] - samples[i][1]
        if dt > 0: peak = max(peak, dv / dt)
first_positive = next(((start_abs + t) for t, v in samples if v > 0), None)
proc_s = (end_ms - first_positive) / 1000.0 if first_positive else 0.0
if proc_s < 0.2: proc_s = engine_s
summary = {
    "format": f"{tables}-table multi-table SQL Server",
    "mode": "preloaded CDC drain",
    "sourceId": source,
    "tables": tables,
    "rowsPerTable": rows,
    "totalEvents": total,
    "maxEventsPerTick": max_events,
    "writeSeconds": round(write_s, 3),
    "writeMsgsPerSec": round(total / write_s, 1),
    "captureWaitSeconds": round(capture_wait_s, 3),
    "engineSeconds": round(engine_s, 3),
    "engineMsgsPerSec": round(total / engine_s, 1),
    "processingWindowSeconds": round(proc_s, 3),
    "processingWindowMsgsPerSec": round(total / proc_s, 1),
    "peakMsgsPerSec500ms": round(peak, 1),
    "deliveredTopics": tables,
    "storedMessages": total,
}
text = json.dumps(summary, indent=2)
print(text)
if output:
    open(output, "w").write(text + "\n")
print(f"BENCHMARK: {summary['format']}: engine={summary['engineMsgsPerSec']} msgs/s, process-window={summary['processingWindowMsgsPerSec']} msgs/s, peak(500ms)={summary['peakMsgsPerSec500ms']} msgs/s ({total} events, {tables} tables, engineSeconds={summary['engineSeconds']})", file=sys.stderr)
PY
else
  # Sustained closed-loop full-load mode (default: 5 minutes).
  echo "    benchmark workload: ${TABLES} tables, sustained ${DURATION_SECONDS}s, batch=${BATCH_ROWS} rows/table, max backlog=${MAX_BACKLOG} events" >&2
  # Stored procedure inserts one batch across all 300 tables with unique PK ranges.
  cat > "$TMP/create_bench_proc.sql" <<SQL
CREATE OR ALTER PROCEDURE dbo.bench_round
  @base INT,
  @rows INT
AS
BEGIN
  SET NOCOUNT ON;
  DECLARE @i INT = 0;
  DECLARE @tbl sysname;
  DECLARE @sql nvarchar(max);
  WHILE @i < ${TABLES}
  BEGIN
    SET @tbl = N'T' + RIGHT(N'000' + CAST(@i AS nvarchar(10)), 3);
    SET @sql = N'INSERT INTO dbo.' + QUOTENAME(@tbl) + N' (id, v) SELECT @b + r, N''bench'' FROM (SELECT TOP (@r) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS r FROM sys.all_objects a CROSS JOIN sys.all_objects b) AS n;';
    EXEC sp_executesql @sql, N'@b INT, @r INT', @b = @base, @r = @rows;
    SET @i += 1;
  END
END
GO
SQL
  podman exec -i "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -b -S localhost -U sa -P "$SA_PASSWORD" -d "$DB" -i /dev/stdin < "$TMP/create_bench_proc.sql" >/dev/null \
    || fail "failed to create benchmark stored procedure"

  rm -f "$TMP/samples.target"
  start_poller "$TMP/samples.json" "$TMP/samples.target" "$((DURATION_SECONDS + DRAIN_TIMEOUT + 60))"
  start_engine
  sleep 0.5
  load_start_ms="$(python3 -c 'import time; print(int(time.time()*1000))')"
  load_end_epoch=$(( $(date +%s) + DURATION_SECONDS ))
  base_id=0
  total_inserted=0
  rounds=0
  while (( $(date +%s) < load_end_epoch )); do
    pub="$(metric_published)"
    pub_int="${pub%.*}"
    [[ "$pub_int" =~ ^[0-9]+$ ]] || pub_int=0
    if (( total_inserted - pub_int > MAX_BACKLOG )); then
      sleep 0.2
      continue
    fi
    next_base=$((base_id + 1))
    podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -b -S localhost -U sa -P "$SA_PASSWORD" -d "$DB" \
      -Q "EXEC dbo.bench_round @base=${next_base}, @rows=${BATCH_ROWS};" >/dev/null \
      || { kill "$POLL_PID" 2>/dev/null || true; fail "sustained insert round failed"; }
    base_id=$((base_id + BATCH_ROWS))
    total_inserted=$((total_inserted + TABLES * BATCH_ROWS))
    rounds=$((rounds + 1))
  done
  load_end_ms="$(python3 -c 'import time; print(int(time.time()*1000))')"
  TOTAL=$total_inserted
  echo "    sustained load finished: rounds=${rounds}, totalEvents=${TOTAL}, waiting for drain" >&2
  echo "$TOTAL" > "$TMP/samples.target"
  wait "$POLL_PID" || fail "metrics poller failed"
  verify_topics_and_checkpoints "$TOTAL"
  python3 - "$TMP/samples.json" "$load_start_ms" "$load_end_ms" "$TOTAL" "$TABLES" "$BATCH_ROWS" "$MAX_EVENTS" "$DURATION_SECONDS" "$SOURCE_ID" "${OUTPUT:-}" <<'PY'
import bisect, json, sys
samples_path, ls, le, total, tables, batch_rows, max_events, duration, source, output = sys.argv[1:]
ls, le, total, tables, batch_rows, max_events, duration = map(int, (ls, le, total, tables, batch_rows, max_events, duration))
d = json.load(open(samples_path))
samples = d["samples"]; start_abs = d["startMs"]; end_ms = d["endMs"]
assert d["last"] is not None and int(d["last"]) >= total, (d["last"], total)
abs_times = [start_abs + t for t, _ in samples]
vals = [v for _, v in samples]
def at(ms):
    i = bisect.bisect_right(abs_times, ms) - 1
    return vals[i] if i >= 0 else 0.0
pub_start = at(ls); pub_end = at(le)
load_s = max(0.001, (le - ls) / 1000.0)
steady_mps = (pub_end - pub_start) / load_s
drain_s = max(0.0, (end_ms - le) / 1000.0)
overall_mps = total / max(0.001, (end_ms - ls) / 1000.0)
def peak_window(window_ms):
    peak = 0.0; j = 0
    for i in range(len(samples)):
        while j < len(samples) and samples[j][0] - samples[i][0] < window_ms: j += 1
        if j < len(samples):
            dt = (samples[j][0] - samples[i][0]) / 1000.0
            dv = samples[j][1] - samples[i][1]
            if dt > 0: peak = max(peak, dv / dt)
    return peak
summary = {
    "format": f"{tables}-table multi-table SQL Server",
    "mode": "sustained full load",
    "sourceId": source,
    "tables": tables,
    "loadSeconds": round(load_s, 3),
    "configuredDurationSeconds": duration,
    "batchRowsPerTable": batch_rows,
    "maxEventsPerTick": max_events,
    "totalEventsInserted": total,
    "publishedDuringLoad": int(pub_end - pub_start),
    "steadyMsgsPerSec": round(steady_mps, 1),
    "drainAfterLoadSeconds": round(drain_s, 3),
    "overallMsgsPerSec": round(overall_mps, 1),
    "peakMsgsPerSec1s": round(peak_window(1000.0), 1),
    "peakMsgsPerSec5s": round(peak_window(5000.0), 1),
    "deliveredTopics": tables,
    "storedMessages": total,
}
text = json.dumps(summary, indent=2)
print(text)
if output:
    open(output, "w").write(text + "\n")
print(f"BENCHMARK: {summary['format']}: steady={summary['steadyMsgsPerSec']} msgs/s, peak(1s)={summary['peakMsgsPerSec1s']} msgs/s, peak(5s)={summary['peakMsgsPerSec5s']} msgs/s over {summary['loadSeconds']}s, {total} events, drain={summary['drainAfterLoadSeconds']}s", file=sys.stderr)
PY
fi
