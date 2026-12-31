#!/usr/bin/env bash
# Baseline benchmark runner for the arteria-cdc Podman Compose stack.
#
# Implemented scenarios (testing-plan.md section 6.2):
#   B0  Idle baseline: samples container CPU/RSS/IO/threads over a configurable idle window.
#   B1  Steady realistic mix: 85/12/3 Tier S/M/L payload mix paced at a configurable msg/s
#       for a configurable duration, for SQL Server and/or MongoDB.
#   B2  Max throughput small inline load: bulk-inserts small rows/documents into SQL Server
#       and/or MongoDB, waits for engine metrics and topics to drain, and records msgs/s,
#       wall/write/drain time, engine metrics and cgroup resources.
#   B3  Max throughput hybrid mixed: bulk-inserts a 80/15/5 Tier S/M/L mix for SQL Server
#       and/or MongoDB (same payload generator and drain logic as B1/B2).
#   B4  Always-KV throughput: same small bulk load with inline_max_bytes=0, asserting all
#       events are offloaded to Kvrocks and none go inline.
#   B5  Consumer backlog drain: publish a configurable offline backlog, then drain it with
#       1/2/4 Arteria.Cdc.Client hydrated consumers (MGET batching) and record drain msgs/s,
#       consumer CPU/RSS and per-event DB->hydrated-ACK latency.
#   B6  Sustained/saturation stress: continuously writes small inline rows/documents for a
#       configurable duration (default 300s) at an optional paced rate (default 0 = unthrottled
#       saturation), samples engine throughput/backlog in windows, then drains and reports
#       sustained achieved msgs/s, window quantiles, backlog and resource saturation.
#
# B1-B4 and B6 optionally attach one C# hydrated consumer (enabled by default) to measure E2E
# DB write/insert timestamp -> hydrated ACK latency and consumer-hydrated msgs/s, MGET use and
# consumer CPU/RSS. Warmup events are drained before measured phases and excluded from results.
# Planned cgroup v2 --cpus/--memory caps are applied with `podman update` and recorded.
#
# Also collects Arteria broker /metrics and Kvrocks INFO before/after each phase.
#
# Outputs: tests/integration/results/{results.json,phases.csv,tables.md,samples-*.csv}
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
COMPOSE_FILE="$ROOT/deploy/compose/docker-compose.yml"

PROJECT="${CDC_IT_PROJECT:-cdc-bench}"
export CDC_ARTERIA_PORT="${CDC_ARTERIA_PORT:-15680}"
export CDC_ARTERIA_ADMIN_PORT="${CDC_ARTERIA_ADMIN_PORT:-15681}"
export CDC_KV_PORT="${CDC_KV_PORT:-6666}"
export CDC_MONGO_IMAGE="${CDC_MONGO_IMAGE:-mongo:7}"
export CDC_MINIO_IMAGE="${CDC_MINIO_IMAGE:-minio/minio:latest}"
export CDC_MC_IMAGE="${CDC_MC_IMAGE:-minio/mc:latest}"
# Heavy mixed benchmarks can hold one batch longer than the 5s integration-test lease TTL;
# use production-like 30s leases unless overridden.
export CDC_LEASE_TTL_MS="${CDC_BENCH_LEASE_TTL_MS:-30000}"

SQL_METRICS_PORT="${CDC_SQL_METRICS_PORT:-9101}"
MONGO_METRICS_PORT="${CDC_MONGO_METRICS_PORT:-9102}"
TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
ADMIN="127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}"
SA_PASSWORD="ChangeMe_Cdc_12345!"

RESULTS="${CDC_BENCH_RESULTS:-$ROOT/tests/integration/results}"
RUNS="${CDC_BENCH_RUNS:-}"
SQL_ROWS="${CDC_BENCH_SQL_ROWS:-}"
MONGO_DOCS="${CDC_BENCH_MONGO_DOCS:-}"
IDLE_SECONDS="${CDC_BENCH_IDLE_SECONDS:-}"
INTERVAL_MS="${CDC_BENCH_INTERVAL_MS:-200}"
DRAIN_TIMEOUT="${CDC_BENCH_DRAIN_TIMEOUT:-}"
MIX_RATE="${CDC_BENCH_MIX_RATE:-}"
MIX_DURATION="${CDC_BENCH_MIX_DURATION:-}"
BACKLOG="${CDC_BENCH_BACKLOG:-}"
B5_CONSUMERS="${CDC_BENCH_B5_CONSUMERS:-}"
STRESS_DURATION="${CDC_BENCH_STRESS_DURATION:-}"
STRESS_RATE="${CDC_BENCH_STRESS_RATE:-}"
STRESS_BATCH="${CDC_BENCH_STRESS_BATCH:-}"
STRESS_MAX_BACKLOG="${CDC_BENCH_STRESS_MAX_BACKLOG:-}"
STRESS_WINDOW_SEC="${CDC_BENCH_STRESS_WINDOW_SEC:-}"
STRESS_DRAIN_TIMEOUT="${CDC_BENCH_STRESS_DRAIN_TIMEOUT:-}"
WARMUP_EVENTS="${CDC_BENCH_WARMUP_EVENTS:-}"
E2E="${CDC_BENCH_E2E:-1}"
CONSUMER_BATCH="${CDC_BENCH_CONSUMER_BATCH:-}"
CONSUMER_CREDIT="${CDC_BENCH_CONSUMER_CREDIT:-}"
CONSUMER_WINDOW_MS="${CDC_BENCH_CONSUMER_WINDOW_MS:-}"
QUOTAS="${CDC_BENCH_QUOTAS:-1}"
QUOTA_SPECS="${CDC_BENCH_QUOTA_SPECS:-}"
KV_PORT="${CDC_KV_PORT}"
SCENARIOS="${CDC_BENCH_SCENARIOS:-b0,b2}"
SOURCES="${CDC_BENCH_SOURCES:-mssql,mongo}"
QUICK=0
KEEP_STACK="${CDC_BENCH_KEEP:-0}"
ARTERIA_BIN="${ARTERIA_BIN:-}"
COMPOSE_UP_DONE=0
HARNESS_PROJECT="$ROOT/tests/integration/harness/CdcBenchHarness.csproj"
HARNESS_DLL=""
RUN_TAG="$(date +%s%N)"
ACTIVE_PIDS=()
CONSUMER_PID=""

usage() {
  cat <<'EOF'
Usage: run-bench.sh [OPTIONS]

Run the implemented benchmark scenarios (B0 idle, B1 steady mixed-rate, B2 small inline
throughput, B3 hybrid mixed throughput, B4 always-KV throughput, B5 consumer backlog drain
and B6 sustained/saturation stress) for SQL Server and/or MongoDB over
deploy/compose/docker-compose.yml.

Options:
  --runs N              Number of benchmark runs (default: CDC_BENCH_RUNS or 1)
  --quick               Small smoke profile: 100 rows/docs, 2s idle window, 2s B1 at 50 msg/s,
                        60s drain timeout, 500 B5 backlog, 20 warmup events
  --rows N              SQL Server B2/B3/B4 row count (default: CDC_BENCH_SQL_ROWS or 1000)
  --docs N              MongoDB B2/B3/B4 document count (default: CDC_BENCH_MONGO_DOCS or 1000)
  --idle-seconds SEC    B0 idle sampling window (default: CDC_BENCH_IDLE_SECONDS or 30)
  --interval-ms MS      cgroup sampling interval (default: CDC_BENCH_INTERVAL_MS or 200)
  --drain-timeout SEC   Max seconds to wait for engine/topic/consumer drain (default: 120)
  --mix-rate RATE       B1 target publish rate in msgs/s (default: CDC_BENCH_MIX_RATE or 500)
  --mix-duration SEC    B1 steady duration in seconds (default: CDC_BENCH_MIX_DURATION or 60)
  --warmup N            Excluded warmup events before each measured B1-B4 phase (default 2000;
                        20 with --quick; 0 disables); B5 uses one excluded warmup drain per source/run
  --backlog N           B5 offline backlog event count (default: CDC_BENCH_BACKLOG or 50000;
                        500 with --quick)
  --b5-consumers LIST   B5 consumer counts to test (default: 1,2,4)
  --stress-duration SEC B6 sustained stress duration (default: CDC_BENCH_STRESS_DURATION or 300;
                        10 with --quick)
  --stress-rate RATE    B6 target write rate in msgs/s; 0 = unthrottled saturation
                        (default: CDC_BENCH_STRESS_RATE or 0)
  --stress-batch N      B6 rows/documents per producer batch (default: CDC_BENCH_STRESS_BATCH
                        or 500)
  --stress-max-backlog N  B6 closed-loop cap on inserted-but-unpublished events before pacing
                        the producer (default: CDC_BENCH_STRESS_MAX_BACKLOG or 5000; 500 quick)
  --stress-window SEC   B6 telemetry/series window in seconds (default: CDC_BENCH_STRESS_WINDOW_SEC
                        or 5; 1 with --quick)
  --stress-drain-timeout SEC  Max seconds to drain after B6 stress (default:
                        CDC_BENCH_STRESS_DRAIN_TIMEOUT or 300; 60 with --quick)
  --consumer-batch N    Consumer hydration MGET batch size (default: 64; 32 with --quick)
  --consumer-credit N   Consumer broker credit (default: 256; 64 with --quick)
  --consumer-window-ms N Consumer batch gather window in ms (default: 2)
  --no-e2e              Disable attaching the C# hydrated consumer to B1-B4
  --quota SPEC          Override a service cap as service=cpus:mem_mib (repeatable, e.g.
                        --quota kvrocks=2:1024); defaults: arteria/kvrocks 6/4 CPUs 2048 MiB,
                        engines 4 CPUs 1024 MiB, mssql/mongo 4 CPUs 4096 MiB
  --no-quotas           Do not apply cgroup --cpus/--memory caps (still records disabled)
  --scenarios LIST      Comma-separated subset of b0,b1,b2,b3,b4,b5,b6 (default: b0,b2); B4 requires
                        a separate invocation from B1/B2/B3/B6
  --sources LIST        Comma-separated subset of mssql,mongo (default: mssql,mongo)
  --results DIR         Output directory (default: tests/integration/results)
  --keep                Keep the compose stack and volumes on exit (same as CDC_BENCH_KEEP=1)
  --arteria-bin PATH    Path to the generic arteria CLI (same as ARTERIA_BIN)
  -h, --help            Show this help

Environment:
  CDC_IT_PROJECT, CDC_ARTERIA_PORT, CDC_ARTERIA_ADMIN_PORT, CDC_MSSQL_PORT, CDC_MONGO_PORT,
  CDC_KV_PORT, CDC_MINIO_PORT, CDC_MINIO_CONSOLE_PORT, CDC_MONGO_IMAGE, CDC_MINIO_IMAGE,
  CDC_MC_IMAGE, ARTERIA_BIN, CDC_BENCH_KEEP, CDC_BENCH_RESULTS, CDC_BENCH_RUNS,
  CDC_BENCH_SQL_ROWS, CDC_BENCH_MONGO_DOCS, CDC_BENCH_IDLE_SECONDS, CDC_BENCH_INTERVAL_MS,
  CDC_BENCH_DRAIN_TIMEOUT, CDC_BENCH_MIX_RATE, CDC_BENCH_MIX_DURATION, CDC_BENCH_SCENARIOS,
  CDC_BENCH_SOURCES, CDC_BENCH_WARMUP_EVENTS, CDC_BENCH_BACKLOG, CDC_BENCH_B5_CONSUMERS,
  CDC_BENCH_STRESS_DURATION, CDC_BENCH_STRESS_RATE, CDC_BENCH_STRESS_BATCH,
  CDC_BENCH_STRESS_MAX_BACKLOG, CDC_BENCH_STRESS_WINDOW_SEC, CDC_BENCH_STRESS_DRAIN_TIMEOUT,
  CDC_BENCH_LEASE_TTL_MS, CDC_LEASE_TTL_MS,
  CDC_BENCH_CONSUMER_BATCH, CDC_BENCH_CONSUMER_CREDIT, CDC_BENCH_CONSUMER_WINDOW_MS,
  CDC_BENCH_E2E, CDC_BENCH_QUOTAS, CDC_BENCH_QUOTA_SPECS,
  CDC_SQL_METRICS_PORT, CDC_MONGO_METRICS_PORT, CDC_TOKEN, CDC_ADMIN_TOKEN,
  CDC_INLINE_MAX_BYTES, CDC_INLINE_CHUNK_SIZE.

The stack is torn down with its project-scoped volumes on exit unless --keep / CDC_BENCH_KEEP=1.
EOF
}

die() {
  echo "run-bench: $*" >&2
  exit 1
}

is_pos_int() {
  [[ "${1:-}" =~ ^[0-9]+$ ]] && (($1 > 0))
}

is_pos_num() {
  [[ "${1:-}" =~ ^[0-9]+([.][0-9]+)?$ ]] && awk -v n="$1" 'BEGIN { exit !(n + 0 > 0) }'
}

is_nonneg_num() {
  [[ "${1:-}" =~ ^[0-9]+([.][0-9]+)?$ ]]
}

while (($# > 0)); do
  case "$1" in
    --runs)
      (($# >= 2)) || die "--runs requires a value"
      RUNS="$2"
      shift 2
      ;;
    --quick)
      QUICK=1
      shift
      ;;
    --rows|--sql-rows)
      (($# >= 2)) || die "$1 requires a value"
      SQL_ROWS="$2"
      shift 2
      ;;
    --docs|--mongo-docs)
      (($# >= 2)) || die "$1 requires a value"
      MONGO_DOCS="$2"
      shift 2
      ;;
    --idle-seconds)
      (($# >= 2)) || die "--idle-seconds requires a value"
      IDLE_SECONDS="$2"
      shift 2
      ;;
    --interval-ms)
      (($# >= 2)) || die "--interval-ms requires a value"
      INTERVAL_MS="$2"
      shift 2
      ;;
    --drain-timeout)
      (($# >= 2)) || die "--drain-timeout requires a value"
      DRAIN_TIMEOUT="$2"
      shift 2
      ;;
    --mix-rate)
      (($# >= 2)) || die "--mix-rate requires a value"
      MIX_RATE="$2"
      shift 2
      ;;
    --mix-duration)
      (($# >= 2)) || die "--mix-duration requires a value"
      MIX_DURATION="$2"
      shift 2
      ;;
    --warmup)
      (($# >= 2)) || die "--warmup requires a value"
      WARMUP_EVENTS="$2"
      shift 2
      ;;
    --backlog)
      (($# >= 2)) || die "--backlog requires a value"
      BACKLOG="$2"
      shift 2
      ;;
    --b5-consumers)
      (($# >= 2)) || die "--b5-consumers requires a value"
      B5_CONSUMERS="$2"
      shift 2
      ;;
    --stress-duration)
      (($# >= 2)) || die "--stress-duration requires a value"
      STRESS_DURATION="$2"
      shift 2
      ;;
    --stress-rate)
      (($# >= 2)) || die "--stress-rate requires a value"
      STRESS_RATE="$2"
      shift 2
      ;;
    --stress-batch)
      (($# >= 2)) || die "--stress-batch requires a value"
      STRESS_BATCH="$2"
      shift 2
      ;;
    --stress-max-backlog)
      (($# >= 2)) || die "--stress-max-backlog requires a value"
      STRESS_MAX_BACKLOG="$2"
      shift 2
      ;;
    --stress-window)
      (($# >= 2)) || die "--stress-window requires a value"
      STRESS_WINDOW_SEC="$2"
      shift 2
      ;;
    --stress-drain-timeout)
      (($# >= 2)) || die "--stress-drain-timeout requires a value"
      STRESS_DRAIN_TIMEOUT="$2"
      shift 2
      ;;
    --consumer-batch)
      (($# >= 2)) || die "--consumer-batch requires a value"
      CONSUMER_BATCH="$2"
      shift 2
      ;;
    --consumer-credit)
      (($# >= 2)) || die "--consumer-credit requires a value"
      CONSUMER_CREDIT="$2"
      shift 2
      ;;
    --consumer-window-ms)
      (($# >= 2)) || die "--consumer-window-ms requires a value"
      CONSUMER_WINDOW_MS="$2"
      shift 2
      ;;
    --e2e)
      E2E=1
      shift
      ;;
    --no-e2e)
      E2E=0
      shift
      ;;
    --quota)
      (($# >= 2)) || die "--quota requires service=cpus:mem_mib"
      QUOTA_SPECS="${QUOTA_SPECS:+$QUOTA_SPECS,}$2"
      shift 2
      ;;
    --no-quotas)
      QUOTAS=0
      shift
      ;;
    --scenarios)
      (($# >= 2)) || die "--scenarios requires a value"
      SCENARIOS="$2"
      shift 2
      ;;
    --sources)
      (($# >= 2)) || die "--sources requires a value"
      SOURCES="$2"
      shift 2
      ;;
    --results)
      (($# >= 2)) || die "--results requires a directory"
      RESULTS="$2"
      shift 2
      ;;
    --keep)
      KEEP_STACK=1
      shift
      ;;
    --arteria-bin)
      (($# >= 2)) || die "--arteria-bin requires a path"
      ARTERIA_BIN="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      die "unknown argument: $1 (see --help)"
      ;;
  esac
done

if ((QUICK == 1)); then
  SQL_ROWS="${SQL_ROWS:-100}"
  MONGO_DOCS="${MONGO_DOCS:-100}"
  IDLE_SECONDS="${IDLE_SECONDS:-2}"
  DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-60}"
  MIX_RATE="${MIX_RATE:-50}"
  MIX_DURATION="${MIX_DURATION:-2}"
  BACKLOG="${BACKLOG:-500}"
  STRESS_DURATION="${STRESS_DURATION:-10}"
  STRESS_MAX_BACKLOG="${STRESS_MAX_BACKLOG:-500}"
  STRESS_WINDOW_SEC="${STRESS_WINDOW_SEC:-1}"
  STRESS_DRAIN_TIMEOUT="${STRESS_DRAIN_TIMEOUT:-60}"
  WARMUP_EVENTS="${WARMUP_EVENTS:-20}"
  CONSUMER_BATCH="${CONSUMER_BATCH:-32}"
  CONSUMER_CREDIT="${CONSUMER_CREDIT:-64}"
fi
RUNS="${RUNS:-1}"
SQL_ROWS="${SQL_ROWS:-1000}"
MONGO_DOCS="${MONGO_DOCS:-1000}"
IDLE_SECONDS="${IDLE_SECONDS:-30}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-120}"
MIX_RATE="${MIX_RATE:-500}"
MIX_DURATION="${MIX_DURATION:-60}"
BACKLOG="${BACKLOG:-50000}"
B5_CONSUMERS="${B5_CONSUMERS:-1,2,4}"
STRESS_DURATION="${STRESS_DURATION:-300}"
STRESS_RATE="${STRESS_RATE:-0}"
STRESS_BATCH="${STRESS_BATCH:-500}"
STRESS_MAX_BACKLOG="${STRESS_MAX_BACKLOG:-5000}"
STRESS_WINDOW_SEC="${STRESS_WINDOW_SEC:-5}"
STRESS_DRAIN_TIMEOUT="${STRESS_DRAIN_TIMEOUT:-300}"
WARMUP_EVENTS="${WARMUP_EVENTS:-2000}"
CONSUMER_BATCH="${CONSUMER_BATCH:-64}"
CONSUMER_CREDIT="${CONSUMER_CREDIT:-256}"
CONSUMER_WINDOW_MS="${CONSUMER_WINDOW_MS:-2}"
if [[ "$E2E" == "0" ]]; then E2E=0; else E2E=1; fi
if [[ "$QUOTAS" == "0" ]]; then QUOTAS=0; else QUOTAS=1; fi

is_pos_int "$RUNS" || die "--runs must be a positive integer"
is_pos_int "$SQL_ROWS" || die "--rows must be a positive integer"
is_pos_int "$MONGO_DOCS" || die "--docs must be a positive integer"
is_pos_num "$IDLE_SECONDS" || die "--idle-seconds must be a positive number"
is_pos_int "$INTERVAL_MS" || die "--interval-ms must be a positive integer"
is_pos_int "$DRAIN_TIMEOUT" || die "--drain-timeout must be a positive integer"
is_pos_num "$MIX_RATE" || die "--mix-rate must be a positive number"
is_pos_num "$MIX_DURATION" || die "--mix-duration must be a positive number"
is_pos_int "$BACKLOG" || die "--backlog must be a positive integer"
is_pos_num "$STRESS_DURATION" || die "--stress-duration must be a positive number"
is_nonneg_num "$STRESS_RATE" || die "--stress-rate must be a non-negative number"
is_pos_int "$STRESS_BATCH" || die "--stress-batch must be a positive integer"
is_pos_int "$STRESS_MAX_BACKLOG" || die "--stress-max-backlog must be a positive integer"
is_pos_num "$STRESS_WINDOW_SEC" || die "--stress-window must be a positive number"
is_pos_int "$STRESS_DRAIN_TIMEOUT" || die "--stress-drain-timeout must be a positive integer"
is_pos_int "$CONSUMER_BATCH" || die "--consumer-batch must be a positive integer"
is_pos_int "$CONSUMER_CREDIT" || die "--consumer-credit must be a positive integer"
[[ "$CONSUMER_WINDOW_MS" =~ ^[0-9]+$ ]] || die "--consumer-window-ms must be a non-negative integer"
[[ "$WARMUP_EVENTS" =~ ^[0-9]+$ ]] || die "--warmup must be a non-negative integer"
IFS=',' read -ra b5_consumer_items <<< "$B5_CONSUMERS"
(( ${#b5_consumer_items[@]} > 0 )) || die "--b5-consumers must be a comma-separated list of positive integers"
for item in "${b5_consumer_items[@]}"; do
  is_pos_int "$item" || die "--b5-consumers entries must be positive integers (got '$item')"
done

SCENARIOS_LC="$(printf '%s' "$SCENARIOS" | tr '[:upper:]' '[:lower:]')"
SOURCES_LC="$(printf '%s' "$SOURCES" | tr '[:upper:]' '[:lower:]')"
WANT_B0=0
WANT_B1=0
WANT_B2=0
WANT_B3=0
WANT_B4=0
WANT_B5=0
WANT_B6=0
IFS=',' read -ra scenario_items <<< "$SCENARIOS_LC"
for item in "${scenario_items[@]}"; do
  case "$item" in
    b0) WANT_B0=1 ;;
    b1) WANT_B1=1 ;;
    b2) WANT_B2=1 ;;
    b3) WANT_B3=1 ;;
    b4) WANT_B4=1 ;;
    b5) WANT_B5=1 ;;
    b6) WANT_B6=1 ;;
    "") ;;
    *) die "unsupported scenario '$item' (implemented: b0,b1,b2,b3,b4,b5,b6)" ;;
  esac
done
((WANT_B0 || WANT_B1 || WANT_B2 || WANT_B3 || WANT_B4 || WANT_B5 || WANT_B6)) || die "no scenarios selected"
if ((WANT_B4 && (WANT_B1 || WANT_B2 || WANT_B3 || WANT_B6))); then
  die "B4 requires inline_max_bytes=0; run it separately from B1/B2/B3/B6"
fi

WANT_SQL=0
WANT_MONGO=0
IFS=',' read -ra source_items <<< "$SOURCES_LC"
for item in "${source_items[@]}"; do
  case "$item" in
    mssql|sql|sqlserver) WANT_SQL=1 ;;
    mongo|mongodb) WANT_MONGO=1 ;;
    "") ;;
    *) die "unsupported source '$item' (supported: mssql,mongo)" ;;
  esac
done
if (( (WANT_B1 || WANT_B2 || WANT_B3 || WANT_B4 || WANT_B5 || WANT_B6) )) && ((WANT_SQL == 0 && WANT_MONGO == 0)); then
  die "B1/B2/B3/B4/B5/B6 require at least one source (mssql,mongo)"
fi

# B1 schedule: total events and pacing batch/tick derived from rate and duration.
read -r MIX_COUNT MIX_BATCH MIX_TICK_MS < <(
  MIX_RATE="$MIX_RATE" MIX_DURATION="$MIX_DURATION" python3 - <<'PY'
import os
rate = float(os.environ["MIX_RATE"])
duration = float(os.environ["MIX_DURATION"])
count = max(1, int(rate * duration + 0.5))
batch = max(1, min(100, int(rate * 0.1 + 0.5)))
tick_ms = max(10, int(batch * 1000.0 / rate + 0.5))
print(count, batch, tick_ms)
PY
)
B3_BATCH_SQL="${CDC_BENCH_B3_BATCH_SQL:-100}"
B3_BATCH_MONGO="${CDC_BENCH_B3_BATCH_MONGO:-50}"

if ((WANT_B4)); then
  export CDC_INLINE_MAX_BYTES=0
else
  export CDC_INLINE_MAX_BYTES="${CDC_INLINE_MAX_BYTES:-65536}"
fi
export CDC_INLINE_CHUNK_SIZE="${CDC_INLINE_CHUNK_SIZE:-262144}"

if [[ -z "$ARTERIA_BIN" ]]; then
  if command -v arteria >/dev/null 2>&1; then
    ARTERIA_BIN="$(command -v arteria)"
  elif [[ -x "$ROOT/../arteria/arteria" ]]; then
    ARTERIA_BIN="$ROOT/../arteria/arteria"
  else
    die "set ARTERIA_BIN=/path/to/arteria (or build ../arteria/arteria)"
  fi
fi
[[ -x "$ARTERIA_BIN" ]] || die "ARTERIA_BIN is not executable: $ARTERIA_BIN"

command -v podman >/dev/null 2>&1 || die "podman not found in PATH"
command -v python3 >/dev/null 2>&1 || die "python3 not found in PATH"
command -v curl >/dev/null 2>&1 || die "curl not found in PATH"
[[ -x "$SCRIPT_DIR/sample-cgroup.sh" ]] || die "missing executable sampler: $SCRIPT_DIR/sample-cgroup.sh"
[[ -f "$SCRIPT_DIR/bench-mixed.py" ]] || die "missing workload generator: $SCRIPT_DIR/bench-mixed.py"
is_pos_int "$B3_BATCH_SQL" || die "CDC_BENCH_B3_BATCH_SQL must be a positive integer"
is_pos_int "$B3_BATCH_MONGO" || die "CDC_BENCH_B3_BATCH_MONGO must be a positive integer"

WANT_HARNESS=0
if ((WANT_B5)); then
  WANT_HARNESS=1
fi
if ((E2E == 1 && (WANT_B1 || WANT_B2 || WANT_B3 || WANT_B4 || WANT_B6))); then
  WANT_HARNESS=1
fi
if ((WANT_HARNESS)); then
  command -v dotnet >/dev/null 2>&1 || die "dotnet is required for the C# consumer harness; install dotnet or pass --no-e2e (B5 always needs the harness)"
  [[ -f "$HARNESS_PROJECT" ]] || die "missing harness project: $HARNESS_PROJECT"
fi

compose() {
  podman compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
}

TMP="$(mktemp -d "${TMPDIR:-/tmp}/cdc-bench.XXXXXX")"
SAMPLER_PID=""

cleanup() {
  local rc=$?
  trap - EXIT
  if [[ -n "$SAMPLER_PID" ]] && kill -0 "$SAMPLER_PID" 2>/dev/null; then
    kill -TERM "$SAMPLER_PID" 2>/dev/null || true
    wait "$SAMPLER_PID" 2>/dev/null || true
  fi
  if (( ${#ACTIVE_PIDS[@]} > 0 )); then
    local pid
    for pid in "${ACTIVE_PIDS[@]}"; do
      if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
        kill -TERM "$pid" 2>/dev/null || true
      fi
    done
  fi
  if [[ -n "${TMP:-}" && -d "$TMP" ]]; then
    rm -rf "$TMP" || true
  fi
  if ((COMPOSE_UP_DONE == 1)) && [[ "$KEEP_STACK" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

now_ms() {
  date +%s%3N
}

pid_running() {
  local pid="$1" state
  [[ -n "$pid" ]] || return 1
  kill -0 "$pid" 2>/dev/null || return 1
  state="$(awk '{print $3}' "/proc/$pid/stat" 2>/dev/null)" || return 1
  [[ "$state" != "Z" ]]
}

build_harness() {
  if ((WANT_HARNESS == 0)); then
    return 0
  fi
  HARNESS_DLL="$TMP/harness/CdcBenchHarness.dll"
  echo "==> Build C# benchmark harness"
  if ! dotnet build "$HARNESS_PROJECT" -c Release --nologo -v:minimal -o "$TMP/harness" >"$TMP/harness-build.log" 2>&1; then
    cat "$TMP/harness-build.log" >&2 || true
    die "failed to build benchmark harness $HARNESS_PROJECT"
  fi
}

wait_http() {
  local url="$1" seconds="$2" deadline
  deadline=$((SECONDS + seconds))
  while ((SECONDS < deadline)); do
    if curl -fsS --max-time 2 "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

get_container() {
  local service="$1" name
  name="$(podman ps --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$service" --format '{{.Names}}' | head -1)"
  [[ -n "$name" ]] || die "container for compose service '$service' not found in project '$PROJECT'"
  printf '%s' "$name"
}

scrape_metrics() {
  local port="$1" out="$2"
  curl -fsS --max-time 10 "http://127.0.0.1:${port}/metrics" > "$out"
}

scrape_broker_metrics() {
  local out="$1"
  curl -fsS --max-time 10 "http://127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}/metrics" > "$out"
}

capture_kvrocks_info() {
  local out="$1" keys
  # Kvrocks 2.11 leaves INFO keyspace/db0 keys at 0 until a DBSIZE scan (which itself reports
  # 0 in this build), so count keys separately with SCAN and keep it alongside INFO all.
  keys="$(podman exec "$KV" redis-cli -p 6666 --scan | wc -l | tr -d '[:space:]')"
  {
    podman exec "$KV" redis-cli -p 6666 INFO all
    printf 'cdc_bench_keys:%s\n' "$keys"
  } > "$out"
}

blob_key_counts() {
  local source_id="$1" result
  result="$(podman exec "$KV" redis-cli -p 6666 --scan \
    --pattern "cdc:v1:blob:${source_id}:*" 2>/dev/null \
    | SOURCE_ID="$source_id" python3 -c '
import os, sys
prefix = "cdc:v1:blob:" + os.environ["SOURCE_ID"] + ":"
roots = chunks = 0
for line in sys.stdin:
    key = line.strip()
    if not key.startswith(prefix):
        continue
    tail = key[len(prefix):]
    if ":" in tail:
        chunks += 1
    else:
        roots += 1
print(roots, chunks)
')" || die "failed to scan Kvrocks blob keys for source '$source_id'"
  printf '%s' "$result"
}

metric_from_file() {
  local file="$1" name="$2"
  awk -v m="$name" '$1 == m { print $2; exit }' "$file"
}

topic_messages() {
  local topic="$1" topics_json
  topics_json="$("$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" topics 2>/dev/null)" || {
    echo 0
    return 0
  }
  TOPICS_JSON="$topics_json" WANTED="$topic" python3 - <<'PY'
import json, os, sys
try:
    data = json.loads(os.environ["TOPICS_JSON"])
except Exception:
    print(0)
    sys.exit(0)
for item in data:
    if item.get("name") == os.environ["WANTED"]:
        print(int(item.get("messages", 0)))
        sys.exit(0)
print(0)
PY
}

wait_for_drain() {
  local port="$1" expected="$2" topic="$3" base_topic="$4" base_pub="$5" timeout="$6"
  local deadline pub tm
  deadline=$(( $(now_ms) + timeout * 1000 ))
  pub="$base_pub"
  tm="$base_topic"
  while (( $(now_ms) < deadline )); do
    pub="$(curl -fsS --max-time 5 "http://127.0.0.1:${port}/metrics" 2>/dev/null \
      | awk '$1 == "arteria_cdc_events_published_total" { print $2; exit }')" || true
    pub="${pub:-0}"
    tm="$(topic_messages "$topic" 2>/dev/null || echo 0)"
    tm="${tm:-0}"
    if awk -v p="$pub" -v bp="$base_pub" -v e="$expected" 'BEGIN { exit !((p - bp) >= e) }' \
      && ((tm - base_topic >= expected)); then
      return 0
    fi
    sleep 0.5
  done
  local engine_delta topic_delta
  engine_delta="$(awk -v p="${pub:-0}" -v b="$base_pub" 'BEGIN { printf "%.0f", p - b }')"
  topic_delta=$(( ${tm:-0} - base_topic ))
  echo "wait_for_drain: timed out after ${timeout}s: expected=${expected} engine_delta=${engine_delta} topic_delta=${topic_delta}" >&2
  return 1
}

bulk_insert_sql() {
  local count="$1" script
  script="$(cat <<SQL
SET NOCOUNT ON;
DECLARE @next INT = (SELECT ISNULL(MAX(id), 0) + 1 FROM dbo.Orders);
DECLARE @end INT = @next + ${count};
WHILE @next < @end
BEGIN
  DECLARE @batch INT = CASE WHEN @end - @next > 500 THEN 500 ELSE @end - @next END;
  ;WITH n AS (
    SELECT TOP (@batch) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS i
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
  )
  INSERT INTO dbo.Orders (id, status, amount, updated_at)
  SELECT @next + i, N'bench-inline', CAST(42.5000 AS DECIMAL(18,4)), SYSUTCDATETIME()
  FROM n;
  SET @next = @next + @batch;
END
SQL
)"
  podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" \
    -d cdc_test -b -Q "$script" >/dev/null
}

bulk_insert_mongo() {
  local count="$1" script
  script="$(cat <<JS
const count = ${count};
const batch = 500;
const last = db.orders.find({_id: {\$type: 'number'}}).sort({_id: -1}).limit(1).toArray()[0];
const start = last ? Number(last._id) + 1 : 1000;
for (let i = 0; i < count; i += batch) {
  const docs = [];
  const end = Math.min(i + batch, count);
  for (let j = i; j < end; j++) {
    docs.push({
      _id: start + j,
      status: 'bench-inline',
      amount: NumberDecimal('42.50'),
      updatedAt: new Date()
    });
  }
  db.orders.insertMany(docs, { ordered: true });
}
print('inserted=' + count);
JS
)"
  podman exec "$MONGO" mongosh --quiet --port 27017 cdc_test --eval "$script" >/dev/null
}

# Warmup phase: write/drain WARMUP_EVENTS before snapshotting the measured phase so warmup
# events are excluded from all reported throughput, resource and latency numbers.
warmup_source() {
  local source="$1" kind="$2" run="$3" tag="$4"
  ((WARMUP_EVENTS > 0)) || return 0
  local label metric_port topic
  if [[ "$source" == "mssql" ]]; then
    label="SQL Server"
    metric_port="$SQL_METRICS_PORT"
    topic="cdc.siscred.dbo.Orders"
  else
    label="MongoDB"
    metric_port="$MONGO_METRICS_PORT"
    topic="cdc.mongo-it.orders"
  fi
  local before="$TMP/warmup-${source}-${run}-${tag}.prom"
  scrape_metrics "$metric_port" "$before" || die "cannot scrape ${label} engine metrics for warmup"
  local base_pub topic_before
  base_pub="$(metric_from_file "$before" arteria_cdc_events_published_total)"
  base_pub="${base_pub:-0}"
  topic_before="$(topic_messages "$topic" 2>/dev/null || echo 0)"
  topic_before="${topic_before:-0}"

  echo "==> Warmup ${label} ${tag} run ${run} (${WARMUP_EVENTS} events, excluded from results)"
  if [[ "$kind" == mixed-* ]]; then
    local mode="${kind#mixed-}" batch script="$TMP/warmup-${source}-${run}-${tag}.script"
    if [[ "$source" == "mssql" ]]; then
      if [[ "$kind" == "mixed-b1" ]]; then batch="$MIX_BATCH"; else batch="$B3_BATCH_SQL"; fi
    else
      if [[ "$kind" == "mixed-b1" ]]; then batch="$MIX_BATCH"; else batch="$B3_BATCH_MONGO"; fi
    fi
    python3 "$SCRIPT_DIR/bench-mixed.py" --source "$source" --mode "$mode" \
      --count "$WARMUP_EVENTS" --batch "$batch" --tick-ms 0 --output "$script" \
      || die "cannot generate warmup ${label} workload"
    if [[ "$source" == "mssql" ]]; then
      podman exec -i "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" \
        -d cdc_test -b < "$script" >/dev/null || die "warmup SQL Server load failed"
    else
      podman exec -i "$MONGO" mongosh --quiet --port 27017 cdc_test \
        < "$script" >/dev/null || die "warmup MongoDB load failed"
    fi
  else
    if [[ "$source" == "mssql" ]]; then
      bulk_insert_sql "$WARMUP_EVENTS" || die "warmup SQL Server insert failed"
    else
      bulk_insert_mongo "$WARMUP_EVENTS" || die "warmup MongoDB insert failed"
    fi
  fi
  if ! wait_for_drain "$metric_port" "$WARMUP_EVENTS" "$topic" "$topic_before" "$base_pub" "$DRAIN_TIMEOUT"; then
    die "warmup ${label} did not drain ${WARMUP_EVENTS} events within ${DRAIN_TIMEOUT}s"
  fi
}

start_harness_consumer() {
  local subscription="$1" topic="$2" expected="$3" out="$4" ready="$5" log="$6" name="$7" latency_file="${8:-}" prepared_file="${9:-}" start_file="${10:-}" idle_ms="${11:-2000}" timeout_seconds="${12:-$((DRAIN_TIMEOUT + 120))}"
  rm -f "$ready" "$out"
  if [[ -n "$prepared_file" ]]; then rm -f "$prepared_file"; fi
  local args=(consume
    --broker "127.0.0.1:${CDC_ARTERIA_PORT}" --token "$TOKEN"
    --kv "redis://127.0.0.1:${KV_PORT}"
    --topic "$topic" --subscription "$subscription" --expected "$expected"
    --credit "$CONSUMER_CREDIT" --batch-size "$CONSUMER_BATCH" --window-ms "$CONSUMER_WINDOW_MS"
    --idle-timeout-ms "$idle_ms" --timeout-seconds "$timeout_seconds"
    --ready-file "$ready" --output "$out" --name "$name")
  if [[ -n "$latency_file" ]]; then
    rm -f "$latency_file"
    args+=(--latency-file "$latency_file")
  fi
  if [[ -n "$prepared_file" ]]; then
    args+=(--prepared-file "$prepared_file" --start-file "$start_file")
  fi
  dotnet "$HARNESS_DLL" "${args[@]}" >"$log" 2>&1 &
  CONSUMER_PID=$!
  ACTIVE_PIDS+=("$CONSUMER_PID")
  local wait_for="$ready"
  if [[ -n "$prepared_file" ]]; then wait_for="$prepared_file"; fi
  local waited=0
  while [[ ! -f "$wait_for" ]] && pid_running "$CONSUMER_PID" && ((waited < 600)); do
    sleep 0.05
    waited=$((waited + 1))
  done
  if [[ ! -f "$wait_for" ]]; then
    cat "$log" >&2 || true
    die "consumer harness failed to become ready for ${name}"
  fi
}

wait_harness_consumer() {
  local pid="$1" out="$2" log="$3" label="$4" seconds="${5:-$((DRAIN_TIMEOUT + 120))}"
  local deadline=$(( $(now_ms) + seconds * 1000 )) rc=0
  while pid_running "$pid"; do
    if (( $(now_ms) >= deadline )); then
      kill -TERM "$pid" 2>/dev/null || true
      sleep 0.2
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      cat "$log" >&2 || true
      if [[ -s "$out" ]]; then cat "$out" >&2 || true; fi
      die "consumer harness timed out for ${label}"
    fi
    sleep 0.05
  done
  wait "$pid" || rc=$?
  if ((rc != 0)); then
    cat "$log" >&2 || true
    if [[ -s "$out" ]]; then cat "$out" >&2 || true; fi
    die "consumer harness failed for ${label} (rc=${rc})"
  fi
  [[ -s "$out" ]] || { cat "$log" >&2 || true; die "consumer harness produced no result for ${label}"; }
}

attach_e2e_meta() {
  local meta="$1" e2e="$2" write_start_ms="$3" events="$4"
  META="$meta" E2E_FILE="$e2e" WRITE_START_MS="$write_start_ms" EVENTS="$events" python3 - <<'PY'
import json, os
with open(os.environ["META"], encoding="utf-8") as f:
    meta = json.load(f)
with open(os.environ["E2E_FILE"], encoding="utf-8") as f:
    e2e = json.load(f)
write_start = int(os.environ["WRITE_START_MS"])
events = int(os.environ["EVENTS"])
last = e2e.get("lastAckAtUnixMs")
if isinstance(last, (int, float)) and write_start > 0 and last > write_start:
    wall = (last - write_start) / 1000.0
else:
    wall = float(e2e.get("readyToDoneSeconds") or 0.0)
e2e["drainMsgsPerS"] = e2e.get("msgsPerS")
e2e["e2eWallSeconds"] = round(wall, 6)
e2e["e2eMsgsPerS"] = round(events / wall, 3) if events > 0 and wall > 0 else None
meta["e2e"] = e2e
with open(os.environ["META"], "w", encoding="utf-8") as f:
    json.dump(meta, f)
PY
}

combine_b5_results() {
  local out="$1" expected="$2" result_files="$3" latency_files="$4"
  OUT_FILE="$out" EXPECTED="$expected" RESULT_FILES="$result_files" LATENCY_FILES="$latency_files" python3 - <<'PY'
import json, os

def quantile(values, q):
    if not values:
        return None
    pos = (len(values) - 1) * q
    lo = int(pos)
    hi = min(len(values) - 1, lo + 1)
    if lo == hi:
        return values[lo]
    return values[lo] + (values[hi] - values[lo]) * (pos - lo)

result_files = [p for p in os.environ.get("RESULT_FILES", "").splitlines() if p]
latency_files = [p for p in os.environ.get("LATENCY_FILES", "").splitlines() if p]
results = []
for path in result_files:
    with open(path, encoding="utf-8") as f:
        results.append(json.load(f))
latencies = []
for path in latency_files:
    if not os.path.exists(path):
        continue
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    latencies.append(float(line))
                except ValueError:
                    pass
latencies.sort()
expected = int(os.environ["EXPECTED"])

def total(key):
    return sum((r.get(key) or 0) for r in results)

def minimum(key):
    vals = [r.get(key) for r in results if isinstance(r.get(key), (int, float))]
    return min(vals) if vals else None

def maximum(key):
    vals = [r.get(key) for r in results if isinstance(r.get(key), (int, float))]
    return max(vals) if vals else None

first = minimum("firstDeliveryAtUnixMs")
last = maximum("lastAckAtUnixMs")
ready = minimum("readyAtUnixMs")
drain_s = (last - first) / 1000.0 if first is not None and last is not None and last > first else 0.0
ready_s = (last - ready) / 1000.0 if ready is not None and last is not None and last > ready else drain_s
unique = total("uniqueEvents")
cpu = total("cpuSeconds")
latency = {
    "count": len(latencies),
    "minMs": round(latencies[0], 3) if latencies else None,
    "p50Ms": round(quantile(latencies, 0.50), 3) if latencies else None,
    "p95Ms": round(quantile(latencies, 0.95), 3) if latencies else None,
    "p99Ms": round(quantile(latencies, 0.99), 3) if latencies else None,
    "maxMs": round(latencies[-1], 3) if latencies else None,
    "meanMs": round(sum(latencies) / len(latencies), 3) if latencies else None,
}
per_consumer = []
for r in results:
    per_consumer.append({
        "name": r.get("name"),
        "eventsAcked": r.get("eventsAcked"),
        "uniqueEvents": r.get("uniqueEvents"),
        "duplicates": r.get("duplicates"),
        "eventsFailed": r.get("eventsFailed"),
        "blobMissingDelta": r.get("blobMissingDelta"),
        "kvGetCalls": r.get("kvGetCalls"),
        "kvMgetCalls": r.get("kvMgetCalls"),
        "kvMgetKeys": r.get("kvMgetKeys"),
        "msgsPerS": r.get("msgsPerS"),
        "activeSeconds": r.get("activeSeconds"),
        "cpuSeconds": r.get("cpuSeconds"),
        "rssPeakBytes": r.get("rssPeakBytes"),
        "latency": r.get("latency"),
        "success": r.get("success"),
    })
combined = {
    "enabled": True,
    "consumerCount": len(results),
    "eventsExpected": expected,
    "eventsAcked": total("eventsAcked"),
    "uniqueEvents": unique,
    "duplicates": total("duplicates"),
    "eventsFailed": total("eventsFailed"),
    "retries": total("retries"),
    "deadLetters": total("deadLetters"),
    "blobMissingDelta": total("blobMissingDelta"),
    "alerts": total("alerts"),
    "kvGetCalls": total("kvGetCalls"),
    "kvMgetCalls": total("kvMgetCalls"),
    "kvMgetKeys": total("kvMgetKeys"),
    "readyAtUnixMs": ready,
    "firstDeliveryAtUnixMs": first,
    "lastAckAtUnixMs": last,
    "drainSeconds": round(drain_s, 6),
    "readyToDoneSeconds": round(ready_s, 6),
    "msgsPerS": round(unique / drain_s, 3) if unique > 0 and drain_s > 0 else 0.0,
    "drainMsgsPerS": round(unique / drain_s, 3) if unique > 0 and drain_s > 0 else 0.0,
    "e2eMsgsPerS": round(unique / drain_s, 3) if unique > 0 and drain_s > 0 else 0.0,
    "maxConsumerMsgsPerS": max((r.get("msgsPerS") or 0.0 for r in results), default=0.0),
    "cpuSeconds": round(cpu, 6),
    "cpuAvgCores": round(cpu / drain_s, 6) if drain_s > 0 else 0.0,
    "rssPeakSumBytes": total("rssPeakBytes"),
    "rssPeakMaxBytes": maximum("rssPeakBytes") or 0,
    "latency": latency,
    "perConsumer": per_consumer,
}
with open(os.environ["OUT_FILE"], "w", encoding="utf-8") as f:
    json.dump(combined, f)
PY
}

apply_quotas() {
  local out="$1"
  QUOTAS_ENABLED="$QUOTAS" QUOTA_SPECS="$QUOTA_SPECS" MAP_JSON="$MAP_JSON" OUT_FILE="$out" python3 - <<'PY'
import json, os, subprocess, sys

enabled = os.environ.get("QUOTAS_ENABLED", "1") != "0"
container_map = json.loads(os.environ.get("MAP_JSON") or "{}")
by_service = {service: container for container, service in container_map.items()}
defaults = {
    "arteria": (6.0, 2048),
    "kvrocks": (4.0, 2048),
    "arteria-cdc": (4.0, 1024),
    "arteria-cdc-mongo": (4.0, 1024),
    "mssql": (4.0, 4096),
    "mongo": (4.0, 4096),
}
overrides = {}
raw_specs = os.environ.get("QUOTA_SPECS", "")
for piece in raw_specs.split(","):
    piece = piece.strip()
    if not piece:
        continue
    if "=" not in piece or ":" not in piece.split("=", 1)[1]:
        sys.exit(f"run-bench: invalid --quota spec '{piece}' (expected service=cpus:mem_mib)")
    service, rest = piece.split("=", 1)
    cpu_raw, mem_raw = rest.split(":", 1)
    try:
        cpus = float(cpu_raw)
        mem = int(mem_raw)
    except ValueError:
        sys.exit(f"run-bench: invalid --quota spec '{piece}' (expected service=cpus:mem_mib)")
    if cpus <= 0 or mem <= 0:
        sys.exit(f"run-bench: invalid --quota spec '{piece}' (values must be positive)")
    overrides[service] = (cpus, mem)
for service in overrides:
    if service not in defaults:
        sys.exit(f"run-bench: unknown quota service '{service}' (known: {','.join(defaults)})")

services = {}
all_applied = enabled
for service, (default_cpus, default_mem) in defaults.items():
    cpus, mem = overrides.get(service, (default_cpus, default_mem))
    entry = {
        "cpus": cpus,
        "memory_mib": mem,
        "applied": False,
        "skipped": not enabled,
        "container": by_service.get(service),
        "error": None,
    }
    if not enabled:
        entry["error"] = "disabled"
        services[service] = entry
        continue
    container = by_service.get(service)
    if not container:
        entry["error"] = "container not found"
        all_applied = False
        services[service] = entry
        continue
    cpu_arg = f"{cpus:g}"
    cmd = ["podman", "update", "--cpus", cpu_arg, "--memory", f"{mem}m", container]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode == 0:
        entry["applied"] = True
        inspect = subprocess.run(
            ["podman", "inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", container],
            capture_output=True, text=True)
        if inspect.returncode == 0:
            parts = inspect.stdout.strip().split()
            if parts:
                try:
                    nano = int(parts[0])
                    entry["effective_cpus"] = round(nano / 1e9, 3) if nano > 0 else None
                except ValueError:
                    entry["effective_cpus"] = None
            if len(parts) > 1:
                try:
                    memory = int(parts[1])
                    entry["effective_memory_bytes"] = memory if memory > 0 else None
                except ValueError:
                    entry["effective_memory_bytes"] = None
    else:
        all_applied = False
        entry["error"] = (proc.stderr or proc.stdout or f"podman update rc={proc.returncode}").strip()[:500]
    services[service] = entry

payload = {"enabled": enabled, "all_applied": all_applied, "services": services}
with open(os.environ["OUT_FILE"], "w", encoding="utf-8") as f:
    json.dump(payload, f, indent=2)
if enabled:
    for service, entry in services.items():
        if entry["applied"]:
            eff = entry.get("effective_cpus")
            mem = entry.get("effective_memory_bytes")
            eff_text = f"effective cpus={eff if eff is not None else '?'} mem={mem if mem is not None else '?'}B"
            print(f"  quota {service}: {entry['cpus']:g} CPU / {entry['memory_mib']} MiB applied ({eff_text})")
        else:
            print(f"  quota {service}: NOT APPLIED ({entry['error']})", file=sys.stderr)
else:
    print("  quotas disabled (--no-quotas / CDC_BENCH_QUOTAS=0)")
PY
}

# Summarize one raw sampler CSV plus optional Prometheus snapshots and append a phase record.
emit_phase() {
  local raw="$1" meta="$2"
  RAW="$raw" META="$meta" MAP_JSON="$MAP_JSON" OUT="$TMP/phases.jsonl" python3 <<'PY'
import csv, json, os

def intv(v, default=0):
    try:
        if v is None or v == "":
            return default
        return int(float(v))
    except Exception:
        return default

with open(os.environ["META"], encoding="utf-8") as f:
    meta = json.load(f)
map_json = json.loads(os.environ.get("MAP_JSON") or "{}")
with open(os.environ["RAW"], newline="", encoding="utf-8") as f:
    rows = list(csv.DictReader(f))
if not rows:
    raise SystemExit("no samples found in " + os.environ["RAW"])

by_service = {}
for row in rows:
    service = map_json.get(row["container"], row["container"])
    by_service.setdefault(service, []).append(row)

def parse_prom(path):
    out = {}
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) < 2:
                continue
            try:
                out[parts[0]] = float(parts[1])
            except ValueError:
                pass
    return out

def histogram_quantile(delta, base, q):
    buckets = []
    for key, val in delta.items():
        if not key.startswith(base + "_bucket{"):
            continue
        label = key.split("{", 1)[1].rsplit("}", 1)[0]
        le = None
        for part in label.split(","):
            if part.startswith("le="):
                raw = part[3:].strip('"')
                if raw in ("+Inf", "Inf"):
                    le = float("inf")
                else:
                    try:
                        le = float(raw)
                    except ValueError:
                        pass
        if le is not None and val >= 0:
            buckets.append((le, val))
    if not buckets:
        return None
    buckets.sort(key=lambda item: item[0])
    total = buckets[-1][1]
    if total <= 0:
        return None
    target = q * total
    prev_bound = 0.0
    prev_count = 0.0
    for bound, count in buckets:
        if count >= target:
            if bound == float("inf"):
                return prev_bound
            if count <= prev_count:
                return bound
            frac = (target - prev_count) / (count - prev_count)
            return prev_bound + frac * (bound - prev_bound)
        prev_bound = bound
        prev_count = count
    return prev_bound

def parse_number(value):
    raw = value.strip()
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        return raw

def parse_kvrocks_info(path):
    fields, dbs, commands = {}, {}, {}
    if not path or not os.path.exists(path):
        return {"fields": fields, "dbs": dbs, "commandstats": commands}
    with open(path, encoding="utf-8", errors="replace") as f:
        for rawline in f:
            line = rawline.strip()
            if not line or line.startswith("#") or ":" not in line:
                continue
            key, value = line.split(":", 1)
            if key.startswith("db") and "=" in value:
                entry = {}
                for part in value.split(","):
                    if "=" in part:
                        k, v = part.split("=", 1)
                        entry[k] = parse_number(v)
                dbs[key] = entry
            elif key.startswith("cmdstat_"):
                entry = {}
                for part in value.split(","):
                    if "=" in part:
                        k, v = part.split("=", 1)
                        entry[k] = parse_number(v)
                commands[key[len("cmdstat_"):]] = entry
            else:
                fields[key] = parse_number(value)
    return {"fields": fields, "dbs": dbs, "commandstats": commands}

def numeric_delta(before, after):
    out = {}
    for key in sorted(set(before) | set(after)):
        if key not in before:
            value = after[key]
            out[key] = value
            continue
        if key not in after:
            continue
        bv, av = before[key], after[key]
        if isinstance(bv, dict) and isinstance(av, dict):
            sub = numeric_delta(bv, av)
            if sub:
                out[key] = sub
        elif isinstance(bv, (int, float)) and not isinstance(bv, bool) \
                and isinstance(av, (int, float)) and not isinstance(av, bool):
            diff = av - bv
            out[key] = round(diff, 6) if isinstance(diff, float) else diff
    return out

engine_metrics = {}
for source, files in (meta.get("metrics") or {}).items():
    before = parse_prom(files["before"])
    after = parse_prom(files["after"])
    delta = {}
    for key in sorted(set(before) | set(after)):
        delta[key] = after.get(key, 0.0) - before.get(key, 0.0)
    count = delta.get("arteria_cdc_batch_commit_seconds_count", 0.0)
    sum_s = delta.get("arteria_cdc_batch_commit_seconds_sum", 0.0)
    p50 = histogram_quantile(delta, "arteria_cdc_batch_commit_seconds", 0.50)
    p99 = histogram_quantile(delta, "arteria_cdc_batch_commit_seconds", 0.99)
    engine_metrics[source] = {
        "delta": {key: round(val, 9) for key, val in delta.items()},
        "batch_commit": {
            "count": round(count, 6),
            "sum_seconds": round(sum_s, 9),
            "avg_ms": round((sum_s / count) * 1000.0, 6) if count > 0 else None,
            "p50_ms": round(p50 * 1000.0, 6) if p50 is not None else None,
            "p99_ms": round(p99 * 1000.0, 6) if p99 is not None else None,
        },
    }

def histogram_summary(delta, base):
    count = delta.get(base + "_count", 0.0)
    sum_s = delta.get(base + "_sum", 0.0)
    p50 = histogram_quantile(delta, base, 0.50)
    p99 = histogram_quantile(delta, base, 0.99)
    return {
        "count": round(count, 6),
        "sum_seconds": round(sum_s, 9),
        "avg_ms": round((sum_s / count) * 1000.0, 6) if count > 0 else None,
        "p50_ms": round(p50 * 1000.0, 6) if p50 is not None else None,
        "p99_ms": round(p99 * 1000.0, 6) if p99 is not None else None,
    }

broker_metrics = None
if meta.get("broker_metrics"):
    bbefore = parse_prom(meta["broker_metrics"]["before"])
    bafter = parse_prom(meta["broker_metrics"]["after"])
    bdelta = {}
    for key in sorted(set(bbefore) | set(bafter)):
        bdelta[key] = bafter.get(key, 0.0) - bbefore.get(key, 0.0)
    hist_bases = sorted({
        key.split("_bucket", 1)[0]
        for key in bafter
        if "_bucket{" in key and not key.startswith("arteria_cluster_")
    })
    broker_metrics = {
        "before": {key: round(val, 9) for key, val in bbefore.items()},
        "after": {key: round(val, 9) for key, val in bafter.items()},
        "delta": {key: round(val, 9) for key, val in bdelta.items()},
        "histograms": {base: histogram_summary(bdelta, base) for base in hist_bases},
    }

kvrocks_stats = None
if meta.get("kvrocks"):
    kbefore = parse_kvrocks_info(meta["kvrocks"]["before"])
    kafter = parse_kvrocks_info(meta["kvrocks"]["after"])
    kvrocks_stats = {
        "before": kbefore,
        "after": kafter,
        "delta": numeric_delta(kbefore, kafter),
    }

min_ts = min(intv(r.get("timestamp_ms")) for r in rows)
max_ts = max(intv(r.get("timestamp_ms")) for r in rows)
sample_wall = (max_ts - min_ts) / 1000.0 if max_ts > min_ts else 0.0
wall = float(meta.get("wall_seconds") or 0)
if wall <= 0:
    wall = sample_wall
if wall <= 0:
    wall = 0.001

events = int(meta.get("events") or 0)
msgs_per_s = (events / wall) if events > 0 else 0.0
write_seconds = float(meta.get("write_seconds") or 0)
write_msgs_per_s = (events / write_seconds) if events > 0 and write_seconds > 0 else 0.0

services = {}
for service, srows in sorted(by_service.items()):
    cpu_usec_delta = sum(max(0, intv(r.get("cpu_usec_delta"))) for r in srows)
    cpu_seconds = cpu_usec_delta / 1_000_000.0
    rss_values = [intv(r.get("rss_bytes")) for r in srows]
    mem_values = [intv(r.get("memory_current_bytes")) for r in srows]
    anon_values = [intv(r.get("anon_bytes")) for r in srows]
    file_values = [intv(r.get("file_bytes")) for r in srows]
    thread_values = [intv(r.get("threads")) for r in srows]
    io_r = max(0, intv(srows[-1].get("io_rbytes")) - intv(srows[0].get("io_rbytes")))
    io_w = max(0, intv(srows[-1].get("io_wbytes")) - intv(srows[0].get("io_wbytes")))
    services[service] = {
        "cpu_seconds": round(cpu_seconds, 6),
        "avg_cores": round(cpu_seconds / wall, 6),
        "cpu_s_per_100k": round(cpu_seconds / (events / 100000.0), 6) if events > 0 else None,
        "rss_start_bytes": rss_values[0],
        "rss_end_bytes": rss_values[-1],
        "rss_peak_bytes": max(rss_values),
        "rss_mean_bytes": int(sum(rss_values) / len(rss_values)),
        "memory_current_peak_bytes": max(mem_values),
        "anon_peak_bytes": max(anon_values),
        "file_peak_bytes": max(file_values),
        "io_rbytes": io_r,
        "io_wbytes": io_w,
        "threads_peak": max(thread_values),
        "threads_end": thread_values[-1],
        "samples": len(srows),
    }

record = {
    "run": int(meta["run"]),
    "scenario": meta["scenario"],
    "source": meta["source"],
    "mode": meta["mode"],
    "phase": meta["phase"],
    "events": events,
    "wall_seconds": round(wall, 6),
    "sample_wall_seconds": round(sample_wall, 6),
    "write_seconds": round(write_seconds, 6),
    "drain_seconds": round(float(meta.get("drain_seconds") or 0), 6),
    "msgs_per_s": round(msgs_per_s, 3),
    "write_msgs_per_s": round(write_msgs_per_s, 3),
    "topic": meta.get("topic"),
    "topic_messages_before": meta.get("topic_messages_before"),
    "topic_messages_after": meta.get("topic_messages_after"),
    "raw_samples": meta.get("raw_samples"),
    "mix": meta.get("mix"),
    "services": services,
    "engine_metrics": engine_metrics,
    "broker_metrics": broker_metrics,
    "kvrocks": kvrocks_stats,
    "e2e": meta.get("e2e"),
    "b5": meta.get("b5"),
    "stress": meta.get("stress"),
}
with open(os.environ["OUT"], "a", encoding="utf-8") as f:
    f.write(json.dumps(record) + "\n")
PY
}

run_b0() {
  local run="$1"
  local raw="$RESULTS/samples-b0-${run}.csv"
  local sql_before="$TMP/b0-sql-${run}-before.prom"
  local sql_after="$TMP/b0-sql-${run}-after.prom"
  local mongo_before="$TMP/b0-mongo-${run}-before.prom"
  local mongo_after="$TMP/b0-mongo-${run}-after.prom"
  local broker_before="$TMP/b0-broker-${run}-before.prom"
  local broker_after="$TMP/b0-broker-${run}-after.prom"
  local kv_before="$TMP/b0-kv-${run}-before.info"
  local kv_after="$TMP/b0-kv-${run}-after.info"
  local meta="$TMP/meta-b0-${run}.json"

  echo "==> B0 idle baseline run ${run}/${RUNS} (${IDLE_SECONDS}s, interval ${INTERVAL_MS}ms)"
  scrape_metrics "$SQL_METRICS_PORT" "$sql_before" || die "cannot scrape SQL engine metrics"
  scrape_metrics "$MONGO_METRICS_PORT" "$mongo_before" || die "cannot scrape Mongo engine metrics"
  scrape_broker_metrics "$broker_before" || die "cannot scrape Arteria broker metrics"
  capture_kvrocks_info "$kv_before" || die "cannot capture Kvrocks INFO"
  "$SCRIPT_DIR/sample-cgroup.sh" --duration "$IDLE_SECONDS" --interval-ms "$INTERVAL_MS" \
    --output "$raw" "${CONTAINERS[@]}" || die "B0 cgroup sampling failed"
  scrape_metrics "$SQL_METRICS_PORT" "$sql_after" || die "cannot scrape SQL engine metrics"
  scrape_metrics "$MONGO_METRICS_PORT" "$mongo_after" || die "cannot scrape Mongo engine metrics"
  scrape_broker_metrics "$broker_after" || die "cannot scrape Arteria broker metrics"
  capture_kvrocks_info "$kv_after" || die "cannot capture Kvrocks INFO"

  cat > "$meta" <<EOF
{
  "run": ${run},
  "scenario": "B0-idle",
  "source": "none",
  "mode": "idle",
  "phase": "idle",
  "events": 0,
  "wall_seconds": 0,
  "write_seconds": 0,
  "drain_seconds": 0,
  "topic": null,
  "topic_messages_before": null,
  "topic_messages_after": null,
  "raw_samples": "samples-b0-${run}.csv",
  "metrics": {
    "mssql": {"before": "${sql_before}", "after": "${sql_after}"},
    "mongo": {"before": "${mongo_before}", "after": "${mongo_after}"}
  },
  "broker_metrics": {"before": "${broker_before}", "after": "${broker_after}"},
  "kvrocks": {"before": "${kv_before}", "after": "${kv_after}"}
}
EOF
  emit_phase "$raw" "$meta"
}

run_b2() {
  local run="$1" source="$2" prefix="${3:-B2}"
  local label count engine_service metric_port topic
  local prefix_lc mode scenario
  if [[ "$source" == "mssql" ]]; then
    label="SQL Server"
    count="$SQL_ROWS"
    engine_service="arteria-cdc"
    metric_port="$SQL_METRICS_PORT"
    topic="cdc.siscred.dbo.Orders"
  else
    label="MongoDB"
    count="$MONGO_DOCS"
    engine_service="arteria-cdc-mongo"
    metric_port="$MONGO_METRICS_PORT"
    topic="cdc.mongo-it.orders"
  fi

  prefix_lc="$(printf '%s' "$prefix" | tr '[:upper:]' '[:lower:]')"
  if [[ "$prefix" == "B4" ]]; then
    mode="always-kv"
    scenario="${prefix}-${source}-always-kv"
  else
    mode="inline"
    scenario="${prefix}-${source}-inline"
  fi
  local raw="$RESULTS/samples-${prefix_lc}-${source}-${run}.csv"
  local before_metrics="$TMP/${prefix_lc}-${source}-${run}-before.prom"
  local after_metrics="$TMP/${prefix_lc}-${source}-${run}-after.prom"
  local broker_before="$TMP/${prefix_lc}-${source}-${run}-broker-before.prom"
  local broker_after="$TMP/${prefix_lc}-${source}-${run}-broker-after.prom"
  local kv_before="$TMP/${prefix_lc}-${source}-${run}-kv-before.info"
  local kv_after="$TMP/${prefix_lc}-${source}-${run}-kv-after.info"
  local meta="$TMP/meta-${prefix_lc}-${source}-${run}.json"
  local e2e_out="$TMP/e2e-${prefix_lc}-${source}-${run}.json"
  local e2e_ready="$TMP/e2e-${prefix_lc}-${source}-${run}.ready"
  local e2e_log="$TMP/e2e-${prefix_lc}-${source}-${run}.log"
  local e2e_pid=""

  echo "==> ${prefix} ${label} ${mode} bulk publish run ${run}/${RUNS} (${count} events)"
  warmup_source "$source" "inline" "$run" "$prefix"
  if ((E2E == 1)); then
    local e2e_sub="cdc.bench.${RUN_TAG}.${source}.e2e"
    local pre_out="$TMP/e2e-pre-${prefix_lc}-${source}-${run}.json"
    local pre_ready="$TMP/e2e-pre-${prefix_lc}-${source}-${run}.ready"
    local pre_log="$TMP/e2e-pre-${prefix_lc}-${source}-${run}.log"
    start_harness_consumer "$e2e_sub" "$topic" 0 "$pre_out" "$pre_ready" "$pre_log" \
      "pre-${source}-${prefix_lc}-${run}" "" "" "" 1000
    wait_harness_consumer "$CONSUMER_PID" "$pre_out" "$pre_log" "E2E pre-drain ${prefix} ${label}"
    start_harness_consumer "$e2e_sub" "$topic" "$count" \
      "$e2e_out" "$e2e_ready" "$e2e_log" "${source}-${prefix_lc}-${run}"
    e2e_pid="$CONSUMER_PID"
  fi
  scrape_metrics "$metric_port" "$before_metrics" || die "cannot scrape ${label} engine metrics"
  scrape_broker_metrics "$broker_before" || die "cannot scrape Arteria broker metrics"
  capture_kvrocks_info "$kv_before" || die "cannot capture Kvrocks INFO"
  local base_pub topic_before
  base_pub="$(metric_from_file "$before_metrics" arteria_cdc_events_published_total)"
  base_pub="${base_pub:-0}"
  topic_before="$(topic_messages "$topic" 2>/dev/null || echo 0)"
  topic_before="${topic_before:-0}"

  "$SCRIPT_DIR/sample-cgroup.sh" --duration 0 --interval-ms "$INTERVAL_MS" \
    --output "$raw" "${CONTAINERS[@]}" &
  SAMPLER_PID=$!
  local waited=0
  while [[ ! -s "$raw" ]] && ((waited < 100)); do
    sleep 0.05
    waited=$((waited + 1))
  done
  [[ -s "$raw" ]] || die "cgroup sampler did not start for ${prefix} $source"
  sleep 0.05

  local write_start_ms write_end_ms end_ms
  write_start_ms="$(now_ms)"
  if [[ "$source" == "mssql" ]]; then
    bulk_insert_sql "$count" || die "SQL Server bulk insert failed"
  else
    bulk_insert_mongo "$count" || die "MongoDB bulk insert failed"
  fi
  write_end_ms="$(now_ms)"

  if ! wait_for_drain "$metric_port" "$count" "$topic" "$topic_before" "$base_pub" "$DRAIN_TIMEOUT"; then
    scrape_metrics "$metric_port" "$after_metrics" || true
    kill -TERM "$SAMPLER_PID" 2>/dev/null || true
    wait "$SAMPLER_PID" 2>/dev/null || true
    SAMPLER_PID=""
    die "${prefix} ${label} did not drain ${count} events within ${DRAIN_TIMEOUT}s"
  fi
  end_ms="$(now_ms)"
  kill -TERM "$SAMPLER_PID" 2>/dev/null || true
  wait "$SAMPLER_PID" 2>/dev/null || true
  SAMPLER_PID=""
  scrape_metrics "$metric_port" "$after_metrics" || die "cannot scrape ${label} engine metrics after phase"
  scrape_broker_metrics "$broker_after" || die "cannot scrape Arteria broker metrics after phase"
  capture_kvrocks_info "$kv_after" || die "cannot capture Kvrocks INFO after phase"
  local topic_after
  topic_after="$(topic_messages "$topic" 2>/dev/null || echo 0)"
  topic_after="${topic_after:-0}"

  local wall_s write_s drain_s
  wall_s="$(awk -v a="$write_start_ms" -v b="$end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"
  write_s="$(awk -v a="$write_start_ms" -v b="$write_end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"
  drain_s="$(awk -v a="$write_end_ms" -v b="$end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"

  cat > "$meta" <<EOF
{
  "run": ${run},
  "scenario": "${scenario}",
  "source": "${source}",
  "mode": "${mode}",
  "phase": "load-drain",
  "events": ${count},
  "wall_seconds": ${wall_s},
  "write_seconds": ${write_s},
  "drain_seconds": ${drain_s},
  "topic": "${topic}",
  "topic_messages_before": ${topic_before},
  "topic_messages_after": ${topic_after},
  "raw_samples": "samples-${prefix_lc}-${source}-${run}.csv",
  "metrics": {
    "${source}": {"before": "${before_metrics}", "after": "${after_metrics}"}
  },
  "broker_metrics": {"before": "${broker_before}", "after": "${broker_after}"},
  "kvrocks": {"before": "${kv_before}", "after": "${kv_after}"}
}
EOF
  if [[ "$prefix" == "B4" ]]; then
    local inline_before inline_after off_before off_after
    inline_before="$(metric_from_file "$before_metrics" arteria_cdc_events_inline_total)"
    inline_after="$(metric_from_file "$after_metrics" arteria_cdc_events_inline_total)"
    off_before="$(metric_from_file "$before_metrics" arteria_cdc_events_offloaded_total)"
    off_after="$(metric_from_file "$after_metrics" arteria_cdc_events_offloaded_total)"
    if ! awk -v a="${inline_after:-0}" -v b="${inline_before:-0}" 'BEGIN { exit !((a - b) == 0) }'; then
      die "B4 ${label} published inline events while inline_max_bytes=0"
    fi
    if ! awk -v a="${off_after:-0}" -v b="${off_before:-0}" -v n="$count" 'BEGIN { exit !((a - b) >= n) }'; then
      die "B4 ${label} offloaded event count did not advance by ${count}"
    fi
  fi
  if [[ -n "$e2e_pid" ]]; then
    wait_harness_consumer "$e2e_pid" "$e2e_out" "$e2e_log" "${prefix} ${label} E2E consumer"
    attach_e2e_meta "$meta" "$e2e_out" "$write_start_ms" "$count"
  fi
  emit_phase "$raw" "$meta"
  echo "    ${label}: wall=${wall_s}s (write=${write_s}s drain=${drain_s}s), engine=${engine_service}"
}

run_mixed() {
  local run="$1" source="$2" prefix="$3"
  local label count engine_service metric_port topic source_id mode scenario
  local mix_mode mix_kind batch tick_ms
  local raw prefix_lc script_file counts_json tier_s tier_m tier_l
  local before_metrics after_metrics broker_before broker_after kv_before kv_after meta
  local base_pub topic_before topic_after
  local roots_before chunks_before roots_after chunks_after blob_counts
  local write_start_ms write_end_ms end_ms wall_s write_s drain_s
  local inline_before inline_after inline_delta off_before off_after off_delta
  local roots_delta chunks_delta rate_json duration_json tick_json

  if [[ "$source" == "mssql" ]]; then
    label="SQL Server"
    engine_service="arteria-cdc"
    metric_port="$SQL_METRICS_PORT"
    topic="cdc.siscred.dbo.Orders"
    source_id="siscred"
  else
    label="MongoDB"
    engine_service="arteria-cdc-mongo"
    metric_port="$MONGO_METRICS_PORT"
    topic="cdc.mongo-it.orders"
    source_id="mongo-it"
  fi

  if [[ "$prefix" == "B1" ]]; then
    mix_mode="b1"
    mix_kind="steady"
    mode="steady-mix"
    scenario="B1-${source}-steady-mix"
    count="$MIX_COUNT"
    batch="$MIX_BATCH"
    tick_ms="$MIX_TICK_MS"
    rate_json="$MIX_RATE"
    duration_json="$MIX_DURATION"
    tick_json="$tick_ms"
  else
    mix_mode="b3"
    mix_kind="hybrid"
    mode="hybrid-mix"
    scenario="B3-${source}-hybrid-mix"
    if [[ "$source" == "mssql" ]]; then
      count="$SQL_ROWS"
      batch="$B3_BATCH_SQL"
    else
      count="$MONGO_DOCS"
      batch="$B3_BATCH_MONGO"
    fi
    tick_ms=0
    rate_json="null"
    duration_json="null"
    tick_json="null"
  fi

  prefix_lc="$(printf '%s' "$prefix" | tr '[:upper:]' '[:lower:]')"
  raw="$RESULTS/samples-${prefix_lc}-${source}-${run}.csv"
  before_metrics="$TMP/${prefix_lc}-${source}-${run}-before.prom"
  after_metrics="$TMP/${prefix_lc}-${source}-${run}-after.prom"
  broker_before="$TMP/${prefix_lc}-${source}-${run}-broker-before.prom"
  broker_after="$TMP/${prefix_lc}-${source}-${run}-broker-after.prom"
  kv_before="$TMP/${prefix_lc}-${source}-${run}-kv-before.info"
  kv_after="$TMP/${prefix_lc}-${source}-${run}-kv-after.info"
  script_file="$TMP/mix-${prefix_lc}-${source}-${run}.script"
  meta="$TMP/meta-${prefix_lc}-${source}-${run}.json"
  local e2e_out="$TMP/e2e-${prefix_lc}-${source}-${run}.json"
  local e2e_ready="$TMP/e2e-${prefix_lc}-${source}-${run}.ready"
  local e2e_log="$TMP/e2e-${prefix_lc}-${source}-${run}.log"
  local e2e_pid=""

  counts_json="$(python3 "$SCRIPT_DIR/bench-mixed.py" --tier-counts --mode "$mix_mode" --count "$count")" \
    || die "cannot compute tier counts for ${prefix} ${source}"
  read -r tier_s tier_m tier_l < <(
    COUNT_JSON="$counts_json" python3 -c 'import json, os; d = json.loads(os.environ["COUNT_JSON"]); print(d["s"], d["m"], d["l"])'
  )
  python3 "$SCRIPT_DIR/bench-mixed.py" --source "$source" --mode "$mix_mode" --count "$count" \
    --batch "$batch" --tick-ms "$tick_ms" --output "$script_file" \
    || die "cannot generate ${prefix} ${source} mixed workload"

  echo "==> ${prefix} ${label} ${mix_kind} mix run ${run}/${RUNS} (${count} events: S=${tier_s} M=${tier_m} L=${tier_l}, batch=${batch})"
  warmup_source "$source" "mixed-${mix_mode}" "$run" "$prefix"
  if ((E2E == 1)); then
    local e2e_sub="cdc.bench.${RUN_TAG}.${source}.e2e"
    local pre_out="$TMP/e2e-pre-${prefix_lc}-${source}-${run}.json"
    local pre_ready="$TMP/e2e-pre-${prefix_lc}-${source}-${run}.ready"
    local pre_log="$TMP/e2e-pre-${prefix_lc}-${source}-${run}.log"
    start_harness_consumer "$e2e_sub" "$topic" 0 "$pre_out" "$pre_ready" "$pre_log" \
      "pre-${source}-${prefix_lc}-${run}" "" "" "" 1000
    wait_harness_consumer "$CONSUMER_PID" "$pre_out" "$pre_log" "E2E pre-drain ${prefix} ${label}"
    start_harness_consumer "$e2e_sub" "$topic" "$count" \
      "$e2e_out" "$e2e_ready" "$e2e_log" "${source}-${prefix_lc}-${run}"
    e2e_pid="$CONSUMER_PID"
  fi
  scrape_metrics "$metric_port" "$before_metrics" || die "cannot scrape ${label} engine metrics"
  scrape_broker_metrics "$broker_before" || die "cannot scrape Arteria broker metrics"
  capture_kvrocks_info "$kv_before" || die "cannot capture Kvrocks INFO"
  base_pub="$(metric_from_file "$before_metrics" arteria_cdc_events_published_total)"
  base_pub="${base_pub:-0}"
  topic_before="$(topic_messages "$topic" 2>/dev/null || echo 0)"
  topic_before="${topic_before:-0}"
  blob_counts="$(blob_key_counts "$source_id")" || die "cannot count Kvrocks blob keys before phase"
  read -r roots_before chunks_before <<< "$blob_counts"

  "$SCRIPT_DIR/sample-cgroup.sh" --duration 0 --interval-ms "$INTERVAL_MS" \
    --output "$raw" "${CONTAINERS[@]}" &
  SAMPLER_PID=$!
  local waited=0
  while [[ ! -s "$raw" ]] && ((waited < 100)); do
    sleep 0.05
    waited=$((waited + 1))
  done
  [[ -s "$raw" ]] || die "cgroup sampler did not start for ${prefix} $source"
  sleep 0.05

  write_start_ms="$(now_ms)"
  if [[ "$source" == "mssql" ]]; then
    podman exec -i "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" \
      -d cdc_test -b < "$script_file" >/dev/null || die "${prefix} SQL Server mixed load failed"
  else
    podman exec -i "$MONGO" mongosh --quiet --port 27017 cdc_test \
      < "$script_file" >/dev/null || die "${prefix} MongoDB mixed load failed"
  fi
  write_end_ms="$(now_ms)"

  if ! wait_for_drain "$metric_port" "$count" "$topic" "$topic_before" "$base_pub" "$DRAIN_TIMEOUT"; then
    scrape_metrics "$metric_port" "$after_metrics" || true
    kill -TERM "$SAMPLER_PID" 2>/dev/null || true
    wait "$SAMPLER_PID" 2>/dev/null || true
    SAMPLER_PID=""
    die "${prefix} ${label} did not drain ${count} events within ${DRAIN_TIMEOUT}s"
  fi
  end_ms="$(now_ms)"
  kill -TERM "$SAMPLER_PID" 2>/dev/null || true
  wait "$SAMPLER_PID" 2>/dev/null || true
  SAMPLER_PID=""
  scrape_metrics "$metric_port" "$after_metrics" || die "cannot scrape ${label} engine metrics after phase"
  scrape_broker_metrics "$broker_after" || die "cannot scrape Arteria broker metrics after phase"
  capture_kvrocks_info "$kv_after" || die "cannot capture Kvrocks INFO after phase"
  topic_after="$(topic_messages "$topic" 2>/dev/null || echo 0)"
  topic_after="${topic_after:-0}"
  blob_counts="$(blob_key_counts "$source_id")" || die "cannot count Kvrocks blob keys after phase"
  read -r roots_after chunks_after <<< "$blob_counts"

  wall_s="$(awk -v a="$write_start_ms" -v b="$end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"
  write_s="$(awk -v a="$write_start_ms" -v b="$write_end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"
  drain_s="$(awk -v a="$write_end_ms" -v b="$end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"

  inline_before="$(metric_from_file "$before_metrics" arteria_cdc_events_inline_total)"
  inline_after="$(metric_from_file "$after_metrics" arteria_cdc_events_inline_total)"
  off_before="$(metric_from_file "$before_metrics" arteria_cdc_events_offloaded_total)"
  off_after="$(metric_from_file "$after_metrics" arteria_cdc_events_offloaded_total)"
  inline_delta="$(awk -v a="${inline_after:-0}" -v b="${inline_before:-0}" 'BEGIN { printf "%.0f", a - b }')"
  off_delta="$(awk -v a="${off_after:-0}" -v b="${off_before:-0}" 'BEGIN { printf "%.0f", a - b }')"
  roots_delta=$((roots_after - roots_before))
  chunks_delta=$((chunks_after - chunks_before))

  INLINE_DELTA="$inline_delta" OFF_DELTA="$off_delta" ROOTS_DELTA="$roots_delta" \
    CHUNKS_DELTA="$chunks_delta" TIER_S="$tier_s" TIER_M="$tier_m" TIER_L="$tier_l" \
    PREFIX="$prefix" SOURCE="$source" python3 - <<'PY' || die "${prefix} ${source} payload routing assertion failed"
import os, sys
inline = int(os.environ["INLINE_DELTA"])
offloaded = int(os.environ["OFF_DELTA"])
roots = int(os.environ["ROOTS_DELTA"])
chunks = int(os.environ["CHUNKS_DELTA"])
s = int(os.environ["TIER_S"])
m = int(os.environ["TIER_M"])
l = int(os.environ["TIER_L"])
errors = []
if inline != s:
    errors.append(f"inline delta {inline} != Tier S count {s}")
if offloaded != m + l:
    errors.append(f"offloaded delta {offloaded} != Tier M+L count {m + l}")
if roots != m + l:
    errors.append(f"Kvrocks root key delta {roots} != offloaded count {m + l}")
if chunks < l:
    errors.append(f"Kvrocks chunk key delta {chunks} < Tier L count {l} (large events not chunked)")
if errors:
    print("routing check failed: " + "; ".join(errors), file=sys.stderr)
    sys.exit(1)
PY

  cat > "$meta" <<EOF
{
  "run": ${run},
  "scenario": "${scenario}",
  "source": "${source}",
  "mode": "${mode}",
  "phase": "load-drain",
  "events": ${count},
  "wall_seconds": ${wall_s},
  "write_seconds": ${write_s},
  "drain_seconds": ${drain_s},
  "topic": "${topic}",
  "topic_messages_before": ${topic_before},
  "topic_messages_after": ${topic_after},
  "raw_samples": "samples-${prefix_lc}-${source}-${run}.csv",
  "mix": {
    "kind": "${mix_kind}",
    "target_rate_msgs_per_s": ${rate_json},
    "duration_seconds": ${duration_json},
    "batch_size": ${batch},
    "tick_ms": ${tick_json},
    "tier_payload_chars": {"s": 1024, "m": 196608, "l": 1048576},
    "tier_counts": {"s": ${tier_s}, "m": ${tier_m}, "l": ${tier_l}},
    "routing": {
      "inline_delta": ${inline_delta},
      "offloaded_delta": ${off_delta},
      "expected_inline": ${tier_s},
      "expected_offloaded": $((tier_m + tier_l)),
      "blob_roots_delta": ${roots_delta},
      "blob_chunks_delta": ${chunks_delta},
      "verified": true
    }
  },
  "metrics": {
    "${source}": {"before": "${before_metrics}", "after": "${after_metrics}"}
  },
  "broker_metrics": {"before": "${broker_before}", "after": "${broker_after}"},
  "kvrocks": {"before": "${kv_before}", "after": "${kv_after}"}
}
EOF
  if [[ -n "$e2e_pid" ]]; then
    wait_harness_consumer "$e2e_pid" "$e2e_out" "$e2e_log" "${prefix} ${label} E2E consumer"
    attach_e2e_meta "$meta" "$e2e_out" "$write_start_ms" "$count"
  fi
  emit_phase "$raw" "$meta"
  echo "    ${label}: wall=${wall_s}s (write=${write_s}s drain=${drain_s}s), engine=${engine_service}, routing verified S=${tier_s} inline / M+L=$((tier_m + tier_l)) offloaded (${chunks_delta} chunk keys)"
}

run_b5() {
  local run="$1" source="$2"
  local label topic source_table source_id kind metric_port
  if [[ "$source" == "mssql" ]]; then
    label="SQL Server"
    topic="cdc.siscred.dbo.Orders"
    source_table="dbo.Orders"
    source_id="siscred"
    kind="mssql"
    metric_port="$SQL_METRICS_PORT"
  else
    label="MongoDB"
    topic="cdc.mongo-it.orders"
    source_table="orders"
    source_id="mongo-it"
    kind="mongo"
    metric_port="$MONGO_METRICS_PORT"
  fi

  echo "==> B5 ${label} consumer backlog drain run ${run}/${RUNS} (backlog=${BACKLOG}, consumers=${B5_CONSUMERS})"
  if ((WARMUP_EVENTS > 0)); then
    local warm_sub="cdc.bench.${RUN_TAG}.${source}.b5.r${run}.warmup"
    local warm_topic="cdc.bench.${RUN_TAG}.${source}.b5.r${run}.warmup.t"
    local warm_pub="$TMP/b5-warmup-pub-${source}-${run}.json"
    local warm_pub_log="$TMP/b5-warmup-pub-${source}-${run}.log"
    local warm_out="$TMP/b5-warmup-consumer-${source}-${run}.json"
    local warm_ready="$TMP/b5-warmup-consumer-${source}-${run}.ready"
    local warm_log="$TMP/b5-warmup-consumer-${source}-${run}.log"
    echo "==> B5 warmup ${label} run ${run} (${WARMUP_EVENTS} events, excluded from results)"
    if ! dotnet "$HARNESS_DLL" publish \
      --broker "127.0.0.1:${CDC_ARTERIA_PORT}" --token "$TOKEN" \
      --kv "redis://127.0.0.1:${KV_PORT}" --topic "$warm_topic" --subscription "$warm_sub" \
      --count "$WARMUP_EVENTS" --source "$source_id" --table "$source_table" --kind "$kind" \
      --name "bench-b5-warmup-pub-${source}-${run}" --output "$warm_pub" >"$warm_pub_log" 2>&1; then
      cat "$warm_pub_log" >&2 || true
      die "B5 warmup publisher failed for ${label}"
    fi
    start_harness_consumer "$warm_sub" "$warm_topic" "$WARMUP_EVENTS" "$warm_out" "$warm_ready" \
      "$warm_log" "${source}-b5-warmup-${run}"
    wait_harness_consumer "$CONSUMER_PID" "$warm_out" "$warm_log" "B5 ${label} warmup"
  fi

  local -a b5_counts
  IFS=',' read -ra b5_counts <<< "$B5_CONSUMERS"
  local c
  for c in "${b5_counts[@]}"; do
    local scenario="B5-${source}-c${c}-backlog-drain"
    local prefix="b5-${source}-c${c}"
    local raw="$RESULTS/samples-${prefix}-${run}.csv"
    local before_metrics="$TMP/${prefix}-${run}-before.prom"
    local after_metrics="$TMP/${prefix}-${run}-after.prom"
    local broker_before="$TMP/${prefix}-${run}-broker-before.prom"
    local broker_after="$TMP/${prefix}-${run}-broker-after.prom"
    local kv_before="$TMP/${prefix}-${run}-kv-before.info"
    local kv_after="$TMP/${prefix}-${run}-kv-after.info"
    local meta="$TMP/meta-${prefix}-${run}.json"
    local pub_out="$TMP/${prefix}-${run}-publish.json"
    local pub_log="$TMP/${prefix}-${run}-publish.log"
    local combined="$TMP/${prefix}-${run}-e2e.json"
    local start_file="$TMP/${prefix}-${run}-start"
    local subscription="cdc.bench.${RUN_TAG}.${source}.b5.c${c}.r${run}"
    local phase_topic="cdc.bench.${RUN_TAG}.${source}.b5.c${c}.r${run}.t"
    local base_pub topic_before topic_after publish_start_ms publish_end_ms end_ms

    scrape_metrics "$metric_port" "$before_metrics" || die "cannot scrape ${label} engine metrics for B5"
    scrape_broker_metrics "$broker_before" || die "cannot scrape Arteria broker metrics for B5"
    capture_kvrocks_info "$kv_before" || die "cannot capture Kvrocks INFO for B5"
    base_pub="$(metric_from_file "$before_metrics" arteria_cdc_events_published_total)"
    base_pub="${base_pub:-0}"
    topic_before="$(topic_messages "$phase_topic" 2>/dev/null || echo 0)"
    topic_before="${topic_before:-0}"

    "$SCRIPT_DIR/sample-cgroup.sh" --duration 0 --interval-ms "$INTERVAL_MS" \
      --output "$raw" "${CONTAINERS[@]}" &
    SAMPLER_PID=$!
    local waited=0
    while [[ ! -s "$raw" ]] && ((waited < 100)); do
      sleep 0.05
      waited=$((waited + 1))
    done
    [[ -s "$raw" ]] || die "cgroup sampler did not start for B5 ${label} c=${c}"
    sleep 0.05

    publish_start_ms="$(now_ms)"
    if ! dotnet "$HARNESS_DLL" publish \
      --broker "127.0.0.1:${CDC_ARTERIA_PORT}" --token "$TOKEN" \
      --kv "redis://127.0.0.1:${KV_PORT}" --topic "$phase_topic" --subscription "$subscription" \
      --count "$BACKLOG" --source "$source_id" --table "$source_table" --kind "$kind" \
      --name "bench-b5-pub-${source}-c${c}-${run}" --output "$pub_out" >"$pub_log" 2>&1; then
      kill -TERM "$SAMPLER_PID" 2>/dev/null || true
      wait "$SAMPLER_PID" 2>/dev/null || true
      SAMPLER_PID=""
      cat "$pub_log" >&2 || true
      die "B5 publisher failed for ${label} c=${c}"
    fi
    publish_end_ms="$(now_ms)"

    local -a c_pids=() c_outs=() c_logs=() c_preps=() c_lats=()
    rm -f "$start_file"
    local idx
    for ((idx = 1; idx <= c; idx++)); do
      local out="$TMP/${prefix}-${run}-consumer-${idx}.json"
      local ready="$TMP/${prefix}-${run}-consumer-${idx}.ready"
      local log="$TMP/${prefix}-${run}-consumer-${idx}.log"
      local lat="$TMP/${prefix}-${run}-consumer-${idx}.latency"
      local prep="$TMP/${prefix}-${run}-consumer-${idx}.prepared"
      start_harness_consumer "$subscription" "$phase_topic" 0 "$out" "$ready" "$log" \
        "${source}-b5-c${c}-${idx}-${run}" "$lat" "$prep" "$start_file"
      c_pids+=("$CONSUMER_PID")
      c_outs+=("$out")
      c_logs+=("$log")
      c_preps+=("$prep")
      c_lats+=("$lat")
    done
    touch "$start_file"
    for idx in "${!c_pids[@]}"; do
      wait_harness_consumer "${c_pids[$idx]}" "${c_outs[$idx]}" "${c_logs[$idx]}" \
        "B5 ${label} c=${c} consumer $((idx + 1))"
    done
    end_ms="$(now_ms)"
    kill -TERM "$SAMPLER_PID" 2>/dev/null || true
    wait "$SAMPLER_PID" 2>/dev/null || true
    SAMPLER_PID=""
    scrape_metrics "$metric_port" "$after_metrics" || die "cannot scrape ${label} engine metrics after B5"
    scrape_broker_metrics "$broker_after" || die "cannot scrape Arteria broker metrics after B5"
    capture_kvrocks_info "$kv_after" || die "cannot capture Kvrocks INFO after B5"
    topic_after="$(topic_messages "$phase_topic" 2>/dev/null || echo 0)"
    topic_after="${topic_after:-0}"

    local result_files latency_files
    result_files="$(printf '%s\n' "${c_outs[@]}")"
    latency_files="$(printf '%s\n' "${c_lats[@]}")"
    combine_b5_results "$combined" "$BACKLOG" "$result_files" "$latency_files"

    COMBINED="$combined" EXPECTED="$BACKLOG" CONS="$c" python3 - <<'PY' || die "B5 ${label} c=${c} assertions failed"
import json, os, sys
with open(os.environ["COMBINED"], encoding="utf-8") as f:
    e = json.load(f)
expected = int(os.environ["EXPECTED"])
cons = int(os.environ["CONS"])
errors = []
if e.get("consumerCount") != cons:
    errors.append(f"consumerCount {e.get('consumerCount')} != {cons}")
if e.get("uniqueEvents") != expected:
    errors.append(f"uniqueEvents {e.get('uniqueEvents')} != backlog {expected}")
if (e.get("eventsAcked") or 0) < expected:
    errors.append(f"eventsAcked {e.get('eventsAcked')} < backlog {expected}")
if e.get("eventsFailed"):
    errors.append(f"eventsFailed {e.get('eventsFailed')}")
if e.get("blobMissingDelta"):
    errors.append(f"blobMissingDelta {e.get('blobMissingDelta')}")
if e.get("alerts"):
    errors.append(f"alerts {e.get('alerts')}")
if e.get("deadLetters"):
    errors.append(f"deadLetters {e.get('deadLetters')}")
for item in e.get("perConsumer", []):
    if item.get("success") is not True:
        errors.append(f"consumer {item.get('name')} not successful")
if errors:
    print("B5 assertion failed: " + "; ".join(errors), file=sys.stderr)
    sys.exit(1)
PY

    local pub_wall_s drain_s last_ack_ms wall_s write_s
    read -r pub_wall_s drain_s last_ack_ms < <(
      COMBINED="$combined" PUB="$pub_out" python3 - <<'PY'
import json, os
with open(os.environ["PUB"], encoding="utf-8") as f:
    pub = json.load(f)
with open(os.environ["COMBINED"], encoding="utf-8") as f:
    e2e = json.load(f)
print(pub.get("wallSeconds", 0), e2e.get("drainSeconds", 0), e2e.get("lastAckAtUnixMs") or 0)
PY
    )
    if awk -v v="$last_ack_ms" 'BEGIN { exit !(v + 0 > 0) }'; then
      end_ms="$last_ack_ms"
    fi
    wall_s="$(awk -v a="$publish_start_ms" -v b="$end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"
    write_s="$pub_wall_s"

    cat > "$meta" <<EOF
{
  "run": ${run},
  "scenario": "${scenario}",
  "source": "${source}",
  "mode": "consumer-drain",
  "phase": "backlog-drain",
  "events": ${BACKLOG},
  "wall_seconds": ${wall_s},
  "write_seconds": ${write_s},
  "drain_seconds": ${drain_s},
  "topic": "${phase_topic}",
  "topic_messages_before": ${topic_before},
  "topic_messages_after": ${topic_after},
  "raw_samples": "samples-${prefix}-${run}.csv",
  "metrics": {
    "${source}": {"before": "${before_metrics}", "after": "${after_metrics}"}
  },
  "broker_metrics": {"before": "${broker_before}", "after": "${broker_after}"},
  "kvrocks": {"before": "${kv_before}", "after": "${kv_after}"}
}
EOF
    META="$meta" E2E_FILE="$combined" PUB_FILE="$pub_out" BACKLOG="$BACKLOG" CONS="$c" python3 - <<'PY'
import json, os
with open(os.environ["META"], encoding="utf-8") as f:
    meta = json.load(f)
with open(os.environ["E2E_FILE"], encoding="utf-8") as f:
    e2e = json.load(f)
with open(os.environ["PUB_FILE"], encoding="utf-8") as f:
    pub = json.load(f)
meta["e2e"] = e2e
meta["b5"] = {
    "backlog": int(os.environ["BACKLOG"]),
    "consumer_count": int(os.environ["CONS"]),
    "publish": pub,
}
with open(os.environ["META"], "w", encoding="utf-8") as f:
    json.dump(meta, f)
PY
    emit_phase "$raw" "$meta"
    echo "    ${label} c=${c}: backlog=${BACKLOG} publish=${write_s}s drain=${drain_s}s"
  done
}

run_b6() {
  local run="$1" source="$2"
  local label metric_port topic source_id engine_service
  if [[ "$source" == "mssql" ]]; then
    label="SQL Server"
    metric_port="$SQL_METRICS_PORT"
    topic="cdc.siscred.dbo.Orders"
    source_id="siscred"
    engine_service="arteria-cdc"
  else
    label="MongoDB"
    metric_port="$MONGO_METRICS_PORT"
    topic="cdc.mongo-it.orders"
    source_id="mongo-it"
    engine_service="arteria-cdc-mongo"
  fi
  local scenario="B6-${source}-sustained-stress"
  local prefix="b6-${source}"
  local raw="$RESULTS/samples-${prefix}-${run}.csv"
  local stress_out="$RESULTS/stress-${prefix}-${run}.json"
  local window_file="$TMP/stress-${prefix}-${run}.windows.jsonl"
  local before_metrics="$TMP/${prefix}-${source}-${run}-before.prom"
  local after_metrics="$TMP/${prefix}-${source}-${run}-after.prom"
  local broker_before="$TMP/${prefix}-${source}-${run}-broker-before.prom"
  local broker_after="$TMP/${prefix}-${source}-${run}-broker-after.prom"
  local kv_before="$TMP/${prefix}-${source}-${run}-kv-before.info"
  local kv_after="$TMP/${prefix}-${source}-${run}-kv-after.info"
  local meta="$TMP/meta-${prefix}-${source}-${run}.json"
  local e2e_out="$TMP/e2e-${prefix}-${source}-${run}.json"
  local e2e_log="$TMP/e2e-${prefix}-${source}-${run}.log"
  local e2e_ready="$TMP/e2e-${prefix}-${source}-${run}.ready"
  local e2e_pid=""
  local window_pid=""

  local stress_mode="saturation"
  if awk -v r="$STRESS_RATE" 'BEGIN { exit !(r + 0 > 0) }'; then
    stress_mode="paced"
  fi
  echo "==> B6 ${label} sustained ${stress_mode} stress run ${run}/${RUNS} (duration=${STRESS_DURATION}s, rate=${STRESS_RATE}, batch=${STRESS_BATCH}, window=${STRESS_WINDOW_SEC}s)"
  warmup_source "$source" "inline" "$run" "B6"

  local consumer_timeout
  consumer_timeout="$(awk -v d="$STRESS_DURATION" -v t="$STRESS_DRAIN_TIMEOUT" 'BEGIN { printf "%d", d + t + 180 }')"
  if ((E2E == 1)); then
    local e2e_sub="cdc.bench.${RUN_TAG}.${source}.e2e"
    local pre_out="$TMP/e2e-pre-${prefix}-${source}-${run}.json"
    local pre_ready="$TMP/e2e-pre-${prefix}-${source}-${run}.ready"
    local pre_log="$TMP/e2e-pre-${prefix}-${source}-${run}.log"
    start_harness_consumer "$e2e_sub" "$topic" 0 "$pre_out" "$pre_ready" "$pre_log" \
      "pre-${source}-${prefix}-${run}" "" "" "" 1000
    wait_harness_consumer "$CONSUMER_PID" "$pre_out" "$pre_log" "E2E pre-drain B6 ${label}"
    start_harness_consumer "$e2e_sub" "$topic" 0 "$e2e_out" "$e2e_ready" "$e2e_log" \
      "${source}-${prefix}-${run}" "" "" "" 15000 "$consumer_timeout"
    e2e_pid="$CONSUMER_PID"
  fi

  scrape_metrics "$metric_port" "$before_metrics" || die "cannot scrape ${label} engine metrics"
  scrape_broker_metrics "$broker_before" || die "cannot scrape Arteria broker metrics"
  capture_kvrocks_info "$kv_before" || die "cannot capture Kvrocks INFO"
  local base_pub topic_before
  base_pub="$(metric_from_file "$before_metrics" arteria_cdc_events_published_total)"
  base_pub="${base_pub:-0}"
  topic_before="$(topic_messages "$topic" 2>/dev/null || echo 0)"
  topic_before="${topic_before:-0}"

  local duration_ms
  duration_ms="$(awk -v d="$STRESS_DURATION" 'BEGIN { printf "%.0f", d * 1000 }')"

  "$SCRIPT_DIR/sample-cgroup.sh" --duration 0 --interval-ms "$INTERVAL_MS" \
    --output "$raw" "${CONTAINERS[@]}" &
  SAMPLER_PID=$!
  local waited=0
  while [[ ! -s "$raw" ]] && ((waited < 100)); do
    sleep 0.05
    waited=$((waited + 1))
  done
  [[ -s "$raw" ]] || die "cgroup sampler did not start for B6 ${label}"
  sleep 0.05

  local write_start_ms write_end_ms end_ms inserted
  local deadline_ms
  write_start_ms="$(now_ms)"
  deadline_ms=$((write_start_ms + duration_ms))
  inserted=0
  local max_backlog_seen=0
  printf '{"t_ms":%s,"published_total":%s,"topic_messages":%s}\n' \
    "$write_start_ms" "$base_pub" "$topic_before" > "$window_file"
  local done_file="$TMP/stress-${prefix}-${source}-${run}.done"
  rm -f "$done_file"
  (
    while true; do
      sleep "$STRESS_WINDOW_SEC"
      if [[ -f "$done_file" ]]; then break; fi
      local_pub="$(curl -fsS --max-time 5 "http://127.0.0.1:${metric_port}/metrics" 2>/dev/null \
        | awk '$1 == "arteria_cdc_events_published_total" { print $2; exit }')" || local_pub=""
      local_tm="$(topic_messages "$topic" 2>/dev/null || echo 0)" || local_tm=0
      printf '{"t_ms":%s,"published_total":%s,"topic_messages":%s}\n' \
        "$(now_ms)" "${local_pub:-0}" "${local_tm:-0}" >> "$window_file"
    done
  ) &
  window_pid=$!
  ACTIVE_PIDS+=("$window_pid")

  local batch_no=0 backlog
  while (( $(now_ms) < deadline_ms )); do
    if [[ "$source" == "mssql" ]]; then
      bulk_insert_sql "$STRESS_BATCH" || die "B6 ${label} batch $((batch_no + 1)) insert failed"
    else
      bulk_insert_mongo "$STRESS_BATCH" || die "B6 ${label} batch $((batch_no + 1)) insert failed"
    fi
    inserted=$((inserted + STRESS_BATCH))
    batch_no=$((batch_no + 1))
    local pub_now pub_delta
    pub_now="$(curl -fsS --max-time 5 "http://127.0.0.1:${metric_port}/metrics" 2>/dev/null \
      | awk '$1 == "arteria_cdc_events_published_total" { print $2; exit }')" || pub_now="$base_pub"
    pub_now="${pub_now:-$base_pub}"
    pub_delta="$(awk -v p="$pub_now" -v b="$base_pub" 'BEGIN { printf "%.0f", p - b }')"
    backlog=$((inserted - pub_delta))
    if ((backlog < 0)); then backlog=0; fi
    if ((backlog > max_backlog_seen)); then max_backlog_seen=$backlog; fi
    while ((backlog > STRESS_MAX_BACKLOG && $(now_ms) < deadline_ms)); do
      sleep 0.1
      pub_now="$(curl -fsS --max-time 5 "http://127.0.0.1:${metric_port}/metrics" 2>/dev/null \
        | awk '$1 == "arteria_cdc_events_published_total" { print $2; exit }')" || pub_now="$base_pub"
      pub_now="${pub_now:-$base_pub}"
      pub_delta="$(awk -v p="$pub_now" -v b="$base_pub" 'BEGIN { printf "%.0f", p - b }')"
      backlog=$((inserted - pub_delta))
      if ((backlog < 0)); then backlog=0; fi
    done
    if awk -v r="$STRESS_RATE" 'BEGIN { exit !(r + 0 > 0) }'; then
      local target_elapsed_ms elapsed_ms wait_s
      target_elapsed_ms="$(awk -v i="$inserted" -v r="$STRESS_RATE" 'BEGIN { printf "%.0f", i * 1000.0 / r }')"
      elapsed_ms=$(( $(now_ms) - write_start_ms ))
      if ((target_elapsed_ms > elapsed_ms)); then
        wait_s="$(awk -v ms="$((target_elapsed_ms - elapsed_ms))" 'BEGIN { printf "%.3f", ms / 1000.0 }')"
        sleep "$wait_s"
      fi
    fi
  done
  write_end_ms="$(now_ms)"
  touch "$done_file"
  kill "$window_pid" 2>/dev/null || true
  wait "$window_pid" 2>/dev/null || true
  window_pid=""
  if ((inserted <= 0)); then
    die "B6 ${label} producer inserted no events"
  fi
  local end_pub
  end_pub="$(curl -fsS --max-time 5 "http://127.0.0.1:${metric_port}/metrics" 2>/dev/null \
    | awk '$1 == "arteria_cdc_events_published_total" { print $2; exit }')" || end_pub="$base_pub"
  local end_topic
  end_topic="$(topic_messages "$topic" 2>/dev/null || echo 0)"
  printf '{"t_ms":%s,"published_total":%s,"topic_messages":%s}\n' \
    "$write_end_ms" "${end_pub:-$base_pub}" "${end_topic:-0}" >> "$window_file"
  echo "    ${label}: produced ${inserted} rows/docs during stress (max backlog ${max_backlog_seen}); waiting for drain (timeout ${STRESS_DRAIN_TIMEOUT}s)"

  if ! wait_for_drain "$metric_port" "$inserted" "$topic" "$topic_before" "$base_pub" "$STRESS_DRAIN_TIMEOUT"; then
    scrape_metrics "$metric_port" "$after_metrics" || true
    kill -TERM "$SAMPLER_PID" 2>/dev/null || true
    wait "$SAMPLER_PID" 2>/dev/null || true
    SAMPLER_PID=""
    die "B6 ${label} did not drain ${inserted} events within ${STRESS_DRAIN_TIMEOUT}s"
  fi
  end_ms="$(now_ms)"
  kill -TERM "$SAMPLER_PID" 2>/dev/null || true
  wait "$SAMPLER_PID" 2>/dev/null || true
  SAMPLER_PID=""
  scrape_metrics "$metric_port" "$after_metrics" || die "cannot scrape ${label} engine metrics after B6"
  scrape_broker_metrics "$broker_after" || die "cannot scrape Arteria broker metrics after B6"
  capture_kvrocks_info "$kv_after" || die "cannot capture Kvrocks INFO after B6"
  local topic_after
  topic_after="$(topic_messages "$topic" 2>/dev/null || echo 0)"
  topic_after="${topic_after:-0}"

  local wall_s write_s drain_s
  wall_s="$(awk -v a="$write_start_ms" -v b="$end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"
  write_s="$(awk -v a="$write_start_ms" -v b="$write_end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"
  drain_s="$(awk -v a="$write_end_ms" -v b="$end_ms" 'BEGIN { printf "%.6f", (b - a) / 1000 }')"

  cat > "$meta" <<EOF
{
  "run": ${run},
  "scenario": "${scenario}",
  "source": "${source}",
  "mode": "sustained-stress",
  "phase": "sustained",
  "events": ${inserted},
  "wall_seconds": ${wall_s},
  "write_seconds": ${write_s},
  "drain_seconds": ${drain_s},
  "topic": "${topic}",
  "topic_messages_before": ${topic_before},
  "topic_messages_after": ${topic_after},
  "raw_samples": "samples-${prefix}-${source}-${run}.csv",
  "metrics": {
    "${source}": {"before": "${before_metrics}", "after": "${after_metrics}"}
  },
  "broker_metrics": {"before": "${broker_before}", "after": "${broker_after}"},
  "kvrocks": {"before": "${kv_before}", "after": "${kv_after}"}
}
EOF
  if [[ -n "$e2e_pid" ]]; then
    wait_harness_consumer "$e2e_pid" "$e2e_out" "$e2e_log" "B6 ${label} E2E consumer" "$((consumer_timeout + 60))"
    E2E_FILE="$e2e_out" INSERTED="$inserted" python3 - <<'PY' || die "B6 ${label} E2E consumer assertion failed"
import json, os, sys
with open(os.environ["E2E_FILE"], encoding="utf-8") as f:
    e = json.load(f)
inserted = int(os.environ["INSERTED"])
errors = []
if e.get("eventsAcked", 0) < inserted:
    errors.append(f"eventsAcked {e.get('eventsAcked')} < inserted {inserted}")
if e.get("uniqueEvents", 0) < inserted:
    errors.append(f"uniqueEvents {e.get('uniqueEvents')} < inserted {inserted}")
if e.get("eventsFailed"):
    errors.append(f"eventsFailed {e.get('eventsFailed')}")
if e.get("blobMissingDelta"):
    errors.append(f"blobMissingDelta {e.get('blobMissingDelta')}")
if e.get("alerts"):
    errors.append(f"alerts {e.get('alerts')}")
if e.get("timedOut"):
    errors.append("consumer timed out")
if errors:
    print("B6 E2E assertion failed: " + "; ".join(errors), file=sys.stderr)
    sys.exit(1)
PY
    attach_e2e_meta "$meta" "$e2e_out" "$write_start_ms" "$inserted"
  fi

  WINDOW_FILE="$window_file" STRESS_OUT="$stress_out" META="$meta" SOURCE="$source" \
    DURATION="$STRESS_DURATION" RATE="$STRESS_RATE" BATCH="$STRESS_BATCH" \
    MAX_BACKLOG="$STRESS_MAX_BACKLOG" MAX_BACKLOG_SEEN="$max_backlog_seen" \
    WINDOW_SEC="$STRESS_WINDOW_SEC" INSERTED="$inserted" BASE_PUB="$base_pub" \
    WRITE_START_MS="$write_start_ms" WRITE_END_MS="$write_end_ms" python3 - <<'PY'
import json, os, statistics

window_path = os.environ["WINDOW_FILE"]
rows = []
with open(window_path, encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if line:
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                pass
base_pub = float(os.environ["BASE_PUB"])
base_t = int(os.environ["WRITE_START_MS"])
inserted = int(os.environ["INSERTED"])
windows = []
for row in rows:
    t = int(row.get("t_ms") or 0)
    pub = float(row.get("published_total") or 0)
    windows.append({
        "t_ms": t,
        "elapsed_s": round((t - base_t) / 1000.0, 3),
        "engine_events_delta": round(max(0.0, pub - base_pub), 3),
        "topic_messages": int(row.get("topic_messages") or 0),
    })
rates = []
for prev, cur in zip(windows, windows[1:]):
    dt = (cur["t_ms"] - prev["t_ms"]) / 1000.0
    if dt <= 0:
        continue
    cur["interval_seconds"] = round(dt, 3)
    r = max(0.0, cur["engine_events_delta"] - prev["engine_events_delta"]) / dt
    cur["window_msgs_per_s"] = round(r, 3)
    rates.append(r)

def quantile(values, q):
    if not values:
        return None
    values = sorted(values)
    pos = (len(values) - 1) * q
    lo = int(pos)
    hi = min(len(values) - 1, lo + 1)
    return values[lo] + (values[hi] - values[lo]) * (pos - lo)

stress_seconds = max(0.001, (int(os.environ["WRITE_END_MS"]) - base_t) / 1000.0)
engine_delta_during = windows[-1]["engine_events_delta"] if windows else 0.0
stress = {
    "workload": "inline",
    "mode": "paced" if float(os.environ["RATE"]) > 0 else "saturation",
    "duration_seconds": float(os.environ["DURATION"]),
    "actual_stress_seconds": round(stress_seconds, 3),
    "target_rate_msgs_per_s": float(os.environ["RATE"]),
    "batch_size": int(os.environ["BATCH"]),
    "max_backlog_cap_events": int(os.environ["MAX_BACKLOG"]),
    "max_backlog_observed_events": int(os.environ["MAX_BACKLOG_SEEN"]),
    "window_seconds": float(os.environ["WINDOW_SEC"]),
    "inserted_events": inserted,
    "engine_events_during_stress": round(engine_delta_during, 3),
    "backlog_at_stress_end_events": round(max(0.0, inserted - engine_delta_during), 3),
    "sustained_engine_msgs_per_s": round(engine_delta_during / stress_seconds, 3),
    "offered_insert_msgs_per_s": round(inserted / stress_seconds, 3),
    "window_msgs_per_s": {
        "count": len(rates),
        "min": round(min(rates), 3) if rates else None,
        "p50": round(quantile(rates, 0.50), 3) if rates else None,
        "p95": round(quantile(rates, 0.95), 3) if rates else None,
        "p99": round(quantile(rates, 0.99), 3) if rates else None,
        "max": round(max(rates), 3) if rates else None,
        "mean": round(statistics.mean(rates), 3) if rates else None,
    },
    "windows": windows,
    "windows_file": os.path.basename(os.environ["STRESS_OUT"]),
}
with open(os.environ["STRESS_OUT"], "w", encoding="utf-8") as f:
    json.dump({"scenario": "B6", "source": os.environ.get("SOURCE", ""), "stress": stress}, f, indent=2)
with open(os.environ["META"], encoding="utf-8") as f:
    meta = json.load(f)
meta["stress"] = {k: v for k, v in stress.items() if k != "windows"}
meta["stress"]["windows"] = windows
with open(os.environ["META"], "w", encoding="utf-8") as f:
    json.dump(meta, f)
PY
  emit_phase "$raw" "$meta"
  local sustained
  sustained="$(META="$meta" python3 -c 'import json,os; d=json.load(open(os.environ["META"])); print(d["stress"]["sustained_engine_msgs_per_s"])')"
  echo "    ${label}: wall=${wall_s}s (stress=${write_s}s drain=${drain_s}s), inserted=${inserted}, sustained=${sustained} msgs/s, engine=${engine_service}"
}

finalize() {
  CONFIG="$TMP/config.json" PHASES="$TMP/phases.jsonl" OUTDIR="$RESULTS" python3 <<'PY'
import csv, datetime, json, os, platform, statistics

config_path = os.environ["CONFIG"]
phases_path = os.environ["PHASES"]
outdir = os.environ["OUTDIR"]

with open(config_path, encoding="utf-8") as f:
    config = json.load(f)
with open(phases_path, encoding="utf-8") as f:
    phases = [json.loads(line) for line in f if line.strip()]
if not phases:
    raise SystemExit("no benchmark phases recorded")

service_order = config.get("services") or sorted({s for p in phases for s in p["services"]})
engine_for_service = {"arteria-cdc": "mssql", "arteria-cdc-mongo": "mongo"}

def host_info():
    cpu_model = "unknown"
    try:
        with open("/proc/cpuinfo", encoding="utf-8", errors="replace") as f:
            for line in f:
                if line.lower().startswith("model name"):
                    cpu_model = line.split(":", 1)[1].strip()
                    break
    except OSError:
        pass
    ram = 0
    try:
        with open("/proc/meminfo", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    ram = int(line.split()[1]) * 1024
                    break
    except OSError:
        pass
    disks = []
    try:
        for name in sorted(os.listdir("/sys/block")):
            model_path = f"/sys/block/{name}/device/model"
            if os.path.exists(model_path):
                with open(model_path, encoding="utf-8", errors="replace") as f:
                    disks.append({"device": name, "model": f.read().strip()})
    except OSError:
        pass
    return {
        "cpu_model": cpu_model,
        "threads": os.cpu_count(),
        "ram_bytes": ram,
        "kernel": platform.release(),
        "machine": platform.machine(),
        "disks": disks,
    }

def stat_values(values):
    vals = [v for v in values if isinstance(v, (int, float)) and not isinstance(v, bool)]
    if not vals:
        return None
    return {
        "median": statistics.median(vals),
        "min": min(vals),
        "max": max(vals),
        "values": vals,
    }

def med(stat):
    return stat["median"] if stat else None

def eng_delta(phase, source, key):
    return (((phase.get("engine_metrics") or {}).get(source) or {}).get("delta") or {}).get(key, 0.0)

def sum_metric(mapping, name):
    total = 0.0
    for key, value in (mapping or {}).items():
        if key == name or key.startswith(name + "{"):
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                total += value
    return total

def broker_sums(phase):
    bm = phase.get("broker_metrics") or {}
    delta = bm.get("delta") or {}
    after = bm.get("after") or {}
    hists = bm.get("histograms") or {}
    out = {
        "published_delta": sum_metric(delta, "arteria_published_total"),
        "delivered_delta": sum_metric(delta, "arteria_delivered_total"),
        "topic_messages_after": sum_metric(after, "arteria_topic_messages"),
    }
    for base, prefix in (("arteria_fsync_seconds", "fsync"), ("arteria_settle_seconds", "settle")):
        hist = hists.get(base) or {}
        for key in ("count", "sum_seconds", "avg_ms", "p50_ms", "p99_ms"):
            out[f"{prefix}_{key}"] = hist.get(key)
    return out

def kv_sums(phase):
    kv = phase.get("kvrocks") or {}
    before = kv.get("before") or {}
    after = kv.get("after") or {}
    delta = kv.get("delta") or {}
    bf, af = before.get("fields") or {}, after.get("fields") or {}
    df = delta.get("fields") or {}
    bd, ad = before.get("dbs") or {}, after.get("dbs") or {}
    dd = delta.get("dbs") or {}
    mem_key = "used_memory" if "used_memory" in af or "used_memory" in bf else "used_memory_rss"
    mem_before = bf.get(mem_key)
    mem_after = af.get(mem_key)
    mem_values = [v for v in (mem_before, mem_after) if isinstance(v, (int, float))]
    keys_before = bf.get("cdc_bench_keys")
    keys_after = af.get("cdc_bench_keys")
    if keys_before is None:
        keys_before = sum(v.get("keys", 0) for v in bd.values() if isinstance(v, dict))
    if keys_after is None:
        keys_after = sum(v.get("keys", 0) for v in ad.values() if isinstance(v, dict))
    expires_after = sum(v.get("expires", 0) for v in ad.values() if isinstance(v, dict))
    wall = phase.get("wall_seconds") or 0
    commands_delta = df.get("total_commands_processed", 0)
    return {
        "used_memory_before_bytes": mem_before,
        "used_memory_after_bytes": mem_after,
        "used_memory_peak_bytes": max(mem_values) if mem_values else None,
        "used_memory_metric": mem_key,
        "keys_before": keys_before,
        "keys_after": keys_after,
        "keys_delta": keys_after - keys_before if isinstance(keys_after, (int, float)) and isinstance(keys_before, (int, float)) else None,
        "expires_after": expires_after,
        "commands_delta": commands_delta,
        "ops_per_sec": (commands_delta / wall) if wall and isinstance(commands_delta, (int, float)) else None,
        "keyspace_hits_delta": df.get("keyspace_hits"),
        "keyspace_misses_delta": df.get("keyspace_misses"),
        "expired_keys_delta": df.get("expired_keys"),
        "evicted_keys_delta": df.get("evicted_keys"),
        "connected_clients_after": af.get("connected_clients"),
        "commandstats": (delta.get("commandstats") or {}),
    }

def flatten_e2e(e2e):
    if not e2e:
        return {}
    lat = e2e.get("latency") or {}
    rss_peak = e2e.get("rssPeakBytes")
    if rss_peak is None:
        rss_peak = e2e.get("rssPeakSumBytes")
    rss_max = e2e.get("rssPeakMaxBytes")
    if rss_max is None:
        rss_max = e2e.get("rssPeakBytes")
    return {
        "events_acked": e2e.get("eventsAcked"),
        "unique_events": e2e.get("uniqueEvents"),
        "duplicates": e2e.get("duplicates"),
        "events_failed": e2e.get("eventsFailed"),
        "retries": e2e.get("retries"),
        "dead_letters": e2e.get("deadLetters"),
        "blob_missing_delta": e2e.get("blobMissingDelta"),
        "alerts": e2e.get("alerts"),
        "kv_get_calls": e2e.get("kvGetCalls"),
        "kv_mget_calls": e2e.get("kvMgetCalls"),
        "kv_mget_keys": e2e.get("kvMgetKeys"),
        "consumer_count": e2e.get("consumerCount", 1),
        "msgs_per_s": e2e.get("msgsPerS"),
        "max_consumer_msgs_per_s": e2e.get("maxConsumerMsgsPerS"),
        "drain_msgs_per_s": e2e.get("drainMsgsPerS"),
        "e2e_msgs_per_s": e2e.get("e2eMsgsPerS"),
        "e2e_wall_seconds": e2e.get("e2eWallSeconds"),
        "active_seconds": e2e.get("activeSeconds"),
        "drain_seconds": e2e.get("drainSeconds"),
        "latency_count": lat.get("count"),
        "latency_p50_ms": lat.get("p50Ms"),
        "latency_p95_ms": lat.get("p95Ms"),
        "latency_p99_ms": lat.get("p99Ms"),
        "latency_mean_ms": lat.get("meanMs"),
        "cpu_seconds": e2e.get("cpuSeconds"),
        "avg_cores": e2e.get("cpuAvgCores"),
        "rss_peak_bytes": rss_peak,
        "rss_peak_max_bytes": rss_max,
        "rss_end_bytes": e2e.get("rssEndBytes"),
        "threads_peak": e2e.get("threadsPeak"),
    }

scenario_order = []
for phase in phases:
    if phase["scenario"] not in scenario_order:
        scenario_order.append(phase["scenario"])
scenario_order.sort()

summary = {}
phase_keys = [
    "events", "wall_seconds", "sample_wall_seconds", "write_seconds", "drain_seconds",
    "msgs_per_s", "write_msgs_per_s",
]
for scenario in scenario_order:
    group = [p for p in phases if p["scenario"] == scenario]
    sources = sorted({s for p in group for s in (p.get("engine_metrics") or {})})
    entry = {
        "runs": sorted({p["run"] for p in group}),
        "phase": {key: stat_values([p.get(key) for p in group]) for key in phase_keys},
        "throughput": {},
        "services": {},
        "engine_metrics": {},
        "broker_metrics": {},
        "kvrocks": {},
    }
    mixes = [p.get("mix") for p in group if p.get("mix")]
    if mixes:
        entry["mix"] = mixes[0]
    e2e_rows = [flatten_e2e(p.get("e2e")) for p in group if p.get("e2e")]
    if e2e_rows:
        e2e_keys = sorted({k for row in e2e_rows for k in row})
        entry["e2e"] = {k: stat_values([row.get(k) for row in e2e_rows]) for k in e2e_keys}
        per_consumer = [p.get("e2e", {}).get("perConsumer") for p in group if p.get("e2e")]
        if per_consumer:
            entry["e2e_per_consumer"] = per_consumer[0]
    b5s = [p.get("b5") for p in group if p.get("b5")]
    if b5s:
        entry["b5"] = b5s[0]
    stresss = [p.get("stress") for p in group if p.get("stress")]
    if stresss:
        entry["stress"] = stresss[0]
    raw_mbps = []
    compressed_mbps = []
    for p in group:
        primary = next(iter(p.get("engine_metrics") or {}), None)
        wall = p.get("wall_seconds") or 0
        if primary and wall > 0:
            raw_mbps.append(eng_delta(p, primary, "arteria_cdc_bytes_uncompressed_total") / 1e6 / wall)
            compressed_mbps.append(eng_delta(p, primary, "arteria_cdc_bytes_compressed_total") / 1e6 / wall)
        else:
            raw_mbps.append(0.0)
            compressed_mbps.append(0.0)
    entry["throughput"] = {
        "raw_mbps": stat_values(raw_mbps),
        "compressed_mbps": stat_values(compressed_mbps),
    }
    for service in service_order:
        service_values = [p["services"][service] for p in group if service in p["services"]]
        if not service_values:
            continue
        keys = sorted({k for item in service_values for k in item})
        entry["services"][service] = {
            key: stat_values([item.get(key) for item in service_values]) for key in keys
        }
    for source in sources:
        delta_keys = sorted({k for p in group for k in (((p.get("engine_metrics") or {}).get(source) or {}).get("delta") or {})})
        delta_summary = {}
        for key in delta_keys:
            delta_summary[key] = stat_values([
                ((((p.get("engine_metrics") or {}).get(source) or {}).get("delta") or {}).get(key))
                for p in group
            ])
        batch_keys = ["count", "sum_seconds", "avg_ms", "p50_ms", "p99_ms"]
        batch_summary = {}
        for key in batch_keys:
            batch_summary[key] = stat_values([
                ((((p.get("engine_metrics") or {}).get(source) or {}).get("batch_commit") or {}).get(key))
                for p in group
            ])
        entry["engine_metrics"][source] = {"delta": delta_summary, "batch_commit": batch_summary}

    broker_rows = [broker_sums(p) for p in group]
    broker_delta_keys = sorted({
        key
        for p in group
        for key in ((p.get("broker_metrics") or {}).get("delta") or {}).keys()
    })
    broker_entry = {"delta": {}}
    for key in broker_delta_keys:
        values = []
        for p in group:
            delta = (p.get("broker_metrics") or {}).get("delta") or {}
            values.append(delta.get(key))
        broker_entry["delta"][key] = stat_values(values)
    for key in broker_rows[0].keys():
        broker_entry[key] = stat_values([row.get(key) for row in broker_rows])
    entry["broker_metrics"] = broker_entry

    kv_rows = [kv_sums(p) for p in group]
    kv_entry = {}
    for key in kv_rows[0].keys():
        if key == "commandstats":
            continue
        kv_entry[key] = stat_values([row.get(key) for row in kv_rows])
    cmd_names = sorted({
        cmd
        for p in group
        for cmd in (((p.get("kvrocks") or {}).get("delta") or {}).get("commandstats") or {}).keys()
    })
    kv_entry["commandstats"] = {}
    for cmd in cmd_names:
        calls, usec = [], []
        for p in group:
            commandstats = (((p.get("kvrocks") or {}).get("delta") or {}).get("commandstats") or {})
            stats = commandstats.get(cmd) or {}
            calls.append(stats.get("calls"))
            usec.append(stats.get("usec"))
        kv_entry["commandstats"][cmd] = {
            "calls_delta": stat_values(calls),
            "usec_delta": stat_values(usec),
        }
    entry["kvrocks"] = kv_entry
    summary[scenario] = entry

os.makedirs(outdir, exist_ok=True)
host = host_info()
generated_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
implemented = scenario_order[:]
not_implemented = []

def csv_val(value):
    return "" if value is None else value

# phases.csv: one row per (run, phase, service)
csv_columns = [
    "run", "source", "mode", "scenario", "phase", "service", "events", "wall_seconds",
    "msgs_per_s", "cpu_seconds", "avg_cores", "cpu_s_per_100k", "rss_start_bytes",
    "rss_end_bytes", "rss_peak_bytes", "rss_mean_bytes", "memory_current_peak_bytes",
    "anon_peak_bytes", "file_peak_bytes", "io_rbytes", "io_wbytes", "threads_peak",
    "threads_end", "engine_source", "engine_events_published", "engine_events_inline",
    "engine_events_offloaded", "engine_bytes_uncompressed", "engine_bytes_compressed",
    "engine_blob_put_failures", "batch_commit_count", "batch_commit_avg_ms",
    "batch_commit_p50_ms", "batch_commit_p99_ms", "topic_before", "topic_after",
    "raw_samples", "write_msgs_per_s", "mix_target_rate_msgs_per_s", "mix_tier_s",
    "mix_tier_m", "mix_tier_l", "broker_published_delta", "broker_topic_messages_after",
    "broker_fsync_avg_ms", "broker_fsync_p50_ms", "broker_fsync_p99_ms",
    "broker_settle_avg_ms", "broker_settle_p99_ms", "kvrocks_used_memory_after_bytes",
    "kvrocks_used_memory_peak_bytes", "kvrocks_keys_before", "kvrocks_keys_after",
    "kvrocks_commands_delta", "kvrocks_ops_per_sec", "kvrocks_keyspace_hits_delta",
    "kvrocks_keyspace_misses_delta", "kvrocks_top_commands",
    "e2e_msgs_per_s", "drain_msgs_per_s", "e2e_wall_seconds", "e2e_latency_count",
    "e2e_latency_p50_ms", "e2e_latency_p95_ms", "e2e_latency_p99_ms", "e2e_latency_mean_ms",
    "consumer_count", "consumer_acked", "consumer_unique", "consumer_duplicates",
    "consumer_failed", "consumer_blob_missing", "consumer_kv_get_calls",
    "consumer_kv_mget_calls", "consumer_kv_mget_keys", "consumer_cpu_seconds",
    "consumer_avg_cores", "consumer_rss_peak_bytes", "consumer_rss_peak_max_bytes",
    "b5_backlog", "stress_mode", "stress_duration_seconds", "stress_target_rate_msgs_per_s",
    "stress_inserted_events", "stress_engine_events_during", "stress_backlog_at_end",
    "stress_sustained_engine_msgs_per_s", "stress_window_p50_msgs_per_s",
    "stress_window_p95_msgs_per_s",
]
with open(os.path.join(outdir, "phases.csv"), "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=csv_columns)
    writer.writeheader()
    for p in sorted(phases, key=lambda item: (item["run"], item["scenario"])):
        p_broker = broker_sums(p)
        p_kv = kv_sums(p)
        mix = p.get("mix") or {}
        tier_counts = mix.get("tier_counts") or {}
        top_commands = sorted(
            ((cmd, stats.get("calls") or 0) for cmd, stats in (p_kv.get("commandstats") or {}).items()),
            key=lambda item: (-item[1], item[0]),
        )[:6]
        kv_top = ",".join(f"{cmd}:{int(calls)}" for cmd, calls in top_commands if calls)
        e2e = flatten_e2e(p.get("e2e"))
        b5 = p.get("b5") or {}
        stress = p.get("stress") or {}
        stress_wr = stress.get("window_msgs_per_s") or {}
        stress_fields = {
            "stress_mode": csv_val(stress.get("mode")),
            "stress_duration_seconds": csv_val(stress.get("duration_seconds")),
            "stress_target_rate_msgs_per_s": csv_val(stress.get("target_rate_msgs_per_s")),
            "stress_inserted_events": csv_val(stress.get("inserted_events")),
            "stress_engine_events_during": csv_val(stress.get("engine_events_during_stress")),
            "stress_backlog_at_end": csv_val(stress.get("backlog_at_stress_end_events")),
            "stress_sustained_engine_msgs_per_s": csv_val(stress.get("sustained_engine_msgs_per_s")),
            "stress_window_p50_msgs_per_s": csv_val(stress_wr.get("p50")),
            "stress_window_p95_msgs_per_s": csv_val(stress_wr.get("p95")),
        }
        e2e_fields = {
            "e2e_msgs_per_s": csv_val(e2e.get("e2e_msgs_per_s")),
            "drain_msgs_per_s": csv_val(e2e.get("drain_msgs_per_s")),
            "e2e_wall_seconds": csv_val(e2e.get("e2e_wall_seconds")),
            "e2e_latency_count": csv_val(e2e.get("latency_count")),
            "e2e_latency_p50_ms": csv_val(e2e.get("latency_p50_ms")),
            "e2e_latency_p95_ms": csv_val(e2e.get("latency_p95_ms")),
            "e2e_latency_p99_ms": csv_val(e2e.get("latency_p99_ms")),
            "e2e_latency_mean_ms": csv_val(e2e.get("latency_mean_ms")),
            "consumer_count": csv_val(e2e.get("consumer_count")),
            "consumer_acked": csv_val(e2e.get("events_acked")),
            "consumer_unique": csv_val(e2e.get("unique_events")),
            "consumer_duplicates": csv_val(e2e.get("duplicates")),
            "consumer_failed": csv_val(e2e.get("events_failed")),
            "consumer_blob_missing": csv_val(e2e.get("blob_missing_delta")),
            "consumer_kv_get_calls": csv_val(e2e.get("kv_get_calls")),
            "consumer_kv_mget_calls": csv_val(e2e.get("kv_mget_calls")),
            "consumer_kv_mget_keys": csv_val(e2e.get("kv_mget_keys")),
            "consumer_cpu_seconds": csv_val(e2e.get("cpu_seconds")),
            "consumer_avg_cores": csv_val(e2e.get("avg_cores")),
            "consumer_rss_peak_bytes": csv_val(e2e.get("rss_peak_bytes")),
            "consumer_rss_peak_max_bytes": csv_val(e2e.get("rss_peak_max_bytes")),
            "b5_backlog": csv_val(b5.get("backlog")),
        }
        for service in service_order:
            svc = p["services"].get(service)
            if not svc:
                continue
            eng_source = engine_for_service.get(service, "")
            em = (p.get("engine_metrics") or {}).get(eng_source) if eng_source else None
            delta = (em or {}).get("delta") or {}
            batch = (em or {}).get("batch_commit") or {}
            def dv(key):
                return round(delta[key], 9) if em and key in delta else ""
            def bv(key):
                val = batch.get(key)
                return round(val, 9) if em and val is not None else ""
            def csv_val(value):
                return "" if value is None else value
            broker_fields = {
                "broker_published_delta": csv_val(p_broker.get("published_delta")) if service == "arteria" else "",
                "broker_topic_messages_after": csv_val(p_broker.get("topic_messages_after")) if service == "arteria" else "",
                "broker_fsync_avg_ms": csv_val(p_broker.get("fsync_avg_ms")) if service == "arteria" else "",
                "broker_fsync_p50_ms": csv_val(p_broker.get("fsync_p50_ms")) if service == "arteria" else "",
                "broker_fsync_p99_ms": csv_val(p_broker.get("fsync_p99_ms")) if service == "arteria" else "",
                "broker_settle_avg_ms": csv_val(p_broker.get("settle_avg_ms")) if service == "arteria" else "",
                "broker_settle_p99_ms": csv_val(p_broker.get("settle_p99_ms")) if service == "arteria" else "",
            }
            kv_fields = {
                "kvrocks_used_memory_after_bytes": csv_val(p_kv.get("used_memory_after_bytes")) if service == "kvrocks" else "",
                "kvrocks_used_memory_peak_bytes": csv_val(p_kv.get("used_memory_peak_bytes")) if service == "kvrocks" else "",
                "kvrocks_keys_before": csv_val(p_kv.get("keys_before")) if service == "kvrocks" else "",
                "kvrocks_keys_after": csv_val(p_kv.get("keys_after")) if service == "kvrocks" else "",
                "kvrocks_commands_delta": csv_val(p_kv.get("commands_delta")) if service == "kvrocks" else "",
                "kvrocks_ops_per_sec": csv_val(p_kv.get("ops_per_sec")) if service == "kvrocks" else "",
                "kvrocks_keyspace_hits_delta": csv_val(p_kv.get("keyspace_hits_delta")) if service == "kvrocks" else "",
                "kvrocks_keyspace_misses_delta": csv_val(p_kv.get("keyspace_misses_delta")) if service == "kvrocks" else "",
                "kvrocks_top_commands": kv_top if service == "kvrocks" else "",
            }
            row = {
                "run": p["run"],
                "source": p["source"],
                "mode": p["mode"],
                "scenario": p["scenario"],
                "phase": p["phase"],
                "service": service,
                "events": p["events"],
                "wall_seconds": p["wall_seconds"],
                "msgs_per_s": p["msgs_per_s"],
                "cpu_seconds": svc["cpu_seconds"],
                "avg_cores": svc["avg_cores"],
                "cpu_s_per_100k": svc["cpu_s_per_100k"] if svc["cpu_s_per_100k"] is not None else "",
                "rss_start_bytes": svc["rss_start_bytes"],
                "rss_end_bytes": svc["rss_end_bytes"],
                "rss_peak_bytes": svc["rss_peak_bytes"],
                "rss_mean_bytes": svc["rss_mean_bytes"],
                "memory_current_peak_bytes": svc["memory_current_peak_bytes"],
                "anon_peak_bytes": svc["anon_peak_bytes"],
                "file_peak_bytes": svc["file_peak_bytes"],
                "io_rbytes": svc["io_rbytes"],
                "io_wbytes": svc["io_wbytes"],
                "threads_peak": svc["threads_peak"],
                "threads_end": svc["threads_end"],
                "engine_source": eng_source,
                "engine_events_published": dv("arteria_cdc_events_published_total"),
                "engine_events_inline": dv("arteria_cdc_events_inline_total"),
                "engine_events_offloaded": dv("arteria_cdc_events_offloaded_total"),
                "engine_bytes_uncompressed": dv("arteria_cdc_bytes_uncompressed_total"),
                "engine_bytes_compressed": dv("arteria_cdc_bytes_compressed_total"),
                "engine_blob_put_failures": dv("arteria_cdc_blob_put_failures_total"),
                "batch_commit_count": bv("count"),
                "batch_commit_avg_ms": bv("avg_ms"),
                "batch_commit_p50_ms": bv("p50_ms"),
                "batch_commit_p99_ms": bv("p99_ms"),
                "topic_before": p.get("topic_messages_before") if p.get("topic_messages_before") is not None else "",
                "topic_after": p.get("topic_messages_after") if p.get("topic_messages_after") is not None else "",
                "raw_samples": p.get("raw_samples") or "",
                "write_msgs_per_s": p.get("write_msgs_per_s", ""),
                "mix_target_rate_msgs_per_s": csv_val(mix.get("target_rate_msgs_per_s")),
                "mix_tier_s": csv_val(tier_counts.get("s")),
                "mix_tier_m": csv_val(tier_counts.get("m")),
                "mix_tier_l": csv_val(tier_counts.get("l")),
                **broker_fields,
                **kv_fields,
                **e2e_fields,
                **stress_fields,
            }
            writer.writerow(row)

results = {
    "generated_at": generated_at,
    "host": host,
    "config": config,
    "quotas": config.get("quotas"),
    "implemented_scenarios": implemented,
    "not_implemented_scenarios": not_implemented,
    "phases": phases,
    "summary": summary,
}
with open(os.path.join(outdir, "results.json"), "w", encoding="utf-8") as f:
    json.dump(results, f, indent=2)
    f.write("\n")

# Markdown tables
def fmt_num(value, digits=2):
    if value is None:
        return "n/a"
    return f"{value:,.{digits}f}"

def fmt_stat(stat, digits=2):
    if not stat:
        return "n/a"
    if len(stat["values"]) > 1:
        return f"{fmt_num(stat['median'], digits)} ({fmt_num(stat['min'], digits)}–{fmt_num(stat['max'], digits)})"
    return fmt_num(stat["median"], digits)

def mib(value):
    return None if value is None else value / (1024 * 1024)

def mb(value):
    return None if value is None else value / 1_000_000

def telemetry_lines(s):
    b = s.get("broker_metrics") or {}
    k = s.get("kvrocks") or {}
    out = []
    out.append("### Telemetry (Arteria broker /metrics + Kvrocks INFO)")
    out.append("")
    out.append("| Broker published Δ | Broker topic msgs (after) | Broker fsync avg / p99 (ms) | Broker settle avg / p99 (ms) | Kvrocks RSS mem end / peak (MiB) | Kvrocks keys before → after | Kvrocks cmds Δ | Kvrocks ops/s | Kvrocks hits / misses Δ |")
    out.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    mem_end = mib(med(k.get("used_memory_after_bytes")))
    mem_peak = mib(med(k.get("used_memory_peak_bytes")))
    keys_before = med(k.get("keys_before"))
    keys_after = med(k.get("keys_after"))
    keys_text = (
        f"{fmt_num(keys_before, 0)} → {fmt_num(keys_after, 0)}"
        if keys_before is not None or keys_after is not None else "n/a"
    )
    out.append(
        f"| {fmt_stat(b.get('published_delta'), 0)} | {fmt_stat(b.get('topic_messages_after'), 0)} | "
        f"{fmt_stat(b.get('fsync_avg_ms'), 3)} / {fmt_stat(b.get('fsync_p99_ms'), 3)} | "
        f"{fmt_stat(b.get('settle_avg_ms'), 3)} / {fmt_stat(b.get('settle_p99_ms'), 3)} | "
        f"{fmt_num(mem_end)} / {fmt_num(mem_peak)} | {keys_text} | "
        f"{fmt_stat(k.get('commands_delta'), 0)} | {fmt_stat(k.get('ops_per_sec'), 1)} | "
        f"{fmt_stat(k.get('keyspace_hits_delta'), 0)} / {fmt_stat(k.get('keyspace_misses_delta'), 0)} |"
    )
    out.append("")
    cmdstats = k.get("commandstats") or {}
    top = []
    for cmd, stats in cmdstats.items():
        calls = med(stats.get("calls_delta"))
        if calls:
            top.append((cmd, calls))
    top.sort(key=lambda item: (-item[1], item[0]))
    if top:
        rendered = ", ".join(f"`{cmd}`={fmt_num(calls, 0)}" for cmd, calls in top[:6])
        out.append(f"Top Kvrocks commands by calls Δ: {rendered}.")
        out.append("")
    return out

def e2e_lines(s):
    e = s.get("e2e") or {}
    out = ["### E2E consumer hydration", ""]
    if not e:
        out.append("E2E consumer not attached or measured (disabled with `--no-e2e` or unavailable).")
        out.append("")
        return out
    out.append("| Hydrated msgs/s active / from write | DB write→ACK p50 / p95 / p99 (ms) | Latency samples | ACKed / unique / failed | Blob missing Δ | KV GET / MGET calls (keys) | Consumer CPU (s) / avg cores | RSS peak (MiB) |")
    out.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    out.append(
        f"| {fmt_stat(e.get('msgs_per_s'), 1)} / {fmt_stat(e.get('e2e_msgs_per_s'), 1)} | "
        f"{fmt_stat(e.get('latency_p50_ms'), 3)} / {fmt_stat(e.get('latency_p95_ms'), 3)} / {fmt_stat(e.get('latency_p99_ms'), 3)} | "
        f"{fmt_stat(e.get('latency_count'), 0)} | "
        f"{fmt_stat(e.get('events_acked'), 0)} / {fmt_stat(e.get('unique_events'), 0)} / {fmt_stat(e.get('events_failed'), 0)} | "
        f"{fmt_stat(e.get('blob_missing_delta'), 0)} | "
        f"{fmt_stat(e.get('kv_get_calls'), 0)} / {fmt_stat(e.get('kv_mget_calls'), 0)} ({fmt_stat(e.get('kv_mget_keys'), 0)}) | "
        f"{fmt_stat(e.get('cpu_seconds'), 4)} / {fmt_stat(e.get('avg_cores'), 4)} | "
        f"{fmt_num(mib(med(e.get('rss_peak_bytes'))))} |"
    )
    out.append("")
    out.append("Latency is from the row/document write timestamp carried in each event (`updated_at` for SQL Server, `updatedAt` for MongoDB) to the hydrated ACK; it is a per-event write-time proxy because the CDC record does not carry the database transaction commit timestamp.")
    out.append("")
    return out

lines = []
lines.append("# arteria-cdc benchmark results")
lines.append("")
lines.append(f"Generated: `{generated_at}`")
lines.append("")
lines.append("## Environment")
lines.append("")
lines.append(f"- CPU: {host['cpu_model']} ({host['threads']} threads)")
lines.append(f"- RAM: {host['ram_bytes'] / (1024 ** 3):.2f} GiB")
lines.append(f"- Kernel: {host['kernel']} ({host['machine']})")
if host.get("disks"):
    lines.append("- Disks: " + ", ".join(f"{d['device']} ({d['model']})" for d in host["disks"][:6]))
lines.append(f"- Compose project: `{config.get('project')}`, runs: {config.get('runs')}, quick: {config.get('quick')}")
lines.append(f"- Images: mssql=`{config.get('images', {}).get('mssql')}`, mongo=`{config.get('images', {}).get('mongo')}`, minio=`{config.get('images', {}).get('minio')}`")
lines.append(f"- B0 idle window: {config.get('idle_seconds')}s at {config.get('interval_ms')} ms sampling")
lines.append(f"- B1 steady mix: {config.get('mix_rate')} msg/s for {config.get('mix_duration_seconds')}s (batch {config.get('mix_batch')}, tick {config.get('mix_tick_ms')} ms)")
lines.append(f"- B2/B3/B4 counts: SQL Server rows={config.get('sql_rows')}, MongoDB docs={config.get('mongo_docs')} (B3 batches: mssql={config.get('b3_batch_sql')}, mongo={config.get('b3_batch_mongo')})")
lines.append(f"- Mixed tiers: 85/12/3 (B1) and 80/15/5 (B3) high-entropy hex payloads; Tier S ~1 KiB inline, Tier M ~192 KiB uncompressed (>64 KiB offloaded ref), Tier L ~1 MiB uncompressed (>256 KiB chunked ref)")
lines.append(f"- Warmup exclusion: {config.get('warmup_events')} events drained before each measured B1-B4/B6 phase (and one excluded warmup drain per B5 source/run); warmup is not counted in any reported metric")
lines.append(f"- E2E consumer: {'enabled' if config.get('e2e_enabled') else 'disabled (--no-e2e)'}; batch={config.get('consumer_batch_size')}, credit={config.get('consumer_credit')}, gather window={config.get('consumer_window_ms')} ms; B1-B4/B6 latency is row/document write timestamp -> hydrated ACK")
lines.append(f"- B5 backlog: {config.get('backlog')} synthetic wire-format events (80% inline / 15% ref / 5% chunked), consumer counts {config.get('b5_consumers')}; DB/engine path is covered by B1-B4")
lines.append(f"- B6 sustained stress: duration={config.get('stress_duration_seconds')}s, target rate={config.get('stress_rate')} msgs/s (0 = unthrottled), max backlog cap={config.get('stress_max_backlog')}, batch={config.get('stress_batch')}, telemetry window={config.get('stress_window_seconds')}s, drain timeout={config.get('stress_drain_timeout_seconds')}s")
quotas = config.get("quotas") or {}
if quotas:
    qparts = []
    for svc, q in (quotas.get("services") or {}).items():
        status = "applied" if q.get("applied") else ("disabled" if q.get("skipped") else "NOT applied")
        qparts.append(f"{svc}={q.get('cpus')} CPU/{q.get('memory_mib')} MiB ({status})")
    lines.append(f"- Cgroup quotas: enabled={quotas.get('enabled')}, all_applied={quotas.get('all_applied')}; " + ", ".join(qparts))
lines.append(f"- Engine lease TTL: {config.get('lease_ttl_ms')} ms (CDC_BENCH_LEASE_TTL_MS)")
lines.append("")
lines.append("Implemented scenarios: " + ", ".join(implemented))
if not_implemented:
    lines.append("")
    lines.append("Not implemented in this baseline runner: " + "; ".join(not_implemented) + ".")
lines.append("")

if "B0-idle" in summary:
    s = summary["B0-idle"]
    lines.append("## B0 — Idle baseline")
    lines.append("")
    lines.append(f"Medians across {len(s['runs'])} run(s); ranges shown as median (min–max) when >1 run.")
    lines.append("")
    lines.append("| Service | RSS Idle / Peak (MiB) | CPU (s) | Avg Cores | Threads Peak | IO R / W (MiB) |")
    lines.append("| --- | --- | --- | --- | --- | --- |")
    for service in service_order:
        svc = s["services"].get(service)
        if not svc:
            continue
        rss_idle = mib(med(svc.get("rss_start_bytes")))
        rss_peak = mib(med(svc.get("rss_peak_bytes")))
        io_r = mib(med(svc.get("io_rbytes")))
        io_w = mib(med(svc.get("io_wbytes")))
        lines.append(
            f"| {service} | {fmt_num(rss_idle)} / {fmt_num(rss_peak)} | "
            f"{fmt_stat(svc.get('cpu_seconds'), 4)} | {fmt_stat(svc.get('avg_cores'), 4)} | "
            f"{fmt_stat(svc.get('threads_peak'), 0)} | {fmt_num(io_r)} / {fmt_num(io_w)} |"
        )
    lines.append("")
    lines.extend(telemetry_lines(s))

for scenario in scenario_order:
    if not (scenario.startswith("B1-") or scenario.startswith("B2-")
            or scenario.startswith("B3-") or scenario.startswith("B4-")):
        continue
    s = summary[scenario]
    label = "SQL Server" if "-mssql-" in scenario else "MongoDB"
    if scenario.startswith("B1-"):
        mode_label = "steady realistic mix"
    elif scenario.startswith("B3-"):
        mode_label = "hybrid mixed max throughput"
    elif scenario.startswith("B4-"):
        mode_label = "always-KV offload"
    else:
        mode_label = "small inline throughput"
    lines.append(f"## {scenario} — {label} {mode_label}")
    lines.append("")
    mix = s.get("mix") or {}
    if mix:
        counts = mix.get("tier_counts") or {}
        if mix.get("target_rate_msgs_per_s") is not None:
            lines.append(
                f"- B1 steady target: {fmt_num(mix.get('target_rate_msgs_per_s'), 1)} msg/s for "
                f"{fmt_num(mix.get('duration_seconds'), 1)}s; batch {mix.get('batch_size')}, tick {mix.get('tick_ms')} ms."
            )
        lines.append(
            f"- Tier mix: S={counts.get('s')} (~1 KiB inline), M={counts.get('m')} "
            f"(~192 KiB uncompressed / >64 KiB compressed offloaded), L={counts.get('l')} "
            f"(~1 MiB uncompressed / chunked); batch {mix.get('batch_size')}."
        )
        routing = mix.get("routing") or {}
        if routing:
            lines.append(
                f"- Routing verified: inline Δ={routing.get('inline_delta')} (expected {routing.get('expected_inline')}), "
                f"offloaded Δ={routing.get('offloaded_delta')} (expected {routing.get('expected_offloaded')}), "
                f"Kvrocks blob roots Δ={routing.get('blob_roots_delta')}, chunk keys Δ={routing.get('blob_chunks_delta')}."
            )
        lines.append("")
    lines.append(f"Medians across {len(s['runs'])} run(s); ranges shown as median (min–max) when >1 run.")
    lines.append("")
    lines.append("| Service | msgs/s | MB/s raw / zstd | CPU (s) | Avg Cores | CPU-s / 100k | RSS Idle / Peak (MiB) | IO W (MiB) | Threads Peak |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    msgs_stat = s["phase"].get("msgs_per_s")
    raw_stat = s["throughput"].get("raw_mbps")
    comp_stat = s["throughput"].get("compressed_mbps")
    for service in service_order:
        svc = s["services"].get(service)
        if not svc:
            continue
        rss_idle = mib(med(svc.get("rss_start_bytes")))
        rss_peak = mib(med(svc.get("rss_peak_bytes")))
        io_w = mib(med(svc.get("io_wbytes")))
        lines.append(
            f"| {service} | {fmt_stat(msgs_stat, 1)} | "
            f"{fmt_stat(raw_stat, 2)} / {fmt_stat(comp_stat, 2)} | "
            f"{fmt_stat(svc.get('cpu_seconds'), 4)} | {fmt_stat(svc.get('avg_cores'), 4)} | "
            f"{fmt_stat(svc.get('cpu_s_per_100k'), 4)} | "
            f"{fmt_num(rss_idle)} / {fmt_num(rss_peak)} | {fmt_num(io_w)} | "
            f"{fmt_stat(svc.get('threads_peak'), 0)} |"
        )
    lines.append("")
    lines.append("### Engine metrics")
    lines.append("")
    lines.append("| Source | Events | msgs/s | Write msgs/s | Wall (s) | Write (s) | Drain (s) | Raw / Compressed MB | Inline / Offloaded | Batch commit avg / p50 / p99 (ms) | Blob put failures |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    prefix = s["phase"]
    for source, em in s["engine_metrics"].items():
        delta = em["delta"]
        batch = em["batch_commit"]
        events_stat = delta.get("arteria_cdc_events_published_total")
        raw_stat = delta.get("arteria_cdc_bytes_uncompressed_total")
        comp_stat = delta.get("arteria_cdc_bytes_compressed_total")
        raw_mb = mb(raw_stat.get("median") if raw_stat else None)
        comp_mb = mb(comp_stat.get("median") if comp_stat else None)
        lines.append(
            f"| {source} | {fmt_stat(events_stat, 0)} | {fmt_stat(prefix.get('msgs_per_s'), 1)} | "
            f"{fmt_stat(prefix.get('write_msgs_per_s'), 1)} | "
            f"{fmt_stat(prefix.get('wall_seconds'), 3)} | {fmt_stat(prefix.get('write_seconds'), 3)} | "
            f"{fmt_stat(prefix.get('drain_seconds'), 3)} | {fmt_num(raw_mb)} / {fmt_num(comp_mb)} | "
            f"{fmt_stat(delta.get('arteria_cdc_events_inline_total'), 0)} / "
            f"{fmt_stat(delta.get('arteria_cdc_events_offloaded_total'), 0)} | "
            f"{fmt_stat(batch.get('avg_ms'), 3)} / {fmt_stat(batch.get('p50_ms'), 3)} / {fmt_stat(batch.get('p99_ms'), 3)} | "
            f"{fmt_stat(delta.get('arteria_cdc_blob_put_failures_total'), 0)} |"
        )
    lines.append("")
    lines.extend(telemetry_lines(s))
    lines.extend(e2e_lines(s))

for scenario in scenario_order:
    if not scenario.startswith("B6-"):
        continue
    s = summary[scenario]
    label = "SQL Server" if "-mssql-" in scenario else "MongoDB"
    st = s.get("stress") or {}
    e = s.get("e2e") or {}
    wr = st.get("window_msgs_per_s") or {}
    lines.append(f"## {scenario} — {label} sustained {st.get('mode', 'stress')} stress")
    lines.append("")
    lines.append(
        f"- Workload: inline small payload, duration requested {fmt_num(st.get('duration_seconds'), 1)}s "
        f"(actual {fmt_num(st.get('actual_stress_seconds'), 1)}s), target rate "
        f"{'unthrottled saturation' if not st.get('target_rate_msgs_per_s') else fmt_num(st.get('target_rate_msgs_per_s'), 1) + ' msgs/s'}, "
        f"batch {st.get('batch_size')}, max backlog cap {st.get('max_backlog_cap_events')} "
        f"(observed peak {st.get('max_backlog_observed_events')}), window {fmt_num(st.get('window_seconds'), 1)}s."
    )
    lines.append(
        f"- Inserted {fmt_num(st.get('inserted_events'), 0)} events; engine published "
        f"{fmt_num(st.get('engine_events_during_stress'), 0)} during stress; backlog at stress end "
        f"{fmt_num(st.get('backlog_at_stress_end_events'), 0)}; sustained engine rate "
        f"{fmt_stat(s['phase'].get('msgs_per_s'), 1)} msgs/s end-to-end; drain "
        f"{fmt_stat(s['phase'].get('drain_seconds'), 3)}s."
    )
    lines.append(
        f"- Window throughput msgs/s (n={wr.get('count')}): min {fmt_num(wr.get('min'), 1)}, "
        f"p50 {fmt_num(wr.get('p50'), 1)}, p95 {fmt_num(wr.get('p95'), 1)}, "
        f"p99 {fmt_num(wr.get('p99'), 1)}, max {fmt_num(wr.get('max'), 1)}, mean {fmt_num(wr.get('mean'), 1)}; "
        f"offered insert rate {fmt_num(st.get('offered_insert_msgs_per_s'), 1)} msgs/s."
    )
    if st.get("windows_file"):
        lines.append(f"- Window time series: `{st.get('windows_file')}` (also embedded in `results.json`).")
    lines.append("")
    lines.append(f"Medians across {len(s['runs'])} run(s); ranges shown as median (min–max) when >1 run.")
    lines.append("")
    lines.append("| Service | msgs/s | MB/s raw / zstd | CPU (s) | Avg Cores | CPU-s / 100k | RSS Idle / Peak (MiB) | IO W (MiB) | Threads Peak |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    msgs_stat = s["phase"].get("msgs_per_s")
    raw_stat = s["throughput"].get("raw_mbps")
    comp_stat = s["throughput"].get("compressed_mbps")
    for service in service_order:
        svc = s["services"].get(service)
        if not svc:
            continue
        rss_idle = mib(med(svc.get("rss_start_bytes")))
        rss_peak = mib(med(svc.get("rss_peak_bytes")))
        io_w = mib(med(svc.get("io_wbytes")))
        lines.append(
            f"| {service} | {fmt_stat(msgs_stat, 1)} | "
            f"{fmt_stat(raw_stat, 2)} / {fmt_stat(comp_stat, 2)} | "
            f"{fmt_stat(svc.get('cpu_seconds'), 4)} | {fmt_stat(svc.get('avg_cores'), 4)} | "
            f"{fmt_stat(svc.get('cpu_s_per_100k'), 4)} | "
            f"{fmt_num(rss_idle)} / {fmt_num(rss_peak)} | {fmt_num(io_w)} | "
            f"{fmt_stat(svc.get('threads_peak'), 0)} |"
        )
    lines.append("")
    lines.extend(telemetry_lines(s))
    lines.extend(e2e_lines(s))

for scenario in scenario_order:
    if not scenario.startswith("B5-"):
        continue
    s = summary[scenario]
    label = "SQL Server" if "-mssql-" in scenario else "MongoDB"
    lines.append(f"## {scenario} — {label} consumer backlog drain")
    lines.append("")
    e = s.get("e2e") or {}
    b5 = s.get("b5") or {}
    lines.append(f"- Backlog: {fmt_stat(s['phase'].get('events'), 0)} events published with the consumer offline; drain with {med(e.get('consumer_count')) if e.get('consumer_count') else b5.get('consumer_count', 'n/a')} `Arteria.Cdc.Client` consumer(s) using batched MGET hydration.")
    lines.append("- B5 publishes synthetic wire-format CDC envelopes/blobs directly to Arteria + Kvrocks (compact 80% inline / 15% ref / 5% chunked payloads) to isolate consumer backlog drain; B1-B4 cover the database/engine production path.")
    lines.append(f"Medians across {len(s['runs'])} run(s); ranges shown as median (min–max) when >1 run.")
    lines.append("")
    lines.append("| Consumers | Publish msgs/s | Max drain msgs/s | Peak consumer msgs/s | Drain (s) | Consumer CPU (s) / avg cores | Consumer RSS peak sum / max (MiB) | KV GET / MGET calls (keys) | Publish→ACK p50 / p95 / p99 (ms) | ACKed / unique / failed | Blob missing Δ |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    rss_sum = mib(med(e.get("rss_peak_bytes")))
    rss_max = mib(med(e.get("rss_peak_max_bytes")))
    lines.append(
        f"| {med(e.get('consumer_count')) if e.get('consumer_count') else b5.get('consumer_count', 'n/a')} | "
        f"{fmt_stat(s['phase'].get('write_msgs_per_s'), 1)} | {fmt_stat(e.get('drain_msgs_per_s'), 1)} | "
        f"{fmt_stat(e.get('max_consumer_msgs_per_s'), 1)} | {fmt_stat(e.get('drain_seconds'), 3)} | "
        f"{fmt_stat(e.get('cpu_seconds'), 4)} / {fmt_stat(e.get('avg_cores'), 4)} | "
        f"{fmt_num(rss_sum)} / {fmt_num(rss_max)} | "
        f"{fmt_stat(e.get('kv_get_calls'), 0)} / {fmt_stat(e.get('kv_mget_calls'), 0)} ({fmt_stat(e.get('kv_mget_keys'), 0)}) | "
        f"{fmt_stat(e.get('latency_p50_ms'), 3)} / {fmt_stat(e.get('latency_p95_ms'), 3)} / {fmt_stat(e.get('latency_p99_ms'), 3)} | "
        f"{fmt_stat(e.get('events_acked'), 0)} / {fmt_stat(e.get('unique_events'), 0)} / {fmt_stat(e.get('events_failed'), 0)} | "
        f"{fmt_stat(e.get('blob_missing_delta'), 0)} |"
    )
    lines.append("")
    consumers = s.get("e2e_per_consumer") or []
    if consumers:
        lines.append("First-run per-consumer breakdown:")
        lines.append("")
        lines.append("| Consumer | msgs/s | Active (s) | CPU (s) | RSS peak (MiB) | KV GET / MGET (keys) | Publish→ACK p50 / p95 / p99 (ms) | ACKed / unique |")
        lines.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
        for item in consumers:
            lat = item.get("latency") or {}
            lines.append(
                f"| {item.get('name')} | {fmt_num(item.get('msgsPerS'), 1)} | {fmt_num(item.get('activeSeconds'), 3)} | "
                f"{fmt_num(item.get('cpuSeconds'), 4)} | {fmt_num(mib(item.get('rssPeakBytes')))} | "
                f"{fmt_num(item.get('kvGetCalls'), 0)} / {fmt_num(item.get('kvMgetCalls'), 0)} ({fmt_num(item.get('kvMgetKeys'), 0)}) | "
                f"{fmt_num(lat.get('p50Ms'), 3)} / {fmt_num(lat.get('p95Ms'), 3)} / {fmt_num(lat.get('p99Ms'), 3)} | "
                f"{fmt_num(item.get('eventsAcked'), 0)} / {fmt_num(item.get('uniqueEvents'), 0)} |"
            )
        lines.append("")
    lines.extend(telemetry_lines(s))

with open(os.path.join(outdir, "tables.md"), "w", encoding="utf-8") as f:
    f.write("\n".join(lines).rstrip() + "\n")

print(f"Wrote {outdir}/results.json, phases.csv, tables.md")
for scenario in scenario_order:
    s = summary[scenario]
    if (scenario.startswith("B1-") or scenario.startswith("B2-")
            or scenario.startswith("B3-") or scenario.startswith("B4-")):
        msgs = med(s["phase"].get("msgs_per_s")) or 0.0
        wall = med(s["phase"].get("wall_seconds")) or 0.0
        e2e = s.get("e2e") or {}
        eta = med(e2e.get("e2e_msgs_per_s"))
        print(f"  {scenario}: median {msgs:,.1f} msgs/s over {wall:.3f}s, hydrated {eta:,.1f} msgs/s" if eta is not None else f"  {scenario}: median {msgs:,.1f} msgs/s over {wall:.3f}s")
    elif scenario.startswith("B5-"):
        e2e = s.get("e2e") or {}
        drain = med(e2e.get("drain_msgs_per_s")) or 0.0
        print(f"  {scenario}: median drain {drain:,.1f} msgs/s, {med(e2e.get('latency_p50_ms')) or 0.0:.2f} ms p50")
    elif scenario.startswith("B6-"):
        st = s.get("stress") or {}
        wr = st.get("window_msgs_per_s") or {}
        print(f"  {scenario}: inserted {st.get('inserted_events')} over {st.get('actual_stress_seconds')}s, "
              f"sustained {med(s['phase'].get('msgs_per_s')) or 0.0:,.1f} msgs/s, "
              f"window p50 {wr.get('p50') or 0.0:,.1f} msgs/s, p95 {wr.get('p95') or 0.0:,.1f} msgs/s, "
              f"backlog@stress-end {st.get('backlog_at_stress_end_events')}")
PY
}

build_harness

echo "==> Up compose stack (project $PROJECT)"
COMPOSE_UP_DONE=1
compose up -d --wait

SERVICES=(mssql mongo kvrocks arteria arteria-cdc arteria-cdc-mongo)
declare -A CONT_BY_SERVICE=()
CONTAINERS=()
for service in "${SERVICES[@]}"; do
  name="$(get_container "$service")"
  CONT_BY_SERVICE["$service"]="$name"
  CONTAINERS+=("$name")
done
MSSQL="${CONT_BY_SERVICE[mssql]}"
MONGO="${CONT_BY_SERVICE[mongo]}"
KV="${CONT_BY_SERVICE[kvrocks]}"

MAP_JSON="$(
  for service in "${SERVICES[@]}"; do
    printf '%s\t%s\n' "$service" "${CONT_BY_SERVICE[$service]}"
  done | python3 -c 'import json, sys
pairs = [line.rstrip("\n").split("\t", 1) for line in sys.stdin if line.strip()]
print(json.dumps({container: service for service, container in pairs}))'
)"

QUOTAS_FILE="$TMP/quotas.json"
echo "==> Apply cgroup v2 quotas"
apply_quotas "$QUOTAS_FILE"

CONFIG_OUT="$TMP/config.json" \
PROJECT="$PROJECT" RUNS="$RUNS" QUICK="$QUICK" SQL_ROWS="$SQL_ROWS" MONGO_DOCS="$MONGO_DOCS" \
IDLE_SECONDS="$IDLE_SECONDS" INTERVAL_MS="$INTERVAL_MS" DRAIN_TIMEOUT="$DRAIN_TIMEOUT" \
MIX_RATE="$MIX_RATE" MIX_DURATION="$MIX_DURATION" MIX_COUNT="$MIX_COUNT" \
MIX_BATCH="$MIX_BATCH" MIX_TICK_MS="$MIX_TICK_MS" \
B3_BATCH_SQL="$B3_BATCH_SQL" B3_BATCH_MONGO="$B3_BATCH_MONGO" \
WARMUP_EVENTS="$WARMUP_EVENTS" BACKLOG="$BACKLOG" B5_CONSUMERS="$B5_CONSUMERS" \
STRESS_DURATION="$STRESS_DURATION" STRESS_RATE="$STRESS_RATE" STRESS_BATCH="$STRESS_BATCH" \
STRESS_MAX_BACKLOG="$STRESS_MAX_BACKLOG" STRESS_WINDOW_SEC="$STRESS_WINDOW_SEC" \
STRESS_DRAIN_TIMEOUT="$STRESS_DRAIN_TIMEOUT" \
CONSUMER_BATCH="$CONSUMER_BATCH" CONSUMER_CREDIT="$CONSUMER_CREDIT" CONSUMER_WINDOW_MS="$CONSUMER_WINDOW_MS" \
E2E="$E2E" QUOTAS_FILE="$QUOTAS_FILE" LEASE_TTL_MS="$CDC_LEASE_TTL_MS" \
SCENARIOS="$SCENARIOS" SOURCES="$SOURCES" ARTERIA_BIN="$ARTERIA_BIN" MAP_JSON="$MAP_JSON" \
CDC_MONGO_IMAGE="$CDC_MONGO_IMAGE" CDC_MINIO_IMAGE="$CDC_MINIO_IMAGE" CDC_MC_IMAGE="$CDC_MC_IMAGE" \
SERVICES_JOINED="${SERVICES[*]}" python3 <<'PY'
import json, os
with open(os.environ["QUOTAS_FILE"], encoding="utf-8") as f:
    quotas = json.load(f)
cfg = {
    "project": os.environ["PROJECT"],
    "runs": int(os.environ["RUNS"]),
    "quick": bool(int(os.environ["QUICK"])),
    "sql_rows": int(os.environ["SQL_ROWS"]),
    "mongo_docs": int(os.environ["MONGO_DOCS"]),
    "idle_seconds": float(os.environ["IDLE_SECONDS"]),
    "interval_ms": int(os.environ["INTERVAL_MS"]),
    "drain_timeout_seconds": int(os.environ["DRAIN_TIMEOUT"]),
    "mix_rate": float(os.environ["MIX_RATE"]),
    "mix_duration_seconds": float(os.environ["MIX_DURATION"]),
    "mix_count": int(os.environ["MIX_COUNT"]),
    "mix_batch": int(os.environ["MIX_BATCH"]),
    "mix_tick_ms": int(os.environ["MIX_TICK_MS"]),
    "b3_batch_sql": int(os.environ["B3_BATCH_SQL"]),
    "b3_batch_mongo": int(os.environ["B3_BATCH_MONGO"]),
    "warmup_events": int(os.environ["WARMUP_EVENTS"]),
    "backlog": int(os.environ["BACKLOG"]),
    "b5_consumers": [int(x) for x in os.environ["B5_CONSUMERS"].split(",") if x.strip()],
    "stress_duration_seconds": float(os.environ["STRESS_DURATION"]),
    "stress_rate": float(os.environ["STRESS_RATE"]),
    "stress_batch": int(os.environ["STRESS_BATCH"]),
    "stress_max_backlog": int(os.environ["STRESS_MAX_BACKLOG"]),
    "stress_window_seconds": float(os.environ["STRESS_WINDOW_SEC"]),
    "stress_drain_timeout_seconds": int(os.environ["STRESS_DRAIN_TIMEOUT"]),
    "consumer_batch_size": int(os.environ["CONSUMER_BATCH"]),
    "consumer_credit": int(os.environ["CONSUMER_CREDIT"]),
    "consumer_window_ms": int(os.environ["CONSUMER_WINDOW_MS"]),
    "e2e_enabled": bool(int(os.environ["E2E"])),
    "lease_ttl_ms": int(os.environ["LEASE_TTL_MS"]),
    "quotas": quotas,
    "scenarios": os.environ["SCENARIOS"],
    "inline_max_bytes": int(os.environ.get("CDC_INLINE_MAX_BYTES", "65536")),
    "sources": os.environ["SOURCES"],
    "arteria_bin": os.environ["ARTERIA_BIN"],
    "services": os.environ["SERVICES_JOINED"].split(),
    "images": {
        "mssql": "mcr.microsoft.com/mssql/server:2022-latest",
        "mongo": os.environ["CDC_MONGO_IMAGE"],
        "minio": os.environ["CDC_MINIO_IMAGE"],
        "mc": os.environ["CDC_MC_IMAGE"],
        "kvrocks": "apache/kvrocks:2.11.0",
        "arteria": "arteria:local",
        "arteria_cdc": "arteria-cdc:local",
    },
    "container_map": json.loads(os.environ["MAP_JSON"]),
}
with open(os.environ["CONFIG_OUT"], "w", encoding="utf-8") as f:
    json.dump(cfg, f, indent=2)
PY

mkdir -p "$RESULTS"
: > "$TMP/phases.jsonl"

wait_http "http://127.0.0.1:${SQL_METRICS_PORT}/health" 30 || die "SQL engine metrics endpoint not healthy"
wait_http "http://127.0.0.1:${MONGO_METRICS_PORT}/health" 30 || die "Mongo engine metrics endpoint not healthy"
wait_http "http://127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}/metrics" 30 || die "Arteria broker /metrics endpoint not healthy"
if ((WANT_SQL && (WANT_B1 || WANT_B3))); then
  # CDC on a table with NVARCHAR(MAX)/VARBINARY(MAX) needs SQL Server's max text repl size
  # raised so Tier M/L inserts (which exceed the 64 KiB default) are accepted.
  podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" \
    -d cdc_test -b -Q "EXEC sp_configure 'max text repl size', -1; RECONFIGURE;" >/dev/null \
    || die "failed to configure SQL Server max text repl size for large CDC payloads"
fi
# Let startup CDC capture/change-stream work settle before sampling baselines.
sleep 2

for ((run = 1; run <= RUNS; run++)); do
  if ((WANT_B0)); then
    run_b0 "$run"
  fi
  if ((WANT_B1)); then
    if ((WANT_SQL)); then
      run_mixed "$run" mssql "B1"
    fi
    if ((WANT_MONGO)); then
      run_mixed "$run" mongo "B1"
    fi
  fi
  if ((WANT_B2)); then
    if ((WANT_SQL)); then
      run_b2 "$run" mssql "B2"
    fi
    if ((WANT_MONGO)); then
      run_b2 "$run" mongo "B2"
    fi
  fi
  if ((WANT_B3)); then
    if ((WANT_SQL)); then
      run_mixed "$run" mssql "B3"
    fi
    if ((WANT_MONGO)); then
      run_mixed "$run" mongo "B3"
    fi
  fi
  if ((WANT_B4)); then
    if ((WANT_SQL)); then
      run_b2 "$run" mssql "B4"
    fi
    if ((WANT_MONGO)); then
      run_b2 "$run" mongo "B4"
    fi
  fi
  if ((WANT_B5)); then
    if ((WANT_SQL)); then
      run_b5 "$run" mssql
    fi
    if ((WANT_MONGO)); then
      run_b5 "$run" mongo
    fi
  fi
  if ((WANT_B6)); then
    if ((WANT_SQL)); then
      run_b6 "$run" mssql
    fi
    if ((WANT_MONGO)); then
      run_b6 "$run" mongo
    fi
  fi
done

finalize

echo "==> Benchmark complete: $RESULTS"
