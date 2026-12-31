#!/usr/bin/env bash
# Live MinIO/S3 backup snapshot restore failure/recovery variants:
#   - restore an older snapshot while a newer one exists, rewind using the restored
#     snapshot timestamp (and zero clamp / --earliest), and verify audit + replay;
#   - fail closed on missing/corrupt/truncated S3 objects and partial restores without
#     overwriting the broker's existing data directory.
# Standalone against a fresh unique compose project, or reuse an existing one with
# CDC_RESTORE_USE_EXISTING=1.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/deploy/compose/docker-compose.yml"
PROJECT="${CDC_IT_PROJECT:-cdc-restore-failures}"
USE_EXISTING="${CDC_RESTORE_USE_EXISTING:-0}"
KEEP="${CDC_RESTORE_KEEP:-0}"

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

SQL_METRICS_PORT="$CDC_SQL_METRICS_PORT"
TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
ADMIN="127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}"
SQL_TOPIC="cdc.siscred.dbo.Orders"
KVROCKS_PORT=6666
MINIO_PORT="$CDC_MINIO_PORT"
SAFETY_MARGIN_MS="${CDC_REWIND_SAFETY_MARGIN_MS:-300000}"

TMP_BASE="${CDC_RESTORE_TMP_DIR:-${TMPDIR:-/tmp}}"
mkdir -p "$TMP_BASE"
TMP="$(mktemp -d "$TMP_BASE/cdc-restore.XXXXXX")"

compose() {
  podman compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
}

container_for() {
  local svc="$1"
  podman ps --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$svc" --format '{{.Names}}' | head -1
}

cleanup() {
  if [[ -d "$TMP" ]]; then
    podman run --rm --user 0:0 -v "$TMP:/work:rw,z" --entrypoint /bin/sh "$CDC_MC_IMAGE" \
      -c 'chmod -R a+rwX /work >/dev/null 2>&1 || true' >/dev/null 2>&1 || true
    rm -rf "$TMP" 2>/dev/null || true
  fi
  if [[ "$USE_EXISTING" != "1" && "$KEEP" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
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

ARTERIA_BIN="${ARTERIA_BIN:-}"
if [[ -z "$ARTERIA_BIN" ]]; then
  if command -v arteria >/dev/null 2>&1; then
    ARTERIA_BIN="$(command -v arteria)"
  elif [[ -x "$ROOT/../arteria/arteria" ]]; then
    ARTERIA_BIN="$ROOT/../arteria/arteria"
  else
    fail "set ARTERIA_BIN=/path/to/arteria (or build ../arteria/arteria)"
  fi
elif [[ "$ARTERIA_BIN" != /* ]]; then
  if [[ -x "$ARTERIA_BIN" ]]; then
    ARTERIA_BIN="$(cd "$(dirname "$ARTERIA_BIN")" && pwd)/$(basename "$ARTERIA_BIN")"
  elif [[ -x "$ROOT/../arteria/arteria" ]]; then
    ARTERIA_BIN="$ROOT/../arteria/arteria"
  fi
fi
[[ -x "$ARTERIA_BIN" ]] || fail "ARTERIA_BIN is not executable: $ARTERIA_BIN"

mc() {
  local script="$1"
  shift
  podman run --rm --network host --user 0:0 -e "MINIO_PORT=${MINIO_PORT}" "$@" \
    --entrypoint /bin/sh "$CDC_MC_IMAGE" -c \
    "mc alias set local http://127.0.0.1:\${MINIO_PORT} minioadmin minioadmin >/dev/null && $script"
}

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
    count="$(messages_for "$(ctl_topics)" "$topic")"
    if (( count >= minimum )); then return 0; fi
    sleep 1
  done
  return 1
}

wait_topic_stable() {
  local topic="$1" stable_seconds="${2:-2}" max_seconds="${3:-20}"
  local deadline=$((SECONDS + max_seconds)) current last=-1 since=$SECONDS
  while (( SECONDS < deadline )); do
    current="$(messages_for "$(ctl_topics)" "$topic")"
    if [[ "$current" == "$last" ]]; then
      if (( SECONDS - since >= stable_seconds )); then return 0; fi
    else
      last="$current"
      since=$SECONDS
    fi
    sleep 1
  done
  return 1
}

redis_get() {
  podman exec "$KVROCKS" redis-cli -p "$KVROCKS_PORT" --raw GET "$1" 2>/dev/null || true
}

redis_exists() {
  local out
  out="$(podman exec "$KVROCKS" redis-cli -p "$KVROCKS_PORT" --raw EXISTS "$1" 2>/dev/null | tr -d '\r\n')"
  [[ "$out" == "1" ]]
}

sql_exec() {
  podman exec "$MSSQL" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'ChangeMe_Cdc_12345!' \
    -d cdc_test -Q "$1" >/dev/null
}

volume_fingerprint() {
  local vol="$1"
  podman run --rm --user 0:0 -v "${vol}:/data:ro" --entrypoint /bin/sh "$MSSQL_IMAGE" -c \
    'cd /data && find . -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum' \
    2>/dev/null | awk '{print $1}'
}

validate_snapshot_dir() {
  local dir="$1"
  python3 - "$dir" <<'PY'
import json, os, re, struct, sys
from pathlib import Path

root = Path(sys.argv[1])
def bad(msg):
    print(f"restore validation failed: {msg}", file=sys.stderr)
    sys.exit(1)

if not root.is_dir():
    bad(f"staged snapshot directory {root} is missing")
topo_path = root / "topology.json"
if not topo_path.is_file():
    bad("missing required object topology.json (partial or missing S3 restore)")
try:
    topo = json.loads(topo_path.read_text(encoding="utf-8"))
except Exception as e:
    bad(f"corrupt topology.json: {e}")
if not isinstance(topo, dict) or topo.get("version") != 1:
    bad("corrupt topology.json: expected version 1 object")
topics = topo.get("topics")
subs = topo.get("subscriptions")
if not isinstance(topics, list) or not isinstance(subs, list):
    bad("corrupt topology.json: topics/subscriptions must be arrays")

segments = 0
for t in topics:
    if not isinstance(t, dict):
        bad("corrupt topology.json: topic entry is not an object")
    name = t.get("name")
    parts = t.get("partitions")
    if not isinstance(name, str) or not name or "/" in name or name in (".", ".."):
        bad(f"corrupt topology.json: invalid topic name {name!r}")
    if not isinstance(parts, int) or parts < 1:
        bad(f"corrupt topology.json: topic {name} has invalid partitions {parts!r}")
    tdir = root / "topics" / name
    if not tdir.is_dir():
        bad(f"missing topic directory topics/{name} (partial restore)")
    on_disk = {p.name for p in tdir.iterdir() if p.is_dir()}
    expected = {str(i) for i in range(parts)}
    if on_disk != expected:
        bad(f"topic {name}: partition directories {sorted(on_disk)} != expected {sorted(expected)}")
    for i in range(parts):
        pdir = tdir / str(i)
        logs = sorted(p for p in pdir.iterdir() if re.fullmatch(r"\d{20}\.log", p.name))
        if not logs:
            bad(f"missing segment log for topic {name} partition {i} (partial restore)")
        for log in logs:
            size = log.stat().st_size
            if size < 16:
                bad(f"corrupt segment {name}/{i}/{log.name}: header is {size} bytes (<16, truncated restore)")
            with log.open("rb") as fh:
                raw = fh.read(16)
            magic, version, reserved, base = struct.unpack(">4sHHQ", raw)
            if magic != b"ARTL":
                bad(f"corrupt segment {name}/{i}/{log.name}: not an Arteria segment (bad magic)")
            if version != 1:
                bad(f"corrupt segment {name}/{i}/{log.name}: unsupported format version {version}")
            want_base = int(log.name[:20])
            if base != want_base:
                bad(f"corrupt segment {name}/{i}/{log.name}: header base {base} != filename base {want_base}")
            segments += 1
        idx_names = {p.name for p in pdir.iterdir() if re.fullmatch(r"\d{20}\.idx", p.name)}
        missing_for_idx = sorted(idx_names - {n[:-4] + ".log" for n in idx_names})
        if missing_for_idx:
            bad(f"missing segment log for summary in topic {name} partition {i}: {missing_for_idx}")
print(f"restore validation ok: {len(topics)} topics, {segments} segments")
PY
}

restore_snapshot_verified() {
  local name="$1" dest="$2"
  local listing out
  rm -rf "$dest" 2>/dev/null || true
  mkdir -p "$dest"
  if ! out="$(mc "mc ls --recursive local/arteria-cdc-backups/arteria-snapshots/$name" 2>&1)"; then
    echo "RESTORE FAILED: cannot list S3 snapshot 's3://arteria-cdc-backups/arteria-snapshots/$name': $out" >&2
    echo "RESTORE FAILED CLOSED: existing data_dir was NOT modified; see deploy/backup-sidecar/README.md" >&2
    return 1
  fi
  if [[ -z "$(printf '%s' "$out" | tr -d '[:space:]')" ]]; then
    echo "RESTORE FAILED: snapshot 's3://arteria-cdc-backups/arteria-snapshots/$name' is missing or empty (missing S3 object)" >&2
    echo "RESTORE FAILED CLOSED: existing data_dir was NOT modified; see deploy/backup-sidecar/README.md" >&2
    return 1
  fi
  if ! out="$(mc "mc mirror --overwrite local/arteria-cdc-backups/arteria-snapshots/$name /restore" -v "$dest:/restore:rw,z" 2>&1)"; then
    echo "RESTORE FAILED: mc mirror into staging failed for '$name': $out" >&2
    echo "RESTORE FAILED CLOSED: existing data_dir was NOT modified; see deploy/backup-sidecar/README.md" >&2
    return 1
  fi
  if ! validate_snapshot_dir "$dest"; then
    echo "RESTORE FAILED CLOSED: staged snapshot '$name' rejected; existing data_dir was NOT modified." >&2
    echo "See deploy/backup-sidecar/README.md (restore failure runbook)." >&2
    return 1
  fi
  return 0
}

install_staged_snapshot() {
  local stage="$1"
  podman stop "$ARTERIA" >/dev/null
  mc "rm -rf /data/* /data/.[!.]* 2>/dev/null || true; cp -a /restore/. /data/ && chmod -R a+rwX /data" \
    -v "${PROJECT}_arteria-data:/data:rw" -v "$stage:/restore:ro,z" >/dev/null
  podman start "$ARTERIA" >/dev/null
  wait_until 25 broker_ready || fail "broker did not become ready after restore"
}

archive_snapshot() {
  local name="$1" listing
  mc "mc mirror --overwrite /backups/$name local/arteria-cdc-backups/arteria-snapshots/$name" \
    -v "${PROJECT}_arteria-backups:/backups" >/dev/null
  listing="$(mc "mc ls --recursive local/arteria-cdc-backups/arteria-snapshots/$name")"
  grep -q 'topology.json$' <<<"$listing" || fail "archived snapshot $name missing topology.json"
  grep -qE '[0-9]{20}\.log$' <<<"$listing" || fail "archived snapshot $name missing segment log"
}

snapshot_now() {
  local out
  out="$("$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" snapshot)"
  SNAP_PATH="$(OUT="$out" python3 -c 'import json,os; print(json.loads(os.environ["OUT"])["path"])')"
  SNAP_NAME="$(basename "$SNAP_PATH")"
  [[ "$SNAP_NAME" =~ ^arteria-[0-9]+$ ]] || fail "unexpected snapshot directory name: $SNAP_PATH"
  SNAP_MS="${SNAP_NAME#arteria-}"
}

verify_topic_payloads() {
  local topic="$1" minimum="$2"
  local file="$TMP/peek-${RANDOM}.json"
  "$ARTERIA_BIN" ctl --admin "$ADMIN" --token "$ADMIN_TOKEN" peek "$topic" --count 100 > "$file"
  TOPIC_FILE="$file" MIN="$minimum" python3 - <<'PY'
import json, os
msgs = json.load(open(os.environ["TOPIC_FILE"]))
assert len(msgs) >= int(os.environ["MIN"]), (len(msgs), os.environ["MIN"])
for item in msgs:
    env = json.loads(item["body"])
    assert env.get("source") == "siscred", env
    assert env.get("table") == "dbo.Orders", env
    assert "payload" in env and "key" in env, env
print(f"  verified {len(msgs)} readable envelopes on the restored/replayed topic")
PY
  rm -f "$file"
}

verify_rewind_audit() {
  local mode="$1" expected_from="$2" previous="$3"
  local audit
  audit="$(redis_get "cdc:v1:rewind:siscred")"
  [[ -n "$audit" ]] || fail "rewind audit key cdc:v1:rewind:siscred missing"
  AUDIT="$audit" MODE="$mode" EXPECTED_FROM="$expected_from" PREVIOUS="$previous" python3 - <<'PY'
import json, os
a = json.loads(os.environ["AUDIT"])
assert a["source"] == "siscred", a
assert a["mode"] == os.environ["MODE"], a
assert isinstance(a["at_ms"], int) and a["at_ms"] > 0, a
if os.environ["MODE"] == "from_ms":
    assert a.get("from_ms") == int(os.environ["EXPECTED_FROM"]), a
else:
    assert a.get("from_ms") is None, a
assert a.get("previous_checkpoint") == os.environ["PREVIOUS"], a
print(f"  audit ok: {a}")
PY
  if redis_exists "cdc:v1:checkpoint:siscred"; then
    fail "rewind did not delete checkpoint key"
  fi
  if redis_exists "cdc:v1:snapshot:siscred:dbo.Orders"; then
    fail "rewind did not delete snapshot state key"
  fi
}

run_rewind_from_ms() {
  local ref="$1" previous="$2"
  local out
  out="$(compose run --rm --no-deps -T --entrypoint /usr/local/bin/arteria-cdc arteria-cdc \
    rewind --config /etc/arteria-cdc/arteria-cdc.toml --source siscred --from-ms "$ref")"
  grep -q 'rewound source=siscred mode=from_ms' <<<"$out" || fail "unexpected rewind output: $out"
  verify_rewind_audit from_ms "$ref" "$previous"
}

run_rewind_earliest() {
  local previous="$1"
  local out
  out="$(compose run --rm --no-deps -T --entrypoint /usr/local/bin/arteria-cdc arteria-cdc \
    rewind --config /etc/arteria-cdc/arteria-cdc.toml --source siscred --earliest)"
  grep -q 'rewound source=siscred mode=earliest' <<<"$out" || fail "unexpected rewind output: $out"
  verify_rewind_audit earliest "" "$previous"
}

start_engine_and_wait() {
  local expected="$1" seconds="${2:-45}"
  podman start "$SQL_CDC" >/dev/null
  local deadline=$((SECONDS + seconds)) count cp
  while (( SECONDS < deadline )); do
    count="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
    cp="$(redis_get "cdc:v1:checkpoint:siscred")"
    if [[ -n "$cp" ]] && (( count >= expected )); then
      sleep 1
      count="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
      cp="$(redis_get "cdc:v1:checkpoint:siscred")"
      if [[ -n "$cp" ]] && (( count == expected )); then
        echo "  replay reached expected $expected messages with checkpoint present"
        return 0
      fi
      fail "replay count after settle was $count (expected $expected; duplicate or missing events)"
    fi
    sleep 1
  done
  return 1
}

assert_still_running_and_unchanged() {
  local label="$1"
  broker_ready || fail "$label: broker is no longer ready"
  local count fp
  count="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
  [[ "$count" -eq "$N_FINAL" ]] || fail "$label: topic count changed $N_FINAL -> $count"
  fp="$(volume_fingerprint "${PROJECT}_arteria-data")"
  [[ "$fp" == "$FAILURE_BASE_FP" ]] || fail "$label: existing data volume changed"
}

assert_broker_refuses_snapshot() {
  local stage="$1" expected="$2" label="$3"
  local work="$TMP/broker-check-${RANDOM}"
  local out rc
  rm -rf "$work"
  cp -a "$stage" "$work"
  chmod -R a+rwX "$work"
  set +e
  out="$(timeout 10 podman run --rm --network none --user 0:0 \
    -v "$work:/data:rw,z" \
    -v "$ROOT/deploy/arteria.toml:/etc/arteria/arteria.toml:ro,z" \
    -e ARTERIA_CONFIG=/etc/arteria/arteria.toml \
    -e ARTERIA_DATA_DIR=/data \
    -e ARTERIA_LISTEN=127.0.0.1:5680 \
    -e ARTERIA_ADMIN_LISTEN=127.0.0.1:5681 \
    "$ARTERIA_IMAGE" serve 2>&1)"
  rc=$?
  set -e
  rm -rf "$work"
  if (( rc == 0 || rc == 124 )); then
    fail "$label: broker unexpectedly started on corrupt snapshot (rc=$rc)"
  fi
  grep -q "$expected" <<<"$out" || fail "$label: broker error missing '$expected': $out"
  echo "  broker refused corrupt snapshot (rc=$rc): $(printf '%s' "$out" | tail -1)"
}

echo "==> Up/check compose stack (project $PROJECT)"
if [[ "$USE_EXISTING" != "1" ]]; then
  compose up -d --wait arteria-cdc
fi

ARTERIA="$(container_for arteria)"
SQL_CDC="$(container_for arteria-cdc)"
MSSQL="$(container_for mssql)"
KVROCKS="$(container_for kvrocks)"
MINIO="$(container_for minio)"
[[ -n "$ARTERIA" && -n "$SQL_CDC" && -n "$MSSQL" && -n "$KVROCKS" && -n "$MINIO" ]] \
  || fail "compose containers not found for project $PROJECT"
ARTERIA_IMAGE="$(podman inspect "$ARTERIA" --format '{{.Image}}')"
MSSQL_IMAGE="$(podman inspect "$MSSQL" --format '{{.Image}}')"
wait_until 30 broker_ready || fail "broker did not become ready"

RUN_ID="$(date +%s%N)"
BASE_ID=$(( 200000 + (RUN_ID % 700000) ))

echo "==> Scenario A: two snapshots, restore older snapshot, rewind clamp/audit/replay"
wait_topic_at_least "$SQL_TOPIC" 1 30 || fail "initial SQL events were not published"
wait_topic_stable "$SQL_TOPIC" 2 20 || fail "initial SQL events did not settle"
BEFORE_BASE="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
sql_exec "INSERT INTO dbo.Orders (id,status,amount,updated_at) VALUES (${BASE_ID},N'restore-older-base',CAST('42.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());"
wait_topic_at_least "$SQL_TOPIC" "$((BEFORE_BASE + 1))" 25 || fail "baseline SQL event was not published"
wait_topic_stable "$SQL_TOPIC" 1 15 || fail "baseline SQL events did not settle"
podman stop "$SQL_CDC" >/dev/null
snapshot_now
S1_NAME="$SNAP_NAME"
S1_MS="$SNAP_MS"
N_S1="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
[[ "$N_S1" -ge 1 ]] || fail "snapshot S1 has no messages: $N_S1"
archive_snapshot "$S1_NAME"
echo "  S1 $S1_NAME messages=$N_S1"

podman start "$SQL_CDC" >/dev/null
sql_exec "INSERT INTO dbo.Orders (id,status,amount,updated_at) VALUES ($((BASE_ID + 1)),N'restore-older-after-s1',CAST('43.0000' AS DECIMAL(18,4)),SYSUTCDATETIME());"
wait_topic_at_least "$SQL_TOPIC" "$((N_S1 + 1))" 30 || fail "post-S1 SQL event was not published"
wait_topic_stable "$SQL_TOPIC" 1 15 || fail "post-S1 SQL events did not settle"
podman stop "$SQL_CDC" >/dev/null
sleep 1
snapshot_now
S2_NAME="$SNAP_NAME"
S2_MS="$SNAP_MS"
N_S2="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
(( S2_MS > S1_MS )) || fail "snapshot timestamps not strictly increasing: $S1_MS -> $S2_MS"
(( N_S2 > N_S1 )) || fail "newer snapshot did not capture additional messages: $N_S1 -> $N_S2"
archive_snapshot "$S2_NAME"
echo "  S2 $S2_NAME messages=$N_S2 (newer; archive has both snapshots)"

STAGE_S1="$TMP/stage-s1"
restore_snapshot_verified "$S1_NAME" "$STAGE_S1" || fail "valid older snapshot failed validation"
install_staged_snapshot "$STAGE_S1"
wait_topic_at_least "$SQL_TOPIC" "$N_S1" 15 || fail "restored older snapshot is missing S1 messages"
COUNT_RESTORED="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
[[ "$COUNT_RESTORED" -eq "$N_S1" ]] || fail "restored older snapshot has $COUNT_RESTORED messages, expected $N_S1"
verify_topic_payloads "$SQL_TOPIC" "$N_S1"
echo "  restored older snapshot $S1_NAME cleanly (messages $N_S1, newer $S2_NAME not used)"

if (( S1_MS > SAFETY_MARGIN_MS )); then
  REF_OLDER=$((S1_MS - SAFETY_MARGIN_MS))
else
  REF_OLDER=0
fi
if (( S2_MS > SAFETY_MARGIN_MS )); then
  REF_NEWER=$((S2_MS - SAFETY_MARGIN_MS))
else
  REF_NEWER=0
fi
(( REF_OLDER < REF_NEWER )) || fail "older snapshot reference $REF_OLDER is not before newer reference $REF_NEWER"

PRE_CP="$(redis_get "cdc:v1:checkpoint:siscred")"
[[ -n "$PRE_CP" ]] || fail "pre-rewind checkpoint missing"
echo "  rewind older snapshot reference=$REF_OLDER (newer reference would be $REF_NEWER)"
run_rewind_from_ms "$REF_OLDER" "$PRE_CP"
start_engine_and_wait "$N_S2" 45 || fail "replay after older-snapshot rewind did not catch up to $N_S2"
verify_topic_payloads "$SQL_TOPIC" "$N_S2"

echo "  rewind zero clamp (--from-ms 0)"
podman stop "$SQL_CDC" >/dev/null
PRE_CP_ZERO="$(redis_get "cdc:v1:checkpoint:siscred")"
[[ -n "$PRE_CP_ZERO" ]] || fail "checkpoint missing before zero-clamp rewind"
run_rewind_from_ms 0 "$PRE_CP_ZERO"
start_engine_and_wait "$N_S2" 45 || fail "replay after zero-clamp rewind did not catch up to $N_S2"

echo "  rewind earliest retained (--earliest)"
podman stop "$SQL_CDC" >/dev/null
PRE_CP_EARLY="$(redis_get "cdc:v1:checkpoint:siscred")"
[[ -n "$PRE_CP_EARLY" ]] || fail "checkpoint missing before --earliest rewind"
run_rewind_earliest "$PRE_CP_EARLY"
start_engine_and_wait "$N_S2" 45 || fail "replay after --earliest rewind did not catch up to $N_S2"
verify_topic_payloads "$SQL_TOPIC" "$N_S2"
curl -fsS "http://127.0.0.1:${SQL_METRICS_PORT}/metrics" | grep '^arteria_cdc_events_published_total [1-9]' >/dev/null \
  || fail "engine metrics did not record replayed publishes"
echo "PASS [A] older snapshot restore + rewind older-reference/zero/earliest + audit + replay"

echo "==> Scenario B: missing/corrupt S3 objects and partial restores fail closed"
N_FINAL="$(messages_for "$(ctl_topics)" "$SQL_TOPIC")"
FAILURE_BASE_FP="$(volume_fingerprint "${PROJECT}_arteria-data")"
[[ -n "$FAILURE_BASE_FP" ]] || fail "could not fingerprint existing data volume"
echo "  existing broker state: messages=$N_FINAL data_fp=$FAILURE_BASE_FP"

NEXT_VARIANT_MS=$((S2_MS + 1000))
mc_retry() {
  local attempt
  for attempt in 1 2 3 4 5; do
    if mc "$@"; then return 0; fi
    sleep 1
  done
  return 1
}

make_variant() {
  NEXT_VARIANT_MS=$((NEXT_VARIANT_MS + 100))
  VARIANT_NAME="arteria-${NEXT_VARIANT_MS}"
  mc_retry "mc mirror --overwrite /backups/$S2_NAME local/arteria-cdc-backups/arteria-snapshots/$VARIANT_NAME" \
    -v "${PROJECT}_arteria-backups:/backups" >/dev/null \
    || fail "could not stage S3 snapshot variant $VARIANT_NAME"
}

segment_key_for() {
  local variant="$1" listing
  listing="$(mc_retry "mc ls --recursive local/arteria-cdc-backups")" \
    || fail "could not list S3 snapshot variants for $variant"
  printf '%s\n' "$listing" \
    | awk -v prefix="arteria-snapshots/${variant}/topics/cdc.siscred.dbo.Orders/" \
      'index($0, prefix) && $NF ~ /[0-9]{20}\.log$/ { print $NF; exit }'
}

MISSING_SNAPSHOT="arteria-$((S2_MS + 999))"
if restore_snapshot_verified "$MISSING_SNAPSHOT" "$TMP/stage-missing-snapshot" >"$TMP/missing-snapshot.log" 2>&1; then
  fail "restore of missing snapshot unexpectedly succeeded"
fi
grep -q 'missing or empty (missing S3 object)' "$TMP/missing-snapshot.log" \
  || fail "missing snapshot error unclear: $(cat "$TMP/missing-snapshot.log")"
assert_still_running_and_unchanged "missing snapshot"
echo "  PASS missing snapshot object: $(head -1 "$TMP/missing-snapshot.log")"

make_variant
V_MISSING_TOPO="$VARIANT_NAME"
mc_retry "mc rm local/arteria-cdc-backups/arteria-snapshots/$V_MISSING_TOPO/topology.json" >/dev/null
if restore_snapshot_verified "$V_MISSING_TOPO" "$TMP/stage-missing-topology" >"$TMP/missing-topology.log" 2>&1; then
  fail "restore with missing topology.json unexpectedly succeeded"
fi
grep -q 'missing required object topology.json' "$TMP/missing-topology.log" \
  || fail "missing topology error unclear: $(cat "$TMP/missing-topology.log")"
assert_still_running_and_unchanged "missing topology object"
echo "  PASS missing topology object: $(grep 'restore validation failed' "$TMP/missing-topology.log" | head -1)"

make_variant
V_CORRUPT_TOPO="$VARIANT_NAME"
printf '{"version":1,' > "$TMP/bad-topology.json"
mc_retry "mc cp /fixtures/bad-topology.json local/arteria-cdc-backups/arteria-snapshots/$V_CORRUPT_TOPO/topology.json" \
  -v "$TMP:/fixtures:ro,z" >/dev/null
if restore_snapshot_verified "$V_CORRUPT_TOPO" "$TMP/stage-corrupt-topology" >"$TMP/corrupt-topology.log" 2>&1; then
  fail "restore with corrupt topology.json unexpectedly succeeded"
fi
grep -q 'corrupt topology.json' "$TMP/corrupt-topology.log" \
  || fail "corrupt topology error unclear: $(cat "$TMP/corrupt-topology.log")"
assert_broker_refuses_snapshot "$TMP/stage-corrupt-topology" "topology.json is damaged" "corrupt topology"
assert_still_running_and_unchanged "corrupt topology object"
echo "  PASS corrupt topology object: $(grep 'restore validation failed' "$TMP/corrupt-topology.log" | head -1)"

make_variant
V_MISSING_SEG="$VARIANT_NAME"
SEG_KEY="$(segment_key_for "$V_MISSING_SEG")"
[[ -n "$SEG_KEY" ]] || fail "no segment object found in $V_MISSING_SEG"
mc_retry "mc rm local/arteria-cdc-backups/$SEG_KEY" >/dev/null
if restore_snapshot_verified "$V_MISSING_SEG" "$TMP/stage-missing-segment" >"$TMP/missing-segment.log" 2>&1; then
  fail "restore with missing segment object unexpectedly succeeded"
fi
grep -Eq 'missing (topic directory|segment log)' "$TMP/missing-segment.log" \
  || fail "missing segment error unclear: $(cat "$TMP/missing-segment.log")"
assert_still_running_and_unchanged "missing segment object"
echo "  PASS missing segment object (partial restore): $(grep 'restore validation failed' "$TMP/missing-segment.log" | head -1)"

make_variant
V_CORRUPT_SEG="$VARIANT_NAME"
SEG_KEY="$(segment_key_for "$V_CORRUPT_SEG")"
[[ -n "$SEG_KEY" ]] || fail "no segment object found in $V_CORRUPT_SEG"
printf 'BAD!000000000000' > "$TMP/bad-segment.log"
mc_retry "mc cp /fixtures/bad-segment.log local/arteria-cdc-backups/$SEG_KEY" \
  -v "$TMP:/fixtures:ro,z" >/dev/null
if restore_snapshot_verified "$V_CORRUPT_SEG" "$TMP/stage-corrupt-segment" >"$TMP/corrupt-segment.log" 2>&1; then
  fail "restore with corrupt segment object unexpectedly succeeded"
fi
grep -q 'not an Arteria segment' "$TMP/corrupt-segment.log" \
  || fail "corrupt segment error unclear: $(cat "$TMP/corrupt-segment.log")"
assert_broker_refuses_snapshot "$TMP/stage-corrupt-segment" "not an Arteria segment" "corrupt segment"
assert_still_running_and_unchanged "corrupt segment object"
echo "  PASS corrupt segment object: $(grep 'restore validation failed' "$TMP/corrupt-segment.log" | head -1)"

make_variant
V_TRUNC_SEG="$VARIANT_NAME"
SEG_KEY="$(segment_key_for "$V_TRUNC_SEG")"
[[ -n "$SEG_KEY" ]] || fail "no segment object found in $V_TRUNC_SEG"
printf 'ARTL' > "$TMP/truncated-segment.log"
mc_retry "mc cp /fixtures/truncated-segment.log local/arteria-cdc-backups/$SEG_KEY" \
  -v "$TMP:/fixtures:ro,z" >/dev/null
if restore_snapshot_verified "$V_TRUNC_SEG" "$TMP/stage-truncated-segment" >"$TMP/truncated-segment.log.out" 2>&1; then
  fail "restore with truncated segment object unexpectedly succeeded"
fi
grep -q 'truncated restore' "$TMP/truncated-segment.log.out" \
  || fail "truncated segment error unclear: $(cat "$TMP/truncated-segment.log.out")"
assert_still_running_and_unchanged "truncated segment object"
echo "  PASS truncated segment object: $(grep 'restore validation failed' "$TMP/truncated-segment.log.out" | head -1)"

# Simulate an operator copying only topology.json without the topic segment files.
PARTIAL_STAGE="$TMP/stage-partial-local"
mkdir -p "$PARTIAL_STAGE"
cp "$STAGE_S1/topology.json" "$PARTIAL_STAGE/topology.json"
if validate_snapshot_dir "$PARTIAL_STAGE" >"$TMP/partial-local.log" 2>&1; then
  fail "partial local restore unexpectedly validated"
fi
grep -q 'missing topic directory' "$TMP/partial-local.log" \
  || fail "partial restore error unclear: $(cat "$TMP/partial-local.log")"
assert_still_running_and_unchanged "partial local restore"
echo "  PASS partial restored snapshot: $(grep 'restore validation failed' "$TMP/partial-local.log" | head -1)"

echo "==> Restore failure/recovery suite passed"
echo "PASS [B] missing/corrupt/truncated S3 objects, partial restore fail closed; existing data preserved"
