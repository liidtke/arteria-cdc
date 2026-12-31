#!/usr/bin/env bash
# Blood CdcConsumer broker-PROCESS restart live test.
#
# Starts a self-contained Arteria broker container from the local arteria:local image, runs the
# gated Blood test `live: Blood CdcConsumer redelivers an in-flight delivery after broker process
# restart`, and coordinates with it through two files:
#   1. the Blood consumer receives a delivery and leaves it unACKed, then writes the READY file;
#   2. this script confirms the subscription shows an in-flight delivery, SIGKILLs the broker
#      container/process, starts it again (asserting a new PID and `/ready`), and writes GO;
#   3. the Blood consumer's reconnecting client reconnects to the restarted broker, receives
#      the same message again (at-least-once redelivery), ACKs it, pings, and verifies via the
#      admin API that subscription lag/in-flight is zero.
#
# The test itself is skipped when `ARTERIA_TEST` is unset, so ordinary `blood test` is
# unaffected. This script is self-contained with its own container name/project and ports and
# cleans up on exit. Overrides:
#   CDC_IT_PROJECT (default cdc-blood-restart-$$)
#   CDC_BLOOD_RESTART_CONTAINER (default cdc-blood-restart-$$)
#   CDC_BLOOD_RESTART_PORT (default 16690), CDC_BLOOD_RESTART_ADMIN_PORT (default 16691)
#   CDC_HA_ARTERIA_IMAGE / CDC_BLOOD_RESTART_IMAGE (default first local arteria:local image)
#   CDC_TOKEN / CDC_ADMIN_TOKEN (default secret / admin-secret)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
PROJECT="${CDC_IT_PROJECT:-cdc-blood-restart-$$}"
NAME="${CDC_BLOOD_RESTART_CONTAINER:-$PROJECT}"
PORT="${CDC_BLOOD_RESTART_PORT:-16690}"
ADMIN_PORT="${CDC_BLOOD_RESTART_ADMIN_PORT:-16691}"
TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
IMAGE="${CDC_BLOOD_RESTART_IMAGE:-${CDC_HA_ARTERIA_IMAGE:-}}"
TMP="$(mktemp -d)"
chmod 755 "$TMP"
CFG="$TMP/arteria.toml"
READY_MARK="$TMP/consumer-in-flight"
GO_MARK="$TMP/broker-restarted"
BLOOD_LOG="$TMP/blood-test.log"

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
  if [[ -n "$IMAGE" ]]; then
    image_exists "$IMAGE" || fail "arteria image $IMAGE is not present locally"
    return
  fi
  local candidate
  for candidate in \
    "docker.io/library/arteria:local" "arteria:local" "localhost/arteria:local" \
    "localhost/arteria:latest" "docker.io/library/arteria:latest"; do
    if image_exists "$candidate"; then
      IMAGE="$candidate"
      return
    fi
  done
  fail "no local arteria:local image found; set CDC_BLOOD_RESTART_IMAGE or build ../arteria"
}

cleanup() {
  if [[ -n "${BLOOD_PID:-}" ]] && kill -0 "$BLOOD_PID" 2>/dev/null; then
    kill "$BLOOD_PID" 2>/dev/null || true
    wait "$BLOOD_PID" 2>/dev/null || true
  fi
  podman rm -f "$NAME" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}

trap cleanup EXIT

find_arteria_bin
pick_image

peer_token_sha="$("$ARTERIA_BIN" hash-token "$TOKEN")"
admin_token_sha="$("$ARTERIA_BIN" hash-token "$ADMIN_TOKEN")"
cat > "$CFG" <<EOF
listen = "0.0.0.0:5680"
admin_listen = "0.0.0.0:5681"
data_dir = "/data"
sync = "group"

[limits]
disk_free_limit = 0

[[token]]
name = "client"
sha256 = "$peer_token_sha"
publish = ["*"]
consume = ["*"]
declare = true

[[token]]
name = "admin"
sha256 = "$admin_token_sha"
admin = true
EOF
chmod 644 "$CFG"

broker_ready() {
  curl -fsS "http://127.0.0.1:${ADMIN_PORT}/ready" >/dev/null 2>&1
}

wait_broker_ready() {
  local deadline=$((SECONDS + 20))
  while (( SECONDS < deadline )); do
    if broker_ready; then return 0; fi
    sleep 0.2
  done
  return 1
}

subscription_in_flight() {
  local body
  body="$(curl -fsS -H "Authorization: Bearer ${ADMIN_TOKEN}" \
    "http://127.0.0.1:${ADMIN_PORT}/api/subscriptions" 2>/dev/null)" || return 1
  SUBS_JSON="$body" python3 - <<'PY'
import json, os
subs = json.loads(os.environ["SUBS_JSON"])
assert any(s.get("name", "").startswith("cdc.live-cdc-restart") and int(s.get("in_flight", 0)) >= 1 for s in subs), subs
PY
}

echo "==> Removing any stale container and starting Arteria broker $IMAGE on ${PORT} (admin ${ADMIN_PORT})"
podman rm -f "$NAME" >/dev/null 2>&1 || true
podman run -d --name "$NAME" --pull=never \
  -p "127.0.0.1:${PORT}:5680" \
  -p "127.0.0.1:${ADMIN_PORT}:5681" \
  -v "${CFG}:/etc/arteria/arteria.toml:ro,z" \
  "$IMAGE" serve /etc/arteria/arteria.toml >/dev/null
wait_broker_ready || { podman logs "$NAME" >&2 || true; fail "broker did not become ready"; }
OLD_PID="$(podman inspect --format '{{.State.Pid}}' "$NAME")"
echo "    broker ready, pid=${OLD_PID}"

echo "==> Running gated Blood live test"
(
  cd "$ROOT"
  ARTERIA_TEST="127.0.0.1:${PORT}" \
  ARTERIA_TEST_TOKEN="$TOKEN" \
  ARTERIA_TEST_ADMIN="127.0.0.1:${ADMIN_PORT}" \
  ARTERIA_TEST_ADMIN_TOKEN="$ADMIN_TOKEN" \
  ARTERIA_TEST_RESTART_READY="$READY_MARK" \
  ARTERIA_TEST_RESTART_GO="$GO_MARK" \
  blood test hydrate/blood -k "broker process restart" >"$BLOOD_LOG" 2>&1
) &
BLOOD_PID=$!

deadline=$((SECONDS + 30))
while [[ ! -f "$READY_MARK" ]]; do
  if ! kill -0 "$BLOOD_PID" 2>/dev/null; then
    cat "$BLOOD_LOG" >&2 || true
    fail "Blood test exited before signalling an in-flight delivery"
  fi
  if (( SECONDS >= deadline )); then
    cat "$BLOOD_LOG" >&2 || true
    fail "timed out waiting for the Blood consumer to hold an in-flight delivery"
  fi
  sleep 0.1
done
subscription_in_flight || {
  cat "$BLOOD_LOG" >&2 || true
  fail "broker did not report the Blood delivery as in-flight"
}
echo "    Blood consumer holds an unACKed in-flight delivery; killing broker pid=${OLD_PID}"

podman kill -s KILL "$NAME" >/dev/null
deadline=$((SECONDS + 10))
while podman inspect --format '{{.State.Running}}' "$NAME" 2>/dev/null | grep -q '^true$'; do
  if (( SECONDS >= deadline )); then fail "broker container did not stop after SIGKILL"; fi
  sleep 0.1
done

echo "==> Restarting broker process"
podman start "$NAME" >/dev/null
wait_broker_ready || { podman logs "$NAME" >&2 || true; fail "restarted broker did not become ready"; }
NEW_PID="$(podman inspect --format '{{.State.Pid}}' "$NAME")"
[[ "$OLD_PID" != "$NEW_PID" ]] || fail "broker process PID did not change across restart"
echo "    broker restarted with pid=${NEW_PID}"
printf 'restarted pid %s -> %s\n' "$OLD_PID" "$NEW_PID" > "$GO_MARK"

if wait "$BLOOD_PID"; then
  BLOOD_PID=""
  echo "==> Blood consumer survived broker process restart"
  tail -5 "$BLOOD_LOG" || true
else
  rc=$?
  BLOOD_PID=""
  cat "$BLOOD_LOG" >&2 || true
  fail "Blood live broker-restart test failed (exit ${rc})"
fi

echo "==> Blood broker-process restart test passed (container $NAME)"
