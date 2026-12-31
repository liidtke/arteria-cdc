#!/usr/bin/env bash
# Live C# consumer coverage for Wolverine end-to-end delivery and DLQ/retry exhaustion/redrive.
# Brings up the real Arteria broker + Kvrocks from deploy/compose (or reuses an existing stack
# with CDC_IT_USE_EXISTING=1 and matching CDC_IT_PROJECT/ports), runs the gated dotnet tests,
# and tears down what it started.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/deploy/compose/docker-compose.yml"
PROJECT="${CDC_IT_PROJECT:-cdc-wolverine-dlq}"
USE_EXISTING="${CDC_IT_USE_EXISTING:-${CDC_WOLVERINE_USE_EXISTING:-0}}"

# Standalone defaults use unique ports so they do not collide with a running main stack.
export CDC_ARTERIA_PORT="${CDC_ARTERIA_PORT:-35780}"
export CDC_ARTERIA_ADMIN_PORT="${CDC_ARTERIA_ADMIN_PORT:-35781}"
export CDC_KV_PORT="${CDC_KV_PORT:-36666}"
export CDC_MSSQL_PORT="${CDC_MSSQL_PORT:-31433}"
export CDC_MONGO_PORT="${CDC_MONGO_PORT:-37037}"
export CDC_MINIO_PORT="${CDC_MINIO_PORT:-39000}"
export CDC_MINIO_CONSOLE_PORT="${CDC_MINIO_CONSOLE_PORT:-39001}"
export CDC_KV_REPLICA_PORT="${CDC_KV_REPLICA_PORT:-36667}"
export CDC_SQL_METRICS_PORT="${CDC_SQL_METRICS_PORT:-39101}"
export CDC_MONGO_METRICS_PORT="${CDC_MONGO_METRICS_PORT:-39102}"
# Only cached local images are available in the test environment (docker pull is denied).
export CDC_MONGO_IMAGE="${CDC_MONGO_IMAGE:-mongo:8.2.11}"
export CDC_MINIO_IMAGE="${CDC_MINIO_IMAGE:-pgsty/minio:latest}"
export CDC_MC_IMAGE="${CDC_MC_IMAGE:-pgsty/minio:latest}"

TOKEN="${CDC_TOKEN:-secret}"
ADMIN_TOKEN="${CDC_ADMIN_TOKEN:-admin-secret}"
BROKER="127.0.0.1:${CDC_ARTERIA_PORT}"
ADMIN="127.0.0.1:${CDC_ARTERIA_ADMIN_PORT}"
KV="redis://127.0.0.1:${CDC_KV_PORT}"

compose() {
  podman compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

STARTED=0
cleanup() {
  local status=$?
  if [[ "$USE_EXISTING" != "1" && "$STARTED" == "1" && "${CDC_IT_KEEP:-0}" != "1" ]]; then
    compose down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT

command -v dotnet >/dev/null 2>&1 || fail "dotnet is required for the live consumer tests"

if [[ "$USE_EXISTING" != "1" ]]; then
  echo "==> Up real Arteria broker and Kvrocks (project $PROJECT, broker $BROKER, kv $KV)"
  STARTED=1
  compose up -d --wait arteria kvrocks
fi

echo "==> Wait for Arteria admin readiness at $ADMIN"
deadline=$((SECONDS + 30))
while (( SECONDS < deadline )); do
  if curl -fsS "http://${ADMIN}/ready" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
curl -fsS "http://${ADMIN}/ready" >/dev/null 2>&1 || fail "Arteria admin is not ready at $ADMIN"

echo "==> Run live Wolverine and DLQ/redrive C# tests"
(
  cd "$ROOT"
  CDC_LIVE_ARTERIA="$BROKER" \
  CDC_LIVE_KV="$KV" \
  CDC_LIVE_TOKEN="$TOKEN" \
  CDC_LIVE_ADMIN="$ADMIN" \
  CDC_LIVE_ADMIN_TOKEN="$ADMIN_TOKEN" \
  dotnet test hydrate/dotnet/Arteria.Cdc.Tests/Arteria.Cdc.Tests.csproj --nologo \
    --filter "FullyQualifiedName~WolverineLiveIntegrationTests|FullyQualifiedName~DlqLiveIntegrationTests"
)

echo "==> Live Wolverine and DLQ/redrive tests passed"
