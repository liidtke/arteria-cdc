# Logging

`arteria-cdc` uses the same logging contract as the Arteria broker (`../arteria/docs/logging.md`):
one structured log record per event on stderr, stable `arteria.cdc.*` event names, canonical
attribute keys and OpenTelemetry severity. Records render as `logfmt` by default or as OTel-shaped
JSON, and can be exported as OTLP/HTTP JSON logs to any compatible collector or agent, including
the Datadog Agent and Elastic APM/Elastic Agent.

Unlike the broker, the CDC engine has no admin API log ring; stderr and optional OTLP export are
the log outputs.

## Quick start

Default configuration (`logfmt` on stderr, export disabled):

```toml
[log]
format = "logfmt"
level = "info"
service_name = "arteria-cdc"
environment = ""
otlp_endpoint = ""
```

Example line:

```text
ts=2026-12-31T13:49:29.69463156Z level=info msg="batch published" arteria.cdc.source.id=siscred arteria.cdc.published=3 arteria.cdc.offloaded=1 arteria.cdc.chunked=0 arteria.cdc.bytes.uncompressed=8192 arteria.cdc.bytes.compressed=2048 arteria.cdc.attempts=1
```

Send logs to a local OpenTelemetry Collector with the debug exporter:

```toml
[log]
otlp_endpoint = "http://127.0.0.1:4318"
service_name = "arteria-cdc"
environment = "dev"
```

```yaml
# collector.yaml
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:4318
processors:
  batch: {}
exporters:
  debug:
    verbosity: detailed
service:
  pipelines:
    logs:
      receivers: [otlp]
      processors: [batch]
      exporters: [debug]
```

```sh
docker run --rm -p 127.0.0.1:4318:4318 \
  -v "$PWD/collector.yaml:/etc/otelcol-contrib/config.yaml" \
  otel/opentelemetry-collector-contrib
```

Start the engine with the config above; records arrive at `POST /v1/logs` as OTLP/HTTP JSON with
`service.name`, `service.version`, `service.instance.id`, `deployment.environment.name` (when set),
`scope.name = "arteria-cdc"`, `severityText`/`severityNumber`, `body`, `event.name` and the event's
attributes.

Or configure through the standard OpenTelemetry environment variables and leave `[log]` at its
defaults:

```sh
export OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=http://127.0.0.1:4318
export OTEL_SERVICE_NAME=arteria-cdc
export OTEL_RESOURCE_ATTRIBUTES=deployment.environment.name=dev
./arteria-cdc run --config arteria-cdc.toml
```

## Record model

Every event has the same fields:

| Field | Meaning |
| --- | --- |
| `timestamp` / `ts` | Wall-clock time when the event is emitted (RFC 3339 in text, Unix nanoseconds in OTLP) |
| `observedTimestamp` | Export time; equal to `timestamp` in this build |
| `level` / `severityText` | Lower-case `debug`, `info`, `warn`, `error` in logfmt; upper-case severity text in JSON/OTLP |
| `severityNumber` | OpenTelemetry severity number: DEBUG 5, INFO 9, WARN 13, ERROR 17 |
| `event` / `event.name` | Stable machine event name (`arteria.cdc.*`), safe to alert and filter on |
| `msg` / `body` | Stable human-readable message |
| attributes | Canonical `arteria.cdc.*`, `server.*` and `error.message` key/value pairs; strings in logfmt/JSON and OTLP `stringValue` |
| `traceId`, `spanId`, `traceFlags` | Optional W3C trace context; omitted when unknown |

`log.level` is the minimum level. Filtered events are not written to stderr or exported.

### Resource and scope

| Resource attribute | Source |
| --- | --- |
| `service.name` | `[log] service_name` (default `arteria-cdc`); `OTEL_SERVICE_NAME` overrides it |
| `service.version` | Engine version (`0.1.0`) |
| `service.instance.id` | Random per-process `arteria-cdc-<16 hex>` |
| `deployment.environment.name` | `[log] environment`, or `OTEL_RESOURCE_ATTRIBUTES` when set; omitted when empty |
| `telemetry.sdk.name` / `.language` | `blood` (OTLP export) |
| `telemetry.sdk.version` | `0.1.0` (OTLP export) |

Scope: `name = "arteria-cdc"`, `version = "0.1.0"`.

### Formats

**logfmt** (default on stderr, one line per event; values quote when they contain spaces, `=`,
quotes, backslashes or non-ASCII):

```text
ts=... level=info msg="engine started" arteria.cdc.command=run arteria.cdc.source.id=siscred arteria.cdc.source.kind=sqlserver
```

**JSON** (`[log] format = "json"`): one OTel-shaped JSON object per line on stderr:

```json
{"timestamp":"2026-12-31T13:49:29Z","observedTimestamp":"2026-12-31T13:49:29Z","severityText":"INFO","severityNumber":9,"body":"batch published","attributes":{"event.name":"arteria.cdc.batch.published","arteria.cdc.source.id":"siscred"},"resource":{"service.name":"arteria-cdc","service.version":"0.1.0","service.instance.id":"arteria-cdc-5b8f57301c422216"},"scope":{"name":"arteria-cdc","version":"0.1.0"}}
```

**OTLP/HTTP JSON** (`otlp_endpoint` set): `POST <endpoint>/v1/logs` with
`Content-Type: application/json` (and `Content-Encoding: gzip` when enabled). The payload is an
OTLP `ExportLogsServiceRequest` with `resourceLogs` → `scopeLogs` (`arteria-cdc`) → `logRecords`.
Each record carries `event.name` and its attributes, plus `traceId`/`spanId`/`flags` when present.

## Event catalog

The catalog is defined in `engine/log.blood` as `EVENT_*` constants and `LOG_EVENTS`.

| Event | Level | Body | Attributes |
| --- | --- | --- | --- |
| `arteria.cdc.engine.started` | info | `engine started` | `arteria.cdc.command`, `arteria.cdc.source.id`, `arteria.cdc.source.kind` |
| `arteria.cdc.engine.stopped` | info/error | `engine stopped` | `arteria.cdc.command`, `arteria.cdc.exit_code` |
| `arteria.cdc.engine.failed` | error | `run failed` / `snapshot failed` / `config check failed` | `arteria.cdc.command`, `arteria.cdc.source.id`, `error.message` |
| `arteria.cdc.config.checked` | info | `config checked` | `arteria.cdc.source.id`, `arteria.cdc.kv.kind` |
| `arteria.cdc.source.opened` | info | `source opened` | `arteria.cdc.source.id`, `arteria.cdc.source.kind` |
| `arteria.cdc.source.validated` | info | `source validated` | `arteria.cdc.source.id`, `arteria.cdc.source.kind` |
| `arteria.cdc.lease.acquired` | info | `lease acquired` | `arteria.cdc.source.id`, `arteria.cdc.lease.ttl_ms` |
| `arteria.cdc.lease.lost` | error | `lease lost` / `lease renewal failed` | `arteria.cdc.source.id`, optional `error.message` |
| `arteria.cdc.lease.released` | info | `lease released` | `arteria.cdc.source.id` |
| `arteria.cdc.poll.failed` | error | `poll failed` | `arteria.cdc.source.id`, `arteria.cdc.source.kind`, `error.message` |
| `arteria.cdc.table.quarantined` | error/warn | `table quarantined` / `skipped records for quarantined tables` | `arteria.cdc.source.id`, `arteria.cdc.table`, `arteria.cdc.table.fault`, `error.message` (or `arteria.cdc.dropped`) |
| `arteria.cdc.batch.published` | info | `batch published` | `arteria.cdc.source.id`, `arteria.cdc.published`, `arteria.cdc.offloaded`, `arteria.cdc.chunked`, `arteria.cdc.bytes.uncompressed`, `arteria.cdc.bytes.compressed`, `arteria.cdc.attempts` |
| `arteria.cdc.checkpoint.committed` | info | `checkpoint committed` | `arteria.cdc.source.id`, `arteria.cdc.records`, plus publish counts when records were published |
| `arteria.cdc.client.retry` | warn | `retrying Arteria publish` | `arteria.cdc.source.id`, `arteria.cdc.attempts`, `arteria.cdc.retry_delay_ms`, `error.message` |
| `arteria.cdc.snapshot.page` | info | `snapshot page` | `arteria.cdc.source.id`, `arteria.cdc.table`, `arteria.cdc.pages`, `arteria.cdc.rows`, `arteria.cdc.rows_total`, `arteria.cdc.done` |
| `arteria.cdc.snapshot.completed` | info | `snapshot completed` | `arteria.cdc.source.id`, `arteria.cdc.table`, `arteria.cdc.pages`, `arteria.cdc.rows_total` |
| `arteria.cdc.rewind.completed` | info | `rewind completed` | `arteria.cdc.source.id`, `arteria.cdc.rewind.mode` |
| `arteria.cdc.rewind.failed` | error | `rewind failed` | `arteria.cdc.source.id`, `error.message` |
| `arteria.cdc.metrics.listening` | info | `metrics listening` | `arteria.cdc.metrics.listen` |
| `arteria.cdc.metrics.failed` | error | `invalid metrics listener` / `metrics listener bind failed` | `arteria.cdc.metrics.listen` or `server.port`, optional `error.message` |
| `arteria.cdc.blobd.listening` | info | `blobd listening` | `server.address`, `server.port`, `arteria.cdc.data_dir` |
| `arteria.cdc.blobd.failed` | error | `blobd server failed` | `server.port` |

CLI result lines on stdout (`ok: arteria-cdc config valid`,
`run source=...`, `snapshot ...`, `rewound source=...`) are preserved for scripts and are separate
from structured stderr/OTLP logs.

## Trace correlation

The engine does not create spans, but structured records can carry W3C trace context when an
event has it (`LogEvent.trace_id`/`span_id`/`trace_flags`) or when a valid process-level
`TRACEPARENT` environment variable is set. JSON and OTLP include `traceId`/`spanId`/`flags`, and
logfmt includes `trace_id`/`span_id`. Datadog and Elastic correlate logs with APM traces from
those OTLP fields automatically.

## Configuration

All keys live in `[log]` in `arteria-cdc.toml`; defaults are listed in
`deploy/arteria-cdc.toml`.

| Key | Default | Meaning |
| --- | --- | --- |
| `format` | `logfmt` | `logfmt` or `json` for stderr |
| `level` | `info` | Minimum level: `debug`, `info`, `warn`, `error` |
| `service_name` | `arteria-cdc` | `service.name` resource attribute; must not be empty |
| `environment` | empty | `deployment.environment.name`; omitted when empty |
| `otlp_endpoint` | empty | OTLP/HTTP JSON base URL; empty disables export. Only `http://` with an IP literal or `localhost` is accepted; logs are posted to `<base>/v1/logs` |
| `otlp_protocol` | `http/json` | Only `http/json` is supported |
| `otlp_timeout_ms` | `5000` | Per-request connect/write/read deadline (100–600000) |
| `otlp_batch` | `256` | Maximum records per export request (1–100000) |
| `otlp_flush_ms` | `1000` | Maximum time a record waits for a batch |
| `otlp_queue` | `2048` | Bounded queue capacity; overflow drops newest records |
| `otlp_shutdown_ms` | `2000` | Flush deadline when the command stops |

Environment variables override file values:

| Environment variable | Effect |
| --- | --- |
| `ARTERIA_CDC_LOG_FORMAT`, `ARTERIA_CDC_LOG_LEVEL` | Override `format` and `level` |
| `OTEL_SERVICE_NAME` | Overrides `service_name` |
| `OTEL_RESOURCE_ATTRIBUTES` | Comma-separated `key=value`; recognized keys are `service.name` and `deployment.environment.name` |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | Logs endpoint, wins over the generic endpoint and `[log] otlp_endpoint` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Generic endpoint when the logs-specific one is unset |
| `OTEL_EXPORTER_OTLP_HEADERS` | Comma-separated `name=value` request headers, values `%XX`-decoded (`+` stays literal). Keep API keys in the environment/collector, never in `arteria-cdc.toml` |
| `OTEL_EXPORTER_OTLP_COMPRESSION` | `gzip` enables request gzip; `none` (default) disables it |
| `TRACEPARENT` | Optional W3C trace context (`00-<trace-id>-<span-id>-<flags>`) attached to records that have no trace context of their own |

Header values are held in `std.Redacted<str>` and never appear in `Show`, logs or error messages.

### Export behavior

- Commands only enqueue a record and print to stderr; a background worker batches and POSTs. A slow
  or down collector never blocks polling, publishing, checkpoints or shuts down a healthy engine.
- Retries: up to 2 retries with 100/200 ms backoff on HTTP `429`, `502`, `503`, `504` and
  transport/timeout errors, bounded by the timeout and shutdown deadline.
- Queue full drops the newest record and counts it; failures print one stderr line per distinct
  error message (never header values).
- On command exit (including `SIGTERM`/`SIGINT` while `run` drains), the logger closes its sink, the
  worker flushes within `otlp_shutdown_ms`, and leftover records are counted as failed.
- **Transport limits:** OTLP/HTTP JSON export speaks cleartext HTTP/1.1 to an IP literal or
  `localhost` only. `https://` endpoints and `http/protobuf` are rejected; route remote or
  TLS-protected intakes through a local collector/agent. A local collector over loopback or a
  private network is the intended deployment.

## Vendor recipes

Both Datadog and Elastic ingest OTLP logs, so no vendor library is required in the engine. Keep
API keys in the collector/agent environment, never in `arteria-cdc.toml`.

### Datadog

**Option A — Datadog Agent OTLP receiver (loopback).** Enable the Agent's OTLP HTTP receiver in
`datadog.yaml` (Agent 7.48+ supports OTLP logs) and start it with `DD_API_KEY` and logs enabled
(`DD_LOGS_ENABLED=true`):

```yaml
otlp_config:
  receiver:
    protocols:
      http:
        endpoint: 127.0.0.1:4318
```

Then point the engine at the Agent:

```toml
[log]
otlp_endpoint = "http://127.0.0.1:4318"
service_name = "arteria-cdc"
environment = "prod"
```

**Option B — OpenTelemetry Collector with the Datadog exporter.** Keep the Collector
receiver/pipeline above and replace the debug exporter:

```yaml
exporters:
  datadog:
    api:
      site: ${env:DD_SITE}
      key: ${env:DD_API_KEY}
service:
  pipelines:
    logs:
      receivers: [otlp]
      processors: [batch]
      exporters: [datadog]
```

Useful Datadog queries: `service:arteria-cdc`, `@event.name:arteria.cdc.batch.published`,
`@event.name:arteria.cdc.poll.failed`, `@arteria.cdc.source.id:siscred`, `@error.message:*`, and
`@trace_id:*` (the timestamp/severity map to Datadog log attributes; trace IDs correlate logs with
APM traces).

### Elastic

**Option A — OpenTelemetry Collector with the Elasticsearch exporter** (works with the standard
Collector or Elastic's EDOT Collector):

```yaml
extensions:
  basicauth/client:
    client_auth:
      username: ${env:ES_USER}
      password: ${env:ES_PASSWORD}
exporters:
  elasticsearch:
    endpoints: ["https://elasticsearch:9200"]
    auth:
      authenticator: basicauth/client
    logs_index: "logs-arteria-cdc"
    mapping:
      mode: ecs
service:
  extensions: [basicauth/client]
  pipelines:
    logs:
      receivers: [otlp]
      processors: [batch]
      exporters: [elasticsearch]
```

Pass `ES_USER`/`ES_PASSWORD` in the Collector environment; the engine posts to
`http://127.0.0.1:4318`. Records land in `logs-arteria-cdc` with ECS mapping so Kibana shows
`service.name`, `log.level`, `event.original`/`message` and trace correlation fields.

**Option B — Elastic APM Server OTLP intake.** If the APM Server (or the Elastic Agent/EDOT
Collector OTLP receiver) exposes `/v1/logs` — usually on port `8200` — point the engine at it and
supply its API key or secret token through the percent-encoded `OTEL_EXPORTER_OTLP_HEADERS`:

```sh
export OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=http://apm-server:8200
export OTEL_EXPORTER_OTLP_HEADERS='Authorization=ApiKey%20<id:api_key>'
./arteria-cdc run --config arteria-cdc.toml
```

(For a secret token use `Authorization=Bearer%20<secret>`.) Check the OTLP intake settings for your
Elastic Stack version; with the APM Server route, logs and traces share the same service and trace
IDs in Kibana Observability.

## Limitations and next steps

- OTLP/HTTP JSON export is cleartext HTTP/1.1 only; TLS and protobuf are not wired here (use a
  local collector/agent for remote intakes).
- Logs are best-effort; there is no on-disk spool in the engine. Durable buffering, sampling and
  routing belong in the collector.
- The engine exports logs only; tracing spans and OTLP metrics are not exported. Prometheus
  `/metrics` remains the metrics endpoint.
