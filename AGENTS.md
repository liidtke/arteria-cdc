# arteria-cdc

CDC engine for Arteria with hybrid inline/KV-offload payloads. Plan and stages: `plan.md`.

- **Blood:** read `../blood/skills/blood/SKILL.md` before touching `.blood` files; toolchain `0.0.28`.
  `blood check` / `blood test` / `blood lint` for the workspace, `blood build arteria.cdc.main.main`.
- **Core invariants (tests in `core/core_tests.blood`):**
  - `core/` is capability-clean (`caps: []`) and socket-free; DB/socket code belongs in adapters.
  - Offloaded blob (`put_if_absent`, including every chunk) is durable before publish.
  - All confirms must be zero-code before checkpoint CAS; checkpoint durable before source ack.
  - Blob keys are per-event `cdc:v1:blob:<source>:<event_id>` (never content-addressed).
  - Canonical key escaping, event-id domain, and blob header layout are versioned contracts.
- **Stage 3 plugins:**
  - Blood traits are strictly pure; live plugins expose linear capability-bearing handles/methods
    with `needs { OdbcSys }` / `needs { MongoSys }`, matching the core `CdcSource` operations.
  - FFI stays confined to `plugins/*/`; C shims use `dlopen`/`dlsym` so builds do not require
    unixODBC/libmongoc.
  - SQL Server pairing must never split a `(3, 4)` update across a batch boundary; retention gaps
    fail closed; capture-instance rotation must be surfaced.
  - MongoDB maps history lost (286) to `RetentionGap`, 16 MiB/BSONObjectTooLarge (10334) to
    `Unsupported`, and keeps canonical keys printable.
- **Stage 4 KV/backup:**
  - `kv/resp.blood` is binary-safe (RESP `Arg.Bytes` for CAS scripts), rotates endpoints after
    connection errors without advancing checkpoints, and uses server-side Lua for CAS/lease.
  - `kv/embedded.blood` keeps raw values at public keys and TTL in `\0exp:` sidecar keys; keep
    expiry writes before value writes so retries see no unexpiring values.
  - `kv/http_s3.blood` SigV4 helpers are pure/deterministic; conditional PUT uses
    `If-None-Match`/`If-Match`; expiry metadata is `x-amz-meta-cdc-expires`.
  - `engine/kv_backend.blood` layers open short-lived stores per operation; `status`/`rewind`
    use the `KvBackend` service so all three KV kinds share code.
  - `engine/backup.blood` is the source of truth for sidecar/rewind command plans; keep
    `deploy/backup-sidecar/README.md` and `docs/cost.md` in sync with code/tests.
  - `engine run`/`snapshot` use the pinned `arteria.client` Git package; do not copy the
    client/wire packages into this repo. Keep lease, KV-before-publish, confirm, checkpoint CAS
    and source-ack ordering through `core.prepare_batch` and `engine/runtime.blood`.
- **Stage 5 hydration adapters:**
  - Generic clients/transports live in `../arteria` (`client/blood`, `client/dotnet` F# + C#);
    no generic Arteria client belongs in `arteria-cdc`.
  - Keep the wire/blob contract identical across `core/`, `hydrate/blood`, and
    `hydrate/dotnet/Arteria.Cdc.Client`: inline = hex header+body, ref = root key (+ `:0..:N-1`
    chunks with header-only root), SHA-256 over uncompressed canonical JSON, 45-byte big-endian
    header.
  - Consumers never delete blobs, never ACK a missing blob or SHA-256 mismatch, and apply the
    pre-hydration filter before any KV call. Metrics/alert counter is `cdc_blob_missing_total`.
  - `hydrate/blood` keeps hydration/state-machine pure and uses the `BlobBackend` service with a
    read-only `RespBlob` layer; `hydrate/dotnet/Arteria.Cdc.Client` hydrates over the generic
    C# `Arteria.Client.CSharp` (no duplicated client code).
  - `Arteria.Cdc.Wolverine` `UseArteriaCdc` registers `MapTable<T>(source, table)` on the
    generic C# transport (`Arteria.Wolverine.CSharp`) for topics `cdc.<source>.<table>`, plugs
    hydration into its `TransformDelivery`/topic type hooks, and preserves
    `RetryInBroker`/dead-letter behavior while `UseArteria` remains plain messaging.
  - Hydration .NET projects reference sibling `../../../arteria` via `ArteriaDir` until the
    generic client packages are published/pinned; run
    `dotnet test hydrate/dotnet/Arteria.Cdc.slnx`. Generic client tests run in
    `../arteria/client/dotnet`.
  - Multi-table / throughput invariants (see `docs/sustained-throughput.md`):
    - SQL `_CT` polls use `ORDER BY __$start_lsn, __$command_id, __$seqval, __$operation` (the
      `_CT` clustered index key order; `(3,4)` pairing and cursor `WHERE` predicates unchanged)
      and cached prepared statements (`blood_cdc_sqlserver_poll_prepared`).
    - `RespKv.cas_many` (and `KvBackend.cas_many`) is still per-key Lua CAS inside bounded
      `MULTI`/`EXEC` (`<=512` ops / `<=4 MiB`); callers use `cas_checkpoint_many_verified`, which
      only treats `false` results as committed if a read-back equals target bytes, and only then
      advances in-memory positions after `confirm_decisions`.
    - Scheduler `Batch.source_rows` counts consumed CT rows (not paired records) so refunds match
      CT-row grants; scheduler refund arithmetic must keep using CT rows.
    - `CodecScratch` / `prepare_batch_with_scratch` must stay byte-identical to
      `prepare_batch` (parity tested); `MongoSource.poll_batch` never recreates a healthy watch
      on Active/Idle cadence changes. In `sqlserver_shim.c` `fetch_cell`, `SQL_C_WCHAR` truncated
      chunks carry 4094 data bytes + 2-byte NUL terminator (never include the terminator).
- **Stage status:** Stages 2-5 implemented (core, SQL Server/MongoDB plugins, Resp/Embedded/S3 KV
  adapters, blobd, engine run/snapshot/status/rewind/cost, backup/rewind planner, generic
  Blood/F#/C# clients in `arteria`, optional CDC hydration adapters including the live Blood
  hydration loop). `arteria.client` + `arteria.wire` are pinned from `arteria` commit `540ae9f`
  (`max_frame` publish frame splitting, sliding-window `publish_window`, borrowed
  `publish_batch_ref`, pipelined `declare_topics`/reconnect replay, `poll_keepalive`,
  generation-bound settlements, `tls.Tls`/`TlsRoots` in client `needs` rows).
  Live local Podman runs verified SQL Server 2022 CDC, MongoDB 8.2 change streams, Kvrocks,
  MinIO/S3 KV, Arteria hydration, field-for-field data fidelity, snapshot→restore→rewind→replay
  including failure variants, multi-node broker failover, live Mongo 286 injection, Blood broker
  restart, live Wolverine and DLQ/redrive, and B0–B5 benchmarks as tracked in
  `docs/testing-readiness-plan.md`.
