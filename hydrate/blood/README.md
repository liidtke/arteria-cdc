# `arteria.cdc.hydrate` (Blood)

Consumer hydration for CDC envelopes in Blood. The library never touches KV for `inline`
payloads, applies an optional pre-hydration filter **before** any KV call, reads `ref` blobs from
a read-only `BlobBackend` (Kvrocks/Redis replica), verifies the 45-byte blob header, maximum
uncompressed size and SHA-256 digests, decompresses zstd, and decodes `ChangeRecord`.

## API

```blood
// Read-only Kvrocks layer over pkg/redis; rotates across endpoints and retries once on a
// fresh connection after transient transport/timeout/server errors (never auth/protocol).
provide { RespBlob(parse_urls("redis://kvr-replica-1:6666,redis://kvr-replica-2:6666")) } {
    // max_uncompressed = 256 MiB, dead_letter_on_missing = false,
    // max_chunk_count = DEFAULT_MAX_CHUNK_COUNT (4096), on_alert = .None
    let consumer = CdcConsumer.new()
    let outcome = consumer.consume(
        delivery_body_json,
        fn(env) => env.table == "orders",       // no KV call when false -> SkippedAck
        fn(record) => handle(record),            // HandlerOutcome.Ok | Retry(reason) | DeadLetter(reason)
    )
    let missing = consumer.blob_missing_total() // cdc_blob_missing_total equivalent
}

// Optional missing/hash-mismatch alert hook (also settable via `consumer.set_alert(fn)`):
let alerting = CdcConsumer.new(
    arteria.cdc.DEFAULT_MAX_UNCOMPRESSED,
    false,
    DEFAULT_MAX_CHUNK_COUNT,
    .Some(fn(failure) => alert(failure.kind, failure.key, failure.message)),
)
```

- `hydrate_inline(envelope, max_uncompressed)` / `hydrate_envelope(envelope, max_uncompressed)`
  decode one record. `hydrate_batch(envelopes, max_uncompressed)` coalesces all ref roots and
  chunk keys into one `MGET`; inline envelopes require no KV call. `hydrate_envelope_with(env,
  max_uncompressed, max_chunk_count)` / `hydrate_batch_with(envelopes, max_uncompressed,
  max_chunk_count)` take an explicit chunk-count cap. Ref metadata is validated **before** keys
  are allocated or KV is called: `uncompressed_len > max_uncompressed` and `chunk_count >
  max_chunk_count` return `TooLarge`; chunked `chunk_count == 0` or `chunk_count > compressed_len`
  (or non-chunked `chunk_count != 0`) return `ChunkMismatch`. `CdcConsumer.new(..., max_chunk_count)`
  defaults to `DEFAULT_MAX_CHUNK_COUNT = 4096`.
- `CdcConsumer.consume_batch` applies the same filtering/classification per delivery in order,
  and `CdcConsumer.run_batch` drains available deliveries in bounded batches with one coalesced
  `MGET` per round. `prepare_batch` / `resolve_prepared` / `record_outcome` expose the same
  two-phase flow (`hydrate` batch, then handle/settle each item) for custom live loops.
- `ConsumerOutcome`: `Ack`, `SkippedAck`, `Retry(reason)`, or `DeadLetter(reason)`. Missing blobs
  and SHA-256 mismatches are **never ACKed**; default is `Retry` (transient KV failures are also
  `Retry`). Set `dead_letter_on_missing = true` only for an explicit dead-letter policy.
- Observability: `CdcConsumer.blob_missing_total()` is the per-consumer
  `cdc_blob_missing_total`-equivalent counter. It increments **only** for `BlobMissing` (missing
  root or chunk) and `HashMismatch` (SHA-256 verification failure), never for generic `Kv` errors
  or malformed envelopes. The optional `on_alert: Option<fn(BlobFailure) -> ()>` hook (constructor
  or `set_alert`/`clear_alert`) fires once per counted failure with `BlobFailureKind.Missing` or
  `.HashMismatch`, the key (empty for hash mismatch), and a message.
- `RespBlob` only issues `GET`/`MGET` and should point at a Kvrocks replica with a read-only ACL
  for `cdc:v1:blob:*`. On a transient Redis I/O, timeout, closed-socket, or server transient error
  (`LOADING`, `TRYAGAIN`, `CLUSTERDOWN`, `BUSY`) it closes and rotates the connection, reconnects,
  and retries the idempotent GET/MGET once; protocol/auth/config errors are not retried.
- Live settlement: `CdcConsumer.settle_delivery_status` returns `Settlement.Settled(outcome)` or
  `Settlement.Deferred { outcome, reason }`. A transient ACK/NACK write failure is deferred (the
  client drops the connection, `next_delivery` reconnects, and the broker redelivers the unacked
  delivery); fatal `Config`/`Protocol` (and non-transient broker) errors still propagate.
  `settle_delivery` keeps returning `ConsumerOutcome` for compatibility, while `run`/`run_batch`
  only count settled deliveries. `run_batch` hydrates a batch with one MGET, then invokes the
  handler and settles each item in order; a retryable settlement failure stops settling the rest
  of that batch so unacked items redeliver.

## Wiring to the generic Blood client

Generic broker protocol/connection/client code lives in `../arteria/client/blood`
(`arteria.client`). This package is the optional CDC hydration adapter: it parses CDC envelopes,
hydrates inline/ref payloads from Kvrocks, verifies the blob contract, and returns an
ACK/retry/dead-letter decision. The app references both `arteria.client` and this package; the
thin live Ack/Nack loop wraps `arteria.client.Client.next_delivery`, passes `delivery.body` to
`CdcConsumer.consume`, and settles the tag according to the outcome (`Ack`/`SkippedAck` ->
`ack`, `Retry` -> `nack(delay = false)`, `DeadLetter` -> `nack(dead = true)`). That adapter lands
when `arteria.client` is pinned in `package.lock`; see the root README caveat.

## Tests

```sh
blood test hydrate/blood
```

Covers inline decode (zero KV calls), pre-hydration skip, ref and chunked ref hydration (chunked
uses one `MGET` including root), batch `MGET` coalescing, max-size limit, invalid/oversized
chunked envelope rejection with zero KV calls, missing blob retry/dead policy, hash mismatch
classification, `blob_missing_total`/alert hook behavior, Redis/settlement error classification,
malformed envelope dead-letter, and handler outcomes.

Live tests are gated by `ARTERIA_TEST` (broker `host:port`), `ARTERIA_TEST_TOKEN` (default
`secret`) and `ARTERIA_TEST_KV` (Kvrocks URL such as `redis://127.0.0.1:6666`); the test broker
token must allow publish/consume `cdc.*` and declarations. Replay tests use the broker admin API
via `ARTERIA_TEST_ADMIN` (default `127.0.0.1:15681`) and `ARTERIA_TEST_ADMIN_TOKEN` (default
`admin-secret`), so the broker must expose an admin token with `/api/*` access. They cover inline
delivery, chunked ref hydration through real `RespBlob` with blobs retained after ACK,
missing/corrupt blob and missing-chunk NACK/retry until repaired, unreachable-KV retry, `run_batch`
multi-ref hydration, redelivery of an unACKed in-flight delivery after consumer connection loss,
and admin subscription replay (`POST /api/subscriptions/<urlencoded>/replay?earliest=true`) with
`min_age_ms` metadata retention, second hydration from Kvrocks, and test-only blob cleanup.
