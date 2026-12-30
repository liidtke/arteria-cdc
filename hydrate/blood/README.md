# `arteria.cdc.hydrate` (Blood)

Consumer hydration for CDC envelopes in Blood. The library never touches KV for `inline`
payloads, applies an optional pre-hydration filter **before** any KV call, reads `ref` blobs from
a read-only `BlobBackend` (Kvrocks/Redis replica), verifies the 45-byte blob header, maximum
uncompressed size and SHA-256 digests, decompresses zstd, and decodes `ChangeRecord`.

## API

```blood
// Read-only Kvrocks layer over pkg/redis; rotates across endpoints on failure.
provide { RespBlob(parse_urls("redis://kvr-replica-1:6666,redis://kvr-replica-2:6666")) } {
    let consumer = CdcConsumer.new() // max_uncompressed = 256 MiB, dead_letter_on_missing = false
    let outcome = consumer.consume(
        delivery_body_json,
        fn(env) => env.table == "orders",       // no KV call when false -> SkippedAck
        fn(record) => handle(record),            // HandlerOutcome.Ok | Retry(reason) | DeadLetter(reason)
    )
}
```

- `hydrate_inline(envelope, max_uncompressed)` / `hydrate_envelope(envelope, max_uncompressed)`
  decode one record. `hydrate_batch(envelopes, max_uncompressed)` coalesces all ref roots and
  chunk keys into one `MGET`; inline envelopes require no KV call.
- `ConsumerOutcome`: `Ack`, `SkippedAck`, `Retry(reason)`, or `DeadLetter(reason)`. Missing blobs
  and SHA-256 mismatches are **never ACKed**; default is `Retry` (transient KV failures are also
  `Retry`). Set `dead_letter_on_missing = true` only for an explicit dead-letter policy.
- `RespBlob` only issues `GET`/`MGET` and should point at a Kvrocks replica with a read-only ACL
  for `cdc:v1:blob:*`.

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
uses one `MGET` including root), batch `MGET` coalescing, max-size limit, missing blob retry/dead
policy, hash mismatch classification, malformed envelope dead-letter, and handler outcomes.
