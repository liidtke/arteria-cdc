# CDC hydration adapters for .NET

These packages are **optional CDC payload hydration** on top of the generic Arteria .NET clients
in `../../../arteria/client/dotnet`:

- `Arteria.Cdc.Client` — CDC models (`ChangeRecord`, `CdcEnvelope`, `CdcChange<T>`), `CdcHydrator`
  (inline/ref/chunked/batch MGET, zstd, SHA-256, max-size cap), `RedisCdcBlobStore` with
  multi-endpoint rotation, `CdcDeliveryProcessor`, `CdcConsumer`, metrics and missing-blob alerts.
  References the generic C# `Arteria.Client.CSharp`.
- `Arteria.Cdc.Wolverine` — `opts.UseArteriaCdc(...)` configures the generic
  `Arteria.Wolverine.CSharp` transport with CDC hydration through its delivery-transform and
  topic/type hooks. Plain `opts.UseArteria(...)` messaging shares the same transport.
- `Arteria.Cdc.Tests` — NUnit tests with an in-process loopback broker.

## Activation

Reference the generic client from `arteria` plus these hydration adapters:

```csharp
builder.UseWolverine(opts =>
{
    opts.ServiceName = "billing";
    opts.Discovery.IncludeType<OrderHandler>();
    opts.UseArteriaCdc(a =>
    {
        a.SubscriptionName = "billing-order-created";
        a.Client.Connection.Host = "127.0.0.1";
        a.Client.Connection.Port = 5680;
        a.Client.Connection.Token = token;
        a.Client.Nodes.Add("arteria-2:5680");
        a.KvEndpoints.Add("redis://kvr-replica-1:6666");
        a.KvEndpoints.Add("redis://kvr-replica-2:6666");
        a.MapTable<OrderRow>("siscred", "orders"); // topic cdc.siscred.orders
        a.ShouldHydrate = env => env.Table == "orders";
        a.OnAlert = failure => alerts.Publish(failure);
    });
});

public static Task Handle(CdcChange<OrderRow> change, CancellationToken ct)
    => Task.FromResult(change.After);
```

Without Wolverine:

```csharp
await using var client = new ArteriaClient(new ClientOptions
{
    Connection = new ConnectionOptions { Host = "127.0.0.1", Port = 5680, Token = token },
});
var store = new RedisCdcBlobStore(new[] { "redis://kvr-replica-1:6666", "redis://kvr-replica-2:6666" });
var consumer = new CdcConsumer(client, store, new CdcConsumerOptions
{
    SubscriptionName = "billing-order-created",
    ShouldHydrate = env => env.Table == "orders",
    OnAlert = failure => logger.LogError(failure.Exception, "CDC blob {Key}", failure.Key),
});
await consumer.StartAsync(new[] { "cdc.siscred.orders" }, async (change, ct) =>
{
    var row = change.ToChange<OrderRow>().After;
    await Handle(row, ct);
});
```

Settlement rules: handler success -> ACK; pre-hydration filter false -> ACK without KV; transient
KV/handler errors -> retry NACK; missing/corrupt blob or hash mismatch -> increment
`cdc_blob_missing_total`, fire `OnAlert`, never ACK (retry by default, or dead-letter only with
`DeadLetterOnMissingBlob = true`). Blobs are never deleted.

The projects reference the sibling Arteria checkout via `ArteriaDir` (default
`../../../arteria`); override with `-p:ArteriaDir=/path/to/arteria` until generic client packages
are published/pinned.

```sh
dotnet test hydrate/dotnet/Arteria.Cdc.slnx
```
