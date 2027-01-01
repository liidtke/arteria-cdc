using System.Text.Json;
using Arteria.Cdc;
using Arteria.Wire;
using Wolverine;
using Wolverine.Util;

namespace Arteria.Wolverine;

/// <summary>CDC extensions for the C# Arteria Wolverine transport.</summary>
public sealed class ArteriaCdcOptions : ArteriaOptions, IAsyncDisposable
{
    public IList<string> KvEndpoints { get; set; } = new List<string>();
    public TimeSpan KvConnectTimeout { get; set; } = TimeSpan.FromSeconds(5);
    public ICdcBlobStore? BlobStore { get; set; }
    public CdcHydrator? Hydrator { get; set; }
    public Func<CdcEnvelope, bool>? ShouldHydrate { get; set; }
    public Action<CdcBlobFailure>? OnAlert { get; set; }
    public long MaxUncompressedBytes { get; set; } = 268_435_456;
    public bool DeadLetterOnMissingBlob { get; set; }

    private readonly object _hydratorLock = new();
    private ICdcBlobStore? _ownedStore;
    private CdcDeliveryProcessor? _processor;

    internal Dictionary<(string Source, string Table), Type> TableTypes { get; } = new();
    internal Dictionary<string, Type> TopicTypes { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// Maps a CDC source/table to handlers of <c>CdcChange&lt;T&gt;</c>. The default topic is
    /// <c>cdc.&lt;source&gt;.&lt;table&gt;</c>, matching the CDC engine. Several tables may share
    /// one DTO type: all of their topics stay subscribed. Pass <paramref name="subscription"/> to
    /// route a table to a dedicated named subscription (for example a critical tier separate from
    /// bulk tables).
    /// </summary>
    public ArteriaCdcOptions MapTable<T>(
        string source,
        string table,
        string? topic = null,
        string? subscription = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(source);
        ArgumentException.ThrowIfNullOrWhiteSpace(table);
        var topicName = topic ?? $"cdc.{source}.{table}";
        var messageType = typeof(CdcChange<T>);
        TableTypes[(source, table)] = messageType;
        TopicTypes[topicName] = messageType;
        MapTopicToType(topicName, messageType);
        MapTypeToTopic(messageType, topicName);
        if (!string.IsNullOrWhiteSpace(subscription))
        {
            MapTopicToSubscription(topicName, subscription);
        }
        return this;
    }

    /// <summary>
    /// Maps a group of tables sharing one row DTO to the same (optional) named subscription.
    /// This is the sharding helper for 300+ table deployments: create critical and bulk
    /// subscriptions with their own credit/retry settings, then map each tier's tables here.
    /// </summary>
    public ArteriaCdcOptions MapTables<T>(
        string source,
        IEnumerable<string> tables,
        string? subscription = null,
        Action<ArteriaSubscriptionOptions>? configureSubscription = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(source);
        ArgumentNullException.ThrowIfNull(tables);
        if (!string.IsNullOrWhiteSpace(subscription))
        {
            var sub = AddSubscription(subscription);
            configureSubscription?.Invoke(sub);
        }
        else if (configureSubscription is not null)
        {
            throw new ArgumentException(
                "configureSubscription requires a subscription name", nameof(configureSubscription));
        }
        foreach (var table in tables)
        {
            MapTable<T>(source, table, subscription: subscription);
        }
        return this;
    }

    internal Type? ResolveTableType(string source, string table) =>
        TableTypes.TryGetValue((source, table), out var type) ? type : null;

    internal CdcHydrator GetHydrator()
    {
        lock (_hydratorLock)
        {
            if (Hydrator is not null)
            {
                return Hydrator;
            }
            if (BlobStore is null && KvEndpoints.Count == 0)
            {
                throw new InvalidOperationException(
                    "ArteriaCdcOptions requires KvEndpoints, BlobStore, or Hydrator");
            }
            if (BlobStore is null)
            {
                _ownedStore = new RedisCdcBlobStore(KvEndpoints, KvConnectTimeout);
            }
            Hydrator = new CdcHydrator(BlobStore ?? _ownedStore!, new CdcHydratorOptions
            {
                MaxUncompressedBytes = MaxUncompressedBytes,
                ShouldHydrate = ShouldHydrate,
                OnAlert = OnAlert,
                DeadLetterOnMissingBlob = DeadLetterOnMissingBlob,
            });
            return Hydrator;
        }
    }

    internal CdcDeliveryProcessor GetProcessor()
    {
        lock (_hydratorLock)
        {
            if (_processor is not null)
            {
                return _processor;
            }
            _processor = new CdcDeliveryProcessor(GetHydrator(), new CdcConsumerOptions
            {
                DeadLetterOnMissingBlob = DeadLetterOnMissingBlob,
                DeadLetterOnMalformedEnvelope = true,
                MaxConcurrentDeliveries = 1,
            });
            return _processor;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_ownedStore is IAsyncDisposable disposable)
        {
            await disposable.DisposeAsync().ConfigureAwait(false);
        }
        _ownedStore = null;
    }
}

public static class ArteriaCdcExtensions
{
    /// <summary>
    /// Uses the C# Arteria transport with built-in CDC hydration for mapped tables.
    /// Plain Arteria topics remain available on the same transport.
    /// </summary>
    public static ArteriaTransport UseArteriaCdc(this WolverineOptions options, Action<ArteriaCdcOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var transport = options.Transports.GetOrCreate<ArteriaTransport>();
        if (transport.Settings is not ArteriaCdcOptions)
        {
            transport.Settings = new ArteriaCdcOptions();
        }
        var cdc = (ArteriaCdcOptions)transport.Settings;
        configure(cdc);
        cdc.TransformDelivery = delivery => TransformAsync(cdc, delivery);
        options.RouteWith(new ArteriaRoutingConvention(transport));
        return transport;
    }

    private static async Task<Delivery> TransformAsync(ArteriaCdcOptions cdc, Delivery delivery)
    {
        // Broker redrive copies dead letters to `$redrive.<subscription>`, which is not a mapped
        // CDC topic name; hydrate it by source/table from the envelope instead.
        var isRedrive = string.Equals(
            delivery.Topic,
            $"$redrive.{delivery.Subscription}",
            StringComparison.Ordinal);
        if (!cdc.TopicTypes.TryGetValue(delivery.Topic, out var topicType) && !isRedrive)
        {
            return delivery;
        }

        var processor = cdc.GetProcessor();
        var outcome = await processor.ProcessAsync(delivery.Body).ConfigureAwait(false);
        if (outcome.Skipped)
        {
            throw new DeliveryAckException();
        }
        if (outcome.Change is null)
        {
            switch (outcome.Settlement)
            {
                case CdcSettlement.DeadLetter:
                    throw new DeliveryDeadLetterException(outcome.Reason ?? "CDC delivery rejected");
                case CdcSettlement.Retry:
                    throw new DeliveryRetryException(outcome.Reason ?? "CDC delivery retry");
                default:
                    throw new DeliveryAckException();
            }
        }

        var target = cdc.ResolveTableType(outcome.Change.Record.Source, outcome.Change.Record.Table)
            ?? topicType;
        if (target is null)
        {
            throw new DeliveryDeadLetterException(
                $"no CdcChange<T> mapping for {outcome.Change.Record.Source}.{outcome.Change.Record.Table}");
        }
        var headers = delivery.Headers;
        if (topicType is null)
        {
            // The listener cannot infer the message type from the redrive topic name, so carry
            // the mapped CdcChange<T> type in the same header the plain transport reads.
            headers = delivery.Headers
                .Where(h => !string.Equals(h.Key, "type", StringComparison.Ordinal))
                .Append(new Header("type", target.ToMessageTypeName()))
                .ToList();
        }
        var bytes = CdcChangeJson.Serialize(outcome.Change, target);
        return new Delivery(
            delivery.Tag,
            delivery.Subscription,
            delivery.Topic,
            delivery.Partition,
            delivery.Offset,
            delivery.Attempt,
            delivery.TimestampMs,
            delivery.Id,
            delivery.Key,
            headers,
            bytes);
    }
}

internal static class CdcChangeJson
{
    private static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        PropertyNameCaseInsensitive = true,
    };

    public static byte[] Serialize(HydratedChange change, Type messageType)
    {
        _ = messageType;
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
        {
            writer.WriteStartObject();
            writer.WriteString("source", change.Record.Source);
            writer.WriteString("table", change.Record.Table);
            writer.WriteString("op", CdcOps.ToWire(change.Record.Op));
            writer.WriteString("key", change.Record.Key);
            writer.WriteString("eventId", change.Envelope.EventId);
            writer.WriteNumber("tsMs", change.Record.TsMs);
            WriteRow(writer, "before", change.Record, false);
            WriteRow(writer, "after", change.Record, true);
            writer.WriteEndObject();
        }
        return stream.ToArray();
    }

    private static void WriteRow(Utf8JsonWriter writer, string name, ChangeRecord record, bool after)
    {
        writer.WritePropertyName(name);
        var values = after ? record.After : record.Before;
        if (values is null)
        {
            writer.WriteNullValue();
            return;
        }
        JsonSerializer.Serialize(writer, record.Row(after), Options);
    }
}
