using System.Text.Json;
using Arteria.Cdc;
using Arteria.Wire;
using Wolverine;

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

    internal Dictionary<(string Source, string Table), Type> TableTypes { get; } = new();
    internal Dictionary<string, Type> TopicTypes { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// Maps a CDC source/table to handlers of <c>CdcChange&lt;T&gt;</c>. The default topic is
    /// <c>cdc.&lt;source&gt;.&lt;table&gt;</c>, matching the CDC engine.
    /// </summary>
    public ArteriaCdcOptions MapTable<T>(string source, string table, string? topic = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(source);
        ArgumentException.ThrowIfNullOrWhiteSpace(table);
        var topicName = topic ?? $"cdc.{source}.{table}";
        var messageType = typeof(CdcChange<T>);
        TableTypes[(source, table)] = messageType;
        TopicTypes[topicName] = messageType;
        MapTopicToType(topicName, messageType);
        MapTypeToTopic(messageType, topicName);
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
        if (!cdc.TopicTypes.TryGetValue(delivery.Topic, out var topicType))
        {
            return delivery;
        }

        var processor = new CdcDeliveryProcessor(cdc.GetHydrator(), new CdcConsumerOptions
        {
            DeadLetterOnMissingBlob = cdc.DeadLetterOnMissingBlob,
            DeadLetterOnMalformedEnvelope = true,
        });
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
            delivery.Headers,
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
        var rowType = messageType.IsGenericType && messageType.GetGenericTypeDefinition() == typeof(CdcChange<>)
            ? messageType.GetGenericArguments()[0]
            : messageType;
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
            WriteRow(writer, "before", change.Record, false, rowType);
            WriteRow(writer, "after", change.Record, true, rowType);
            writer.WriteEndObject();
        }
        return stream.ToArray();
    }

    private static void WriteRow(Utf8JsonWriter writer, string name, ChangeRecord record, bool after, Type rowType)
    {
        writer.WritePropertyName(name);
        var values = after ? record.After : record.Before;
        if (values is null)
        {
            writer.WriteNullValue();
            return;
        }
        var rowJson = JsonSerializer.Serialize(record.Row(after), Options);
        var typed = JsonSerializer.Deserialize(rowJson, rowType, Options);
        JsonSerializer.Serialize(writer, typed, rowType, Options);
    }
}
