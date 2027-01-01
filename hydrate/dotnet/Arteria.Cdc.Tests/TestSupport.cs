using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Arteria;
using Arteria.Cdc;
using Arteria.Wire;
using ZstdSharp;

namespace Arteria.Cdc.Tests;

public sealed class OrderRow
{
    public long Id { get; set; }
    public string? Status { get; set; }
}

public sealed class FakeBlobStore : ICdcBlobStore
{
    private readonly Dictionary<string, byte[]> _values = new(StringComparer.Ordinal);
    public int GetCalls { get; private set; }
    public int MGetCalls { get; private set; }
    public List<IReadOnlyList<string>> MGetBatches { get; } = new();
    public Exception? ThrowOnGet { get; set; }
    public Exception? ThrowOnMGet { get; set; }

    public void Set(string key, byte[] value) => _values[key] = value;
    public bool Contains(string key) => _values.ContainsKey(key);

    public ValueTask<byte[]?> GetAsync(string key, CancellationToken ct = default)
    {
        GetCalls++;
        if (ThrowOnGet is not null)
        {
            throw ThrowOnGet;
        }
        _values.TryGetValue(key, out var value);
        return ValueTask.FromResult<byte[]?>(value);
    }

    public ValueTask<IReadOnlyList<byte[]?>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken ct = default)
    {
        MGetCalls++;
        MGetBatches.Add(keys.ToArray());
        if (ThrowOnMGet is not null)
        {
            throw ThrowOnMGet;
        }
        var result = new byte[]?[keys.Count];
        for (var i = 0; i < keys.Count; i++)
        {
            _values.TryGetValue(keys[i], out var value);
            result[i] = value;
        }
        return ValueTask.FromResult<IReadOnlyList<byte[]?>>(result);
    }
}

internal sealed class FakeBroker : IArteriaBrokerOps
{
    private readonly object _settleLock = new();
    private readonly List<(Connection? Connection, ulong Tag)> _ackCalls = new();
    private readonly List<(Connection? Connection, ulong Tag, bool Dead, string Reason)> _nackCalls = new();

    public bool Started { get; private set; }
    public List<(string Name, IReadOnlyList<string> Topics, Mode Mode, Retry Retry)> Subscriptions { get; } = new();
    public List<ulong> Acked { get; } = new();
    public List<(ulong Tag, bool Dead, string Reason)> Nacked { get; } = new();
    public Action<Connection, Delivery>? DeliveryCallback { get; private set; }
    public string? ConsumedSubscription { get; private set; }
    public uint ConsumedCredit { get; private set; }
    /// <summary>The connection a legacy/current-connection settlement resolves to in tests.</summary>
    public Connection? CurrentConnection { get; set; }

    public Task StartAsync(CancellationToken ct = default)
    {
        Started = true;
        return Task.CompletedTask;
    }

    public Task DeclareSubscriptionAsync(string name, IReadOnlyList<string> topics, Mode mode, Retry retry, CancellationToken ct = default)
    {
        Subscriptions.Add((name, topics, mode, retry));
        return Task.CompletedTask;
    }

    public Task ConsumeWithConnectionAsync(string subscription, uint credit, Action<Connection, Delivery> onDelivery)
    {
        ConsumedSubscription = subscription;
        ConsumedCredit = credit;
        DeliveryCallback = onDelivery;
        return Task.CompletedTask;
    }

    public Task StopConsumingAsync(string subscription)
    {
        DeliveryCallback = null;
        return Task.CompletedTask;
    }

    public List<IReadOnlyList<ulong>> AckManyCalls { get; } = new();

    public Task AckOnAsync(Connection? connection, ulong tag)
    {
        var target = connection ?? CurrentConnection;
        lock (_settleLock)
        {
            _ackCalls.Add((target, tag));
            Acked.Add(tag);
        }
        return Task.CompletedTask;
    }

    public Task AckManyOnAsync(Connection? connection, IReadOnlyList<ulong> tags)
    {
        var target = connection ?? CurrentConnection;
        lock (_settleLock)
        {
            AckManyCalls.Add(tags.ToArray());
            foreach (var tag in tags)
            {
                _ackCalls.Add((target, tag));
                Acked.Add(tag);
            }
        }
        return Task.CompletedTask;
    }

    public Task NackOnAsync(Connection? connection, ulong tag, bool deadLetter, string reason)
    {
        // Resolution mirrors AckOnAsync so a missing connection cannot silently target another
        // generation, while tests can still assert which connection was used.
        var target = connection ?? CurrentConnection;
        lock (_settleLock)
        {
            _nackCalls.Add((target, tag, deadLetter, reason));
            Nacked.Add((tag, deadLetter, reason));
        }
        return Task.CompletedTask;
    }

    public int AckTotal
    {
        get
        {
            lock (_settleLock)
            {
                return _ackCalls.Count;
            }
        }
    }

    public int AckCount(Connection? connection, ulong tag)
    {
        lock (_settleLock)
        {
            return _ackCalls.Count(c => ReferenceEquals(c.Connection, connection) && c.Tag == tag);
        }
    }

    public void Deliver(Connection connection, Delivery delivery)
    {
        if (DeliveryCallback is null)
        {
            throw new InvalidOperationException("no consumer registered");
        }
        DeliveryCallback(connection, delivery);
    }
}

public static class BloodFixtures
{
    public const string Source = "siscred";
    public const string Table = "orders";

    public static readonly byte[] RecordJson = Encoding.UTF8.GetBytes(
        """{"source":"siscred","table":"orders","op":"u","key":"id=i:42","position":{"kind":"sql_server","lsn":"0000000000000001","seqval":"0000000000000001"},"schema":[{"name":"id","type_name":"int","nullable":false,"primary_key":true,"ordinal":0},{"name":"status","type_name":"nvarchar(32)","nullable":false,"primary_key":false,"ordinal":1}],"before":[{"Int":{"0":42}},{"Text":{"0":"open"}}],"after":[{"Int":{"0":42}},{"Text":{"0":"paid"}}],"ts_ms":1700000000000}""");

    public static (CdcEnvelope Envelope, byte[] Root, byte[][] Chunks) InlineEnvelope(
        string eventId = "00112233445566778899aabbccddeeff",
        byte[]? recordJson = null)
    {
        var raw = recordJson ?? RecordJson;
        var header = new BlobHeaderData(1, 1, 0, (uint)raw.Length, 0, 0, SHA256.HashData(raw));
        using var compressor = new Compressor();
        var compressed = compressor.Wrap(raw).ToArray();
        var blob = header.ToBytes().Concat(compressed).ToArray();
        var env = new CdcEnvelope
        {
            V = 1,
            Source = Source,
            Table = Table,
            Op = CdcOp.Update,
            Key = "id=i:42",
            EventId = eventId,
            Payload = new CdcPayload
            {
                Mode = CdcPayloadMode.Inline,
                Blob = Convert.ToHexString(blob).ToLowerInvariant(),
            },
        };
        return (env, blob, Array.Empty<byte[]>());
    }

    public static (CdcEnvelope Envelope, string RootKey, byte[] Root, byte[][] Chunks) RefEnvelope(
        bool chunked = false,
        int chunkSize = 0,
        string? eventId = null,
        string source = Source,
        string table = Table,
        CdcOp op = CdcOp.Update,
        byte[]? recordJson = null)
    {
        var id = eventId ?? "00112233445566778899aabbccddeeff";
        var raw = recordJson ?? RecordJson;
        var hash = SHA256.HashData(raw);
        using var compressor = new Compressor();
        var compressed = compressor.Wrap(raw).ToArray();
        var key = $"cdc:v1:blob:{source}:{id}";
        if (!chunked)
        {
            var header = new BlobHeaderData(1, 1, 0, (uint)raw.Length, 0, 0, hash);
            var root = header.ToBytes().Concat(compressed).ToArray();
            var env = new CdcEnvelope
            {
                V = 1,
                Source = source,
                Table = table,
                Op = op,
                Key = "id=i:42",
                EventId = id,
                Payload = new CdcPayload
                {
                    Mode = CdcPayloadMode.Ref,
                    Key = key,
                    Sha256 = Convert.ToHexString(hash).ToLowerInvariant(),
                    UncompressedLen = (ulong)raw.Length,
                    CompressedLen = (ulong)compressed.Length,
                    Chunked = false,
                    ChunkCount = 0,
                },
            };
            return (env, key, root, Array.Empty<byte[]>());
        }
        if (chunkSize <= 0)
        {
            chunkSize = Math.Max(1, compressed.Length / 3);
        }
        var chunks = new List<byte[]>();
        for (var offset = 0; offset < compressed.Length; offset += chunkSize)
        {
            chunks.Add(compressed.Skip(offset).Take(Math.Min(chunkSize, compressed.Length - offset)).ToArray());
        }
        var chunkedHeader = new BlobHeaderData(1, 1, 1, (uint)raw.Length, (ushort)chunks.Count, 0, hash);
        var headerBytes = chunkedHeader.ToBytes();
        var chunkEnv = new CdcEnvelope
        {
            V = 1,
            Source = source,
            Table = table,
            Op = op,
            Key = "id=i:42",
            EventId = id,
            Payload = new CdcPayload
            {
                Mode = CdcPayloadMode.Ref,
                Key = key,
                Sha256 = Convert.ToHexString(hash).ToLowerInvariant(),
                UncompressedLen = (ulong)raw.Length,
                CompressedLen = (ulong)compressed.Length,
                Chunked = true,
                ChunkCount = chunks.Count,
            },
        };
        return (chunkEnv, key, headerBytes, chunks.ToArray());
    }

    public static void Store(FakeBlobStore store, CdcEnvelope envelope, string key, byte[] root, byte[][] chunks)
    {
        store.Set(key, root);
        for (var i = 0; i < chunks.Length; i++)
        {
            store.Set($"{key}:{i}", chunks[i]);
        }
    }

    public static Delivery Delivery(byte[] body, ulong tag = 7, string topic = "cdc.siscred.orders") =>
        new(tag, "orders-sub", topic, 0, 1, 1, 1_700_000_000_000,
            Id.OfGuid(Guid.Parse("11111111-2222-3333-4444-555555555555")),
            "id=i:42", Array.Empty<Header>(), body);
}

public sealed record BlobHeaderData(byte Version, byte Codec, byte Flags, uint UncompressedLen, ushort ChunkCount, ushort Reserved, byte[] Sha256)
{
    public byte[] ToBytes()
    {
        var bytes = new byte[45];
        BinaryPrimitives.WriteUInt16BigEndian(bytes.AsSpan(0, 2), 0x4143);
        bytes[2] = Version;
        bytes[3] = Codec;
        bytes[4] = Flags;
        BinaryPrimitives.WriteUInt32BigEndian(bytes.AsSpan(5, 4), UncompressedLen);
        BinaryPrimitives.WriteUInt16BigEndian(bytes.AsSpan(9, 2), ChunkCount);
        BinaryPrimitives.WriteUInt16BigEndian(bytes.AsSpan(11, 2), Reserved);
        Sha256.CopyTo(bytes, 13);
        return bytes;
    }
}
