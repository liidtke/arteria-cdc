using System.Buffers.Binary;
using System.Diagnostics.Metrics;
using System.Security.Cryptography;
using System.Text;
using ZstdSharp;

namespace Arteria.Cdc;

public sealed class CdcHydratorOptions
{
    public long MaxUncompressedBytes { get; set; } = 268_435_456;
    /// <summary>Maximum chunk count accepted on a chunked ref envelope before KV keys are built.</summary>
    public int MaxChunkCount { get; set; } = ushort.MaxValue;
    public Func<CdcEnvelope, bool>? ShouldHydrate { get; set; }
    public Action<CdcBlobFailure>? OnAlert { get; set; }
    public bool DeadLetterOnMissingBlob { get; set; }
}

public enum CdcBlobFailureKind
{
    Missing,
    HashMismatch,
}

public sealed record CdcBlobFailure(
    CdcBlobFailureKind Kind,
    string Key,
    CdcEnvelope? Envelope,
    string Message,
    Exception Exception);

/// <summary>Per-envelope outcome from <see cref="CdcHydrator.HydrateBatchResultsAsync"/>.</summary>
public sealed record CdcHydrationResult
{
    public HydratedChange? Change { get; init; }
    public Exception? Error { get; init; }
    /// <summary>True when the pre-hydration filter skipped this envelope.</summary>
    public bool Skipped { get; init; }
    public bool Succeeded => Change is not null && Error is null;
}

public static class CdcMetrics
{
    private static long _blobMissingTotal;

    public static readonly Meter Meter = new("Arteria.Cdc", "1.0.0");
    public static readonly Counter<long> BlobMissingCounter =
        Meter.CreateCounter<long>("cdc_blob_missing_total", "count",
            "CDC blobs or chunks missing from KV, or failing SHA-256 verification");

    public static long BlobMissingTotal => Interlocked.Read(ref _blobMissingTotal);

    public static void RecordBlobMissing()
    {
        Interlocked.Increment(ref _blobMissingTotal);
        BlobMissingCounter.Add(1);
    }
}

public sealed class CdcHydrator
{
    private const ushort BlobMagic = 0x4143;
    private const byte BlobVersion = 1;
    private const byte CodecNone = 0;
    private const byte CodecZstd = 1;
    private const byte FlagChunked = 1;
    private const int BlobHeaderLen = 45;
    private static readonly DecompressorPool Decompressors = new(64);

    private readonly ICdcBlobStore _store;
    private readonly CdcHydratorOptions _options;

    public CdcHydrator(ICdcBlobStore store, CdcHydratorOptions? options = null)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _options = options ?? new CdcHydratorOptions();
    }

    public CdcEnvelope ParseEnvelope(byte[] body) => CdcJson.ParseEnvelope(body);
    public CdcEnvelope ParseEnvelope(string json) => CdcJson.ParseEnvelope(json);

    public bool ShouldHydrate(CdcEnvelope envelope) =>
        _options.ShouldHydrate?.Invoke(envelope) ?? true;

    public async ValueTask<HydratedChange> HydrateAsync(CdcEnvelope envelope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!ShouldHydrate(envelope))
        {
            throw new InvalidOperationException("envelope was filtered out; call ShouldHydrate before HydrateAsync");
        }

        if (envelope.Payload.Mode == CdcPayloadMode.Inline)
        {
            var bytes = DecodeHex(envelope.Payload.Blob, "payload.blob");
            return DecodeFinal(envelope, bytes, null);
        }

        ValidateRefPayload(envelope);
        var key = envelope.Payload.Key ?? throw new CdcFormatException("ref payload has no key");
        if (envelope.Payload.Chunked)
        {
            var count = envelope.Payload.ChunkCount;
            var keys = new string[1 + count];
            keys[0] = key;
            for (var i = 0; i < count; i++)
            {
                keys[i + 1] = $"{key}:{i}";
            }
            var fetched = await FetchManyAsync(keys, ct).ConfigureAwait(false);
            if (fetched[0] is null)
            {
                throw Missing(envelope, key);
            }
            var chunks = new byte[count][];
            for (var i = 0; i < count; i++)
            {
                var chunk = fetched[i + 1] ?? throw Missing(envelope, $"{key}:{i}");
                chunks[i] = chunk;
            }
            return DecodeFinal(envelope, fetched[0]!, chunks);
        }

        var root = await FetchAsync(key, ct).ConfigureAwait(false);
        if (root is null)
        {
            throw Missing(envelope, key);
        }
        return DecodeFinal(envelope, root, null);
    }

    /// <summary>
    /// Hydrates a set of envelopes with at most one KV MGET round-trip for all referenced blobs
    /// and chunks. Inline envelopes perform no KV calls. Results preserve input order.
    /// </summary>
    public async ValueTask<IReadOnlyList<HydratedChange>> HydrateBatchAsync(
        IReadOnlyList<CdcEnvelope> envelopes, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var keys = new List<string>();
        var plans = new BatchPlan?[envelopes.Count];
        var hydrate = new bool[envelopes.Count];

        for (var i = 0; i < envelopes.Count; i++)
        {
            var env = envelopes[i];
            hydrate[i] = ShouldHydrate(env);
            if (!hydrate[i])
            {
                plans[i] = new BatchPlan(null, -1, Array.Empty<int>());
                continue;
            }
            if (env.Payload.Mode == CdcPayloadMode.Inline)
            {
                plans[i] = new BatchPlan(null, -1, Array.Empty<int>());
                continue;
            }
            ValidateRefPayload(env);
            var key = env.Payload.Key ?? throw new CdcFormatException("ref payload has no key");
            if (env.Payload.Chunked)
            {
                var count = env.Payload.ChunkCount;
                var rootAt = keys.Count;
                keys.Add(key);
                var chunkAt = keys.Count;
                for (var c = 0; c < count; c++)
                {
                    keys.Add($"{key}:{c}");
                }
                plans[i] = new BatchPlan(key, rootAt, Enumerable.Range(chunkAt, count).ToArray());
            }
            else
            {
                var at = keys.Count;
                keys.Add(key);
                plans[i] = new BatchPlan(key, at, Array.Empty<int>());
            }
        }

        IReadOnlyList<byte[]?> values = keys.Count == 0
            ? Array.Empty<byte[]?>()
            : await FetchManyAsync(keys, ct).ConfigureAwait(false);
        if (values.Count != keys.Count)
        {
            throw new CdcTransientException($"KV MGET returned {values.Count} values for {keys.Count} keys");
        }

        var results = new List<HydratedChange>(envelopes.Count);
        for (var i = 0; i < envelopes.Count; i++)
        {
            if (!hydrate[i])
            {
                continue;
            }
            var plan = plans[i]!;
            if (envelopes[i].Payload.Mode != CdcPayloadMode.Inline && plan.RootAt < 0)
            {
                continue;
            }
            results.Add(DecodePlanned(envelopes[i], plan, values));
        }
        return results;
    }

    /// <summary>
    /// Hydrates a set of envelopes with at most one KV MGET round-trip and returns one result per
    /// input envelope (including filtered-out entries marked <see cref="CdcHydrationResult.Skipped"/>).
    /// Missing blobs, hash mismatches, and malformed blob payloads fail only their own item, so the
    /// rest of the batch still hydrates.
    /// </summary>
    public async ValueTask<IReadOnlyList<CdcHydrationResult>> HydrateBatchResultsAsync(
        IReadOnlyList<CdcEnvelope> envelopes, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var keys = new List<string>();
        var plans = new BatchPlan?[envelopes.Count];
        var hydrate = new bool[envelopes.Count];
        var results = new CdcHydrationResult?[envelopes.Count];

        for (var i = 0; i < envelopes.Count; i++)
        {
            var env = envelopes[i];
            hydrate[i] = ShouldHydrate(env);
            if (!hydrate[i])
            {
                plans[i] = new BatchPlan(null, -1, Array.Empty<int>());
                results[i] = new CdcHydrationResult { Skipped = true };
                continue;
            }
            try
            {
                if (env.Payload.Mode == CdcPayloadMode.Inline)
                {
                    plans[i] = new BatchPlan(null, -1, Array.Empty<int>());
                    continue;
                }
                ValidateRefPayload(env);
                var key = env.Payload.Key ?? throw new CdcFormatException("ref payload has no key");
                if (env.Payload.Chunked)
                {
                    var count = env.Payload.ChunkCount;
                    var rootAt = keys.Count;
                    keys.Add(key);
                    var chunkAt = keys.Count;
                    for (var c = 0; c < count; c++)
                    {
                        keys.Add($"{key}:{c}");
                    }
                    plans[i] = new BatchPlan(key, rootAt, Enumerable.Range(chunkAt, count).ToArray());
                }
                else
                {
                    var at = keys.Count;
                    keys.Add(key);
                    plans[i] = new BatchPlan(key, at, Array.Empty<int>());
                }
            }
            catch (CdcFormatException e)
            {
                hydrate[i] = false;
                results[i] = new CdcHydrationResult { Error = e };
            }
        }

        IReadOnlyList<byte[]?> values = keys.Count == 0
            ? Array.Empty<byte[]?>()
            : await FetchManyAsync(keys, ct).ConfigureAwait(false);
        if (values.Count != keys.Count)
        {
            throw new CdcTransientException($"KV MGET returned {values.Count} values for {keys.Count} keys");
        }

        for (var i = 0; i < envelopes.Count; i++)
        {
            if (results[i] is not null || !hydrate[i])
            {
                continue;
            }
            try
            {
                var change = DecodePlanned(envelopes[i], plans[i]!, values);
                results[i] = new CdcHydrationResult { Change = change };
            }
            catch (Exception e) when (e is CdcBlobMissingException or CdcHashMismatchException or CdcFormatException)
            {
                results[i] = new CdcHydrationResult { Error = e };
            }
        }
        return results.Select(r => r!).ToList();
    }

    private HydratedChange DecodePlanned(
        CdcEnvelope env, BatchPlan plan, IReadOnlyList<byte[]?> values)
    {
        if (env.Payload.Mode == CdcPayloadMode.Inline)
        {
            var bytes = DecodeHex(env.Payload.Blob, "payload.blob");
            return DecodeFinal(env, bytes, null);
        }
        var root = values[plan.RootAt] ?? throw Missing(env, plan.Key!);
        byte[][]? chunks = null;
        if (plan.Chunks.Length > 0)
        {
            chunks = new byte[plan.Chunks.Length][];
            for (var c = 0; c < chunks.Length; c++)
            {
                chunks[c] = values[plan.Chunks[c]] ?? throw Missing(env, $"{plan.Key}:{c}");
            }
        }
        return DecodeFinal(env, root, chunks);
    }

    /// <summary>Hydrates all envelopes that pass the pre-hydration filter.</summary>
    public ValueTask<IReadOnlyList<HydratedChange>> HydrateAsync(
        IReadOnlyList<CdcEnvelope> envelopes, CancellationToken ct = default) =>
        HydrateBatchAsync(envelopes, ct);

    private void ValidateRefPayload(CdcEnvelope envelope)
    {
        if (envelope.Payload.UncompressedLen > (ulong)Math.Max(0, _options.MaxUncompressedBytes))
        {
            throw new CdcFormatException($"payload exceeds max uncompressed size ({_options.MaxUncompressedBytes})");
        }
        if (!envelope.Payload.Chunked)
        {
            return;
        }
        var count = envelope.Payload.ChunkCount;
        if (count <= 0)
        {
            throw new CdcFormatException("chunked ref payload has zero chunks");
        }
        if (count > _options.MaxChunkCount)
        {
            throw new CdcFormatException(
                $"chunked payload has {count} chunks, exceeding max chunk count ({_options.MaxChunkCount})");
        }
    }

    private async ValueTask<byte[]?> FetchAsync(string key, CancellationToken ct)
    {
        try
        {
            return await _store.GetAsync(key, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (CdcBlobMissingException)
        {
            throw;
        }
        catch (CdcTransientException)
        {
            throw;
        }
        catch (Exception e)
        {
            throw new CdcTransientException($"KV GET failed for '{key}': {e.Message}", e);
        }
    }

    private async ValueTask<IReadOnlyList<byte[]?>> FetchManyAsync(IReadOnlyList<string> keys, CancellationToken ct)
    {
        try
        {
            return await _store.GetManyAsync(keys, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (CdcBlobMissingException)
        {
            throw;
        }
        catch (CdcTransientException)
        {
            throw;
        }
        catch (Exception e)
        {
            throw new CdcTransientException($"KV MGET failed: {e.Message}", e);
        }
    }

    private CdcBlobMissingException Missing(CdcEnvelope envelope, string key)
    {
        var e = new CdcBlobMissingException(key);
        CdcMetrics.RecordBlobMissing();
        NotifyAlert(new CdcBlobFailure(
            CdcBlobFailureKind.Missing, key, envelope, e.Message, e));
        return e;
    }

    private void NotifyAlert(CdcBlobFailure failure)
    {
        try
        {
            _options.OnAlert?.Invoke(failure);
        }
        catch
        {
            // Alert hooks are best-effort observability; they must never mask the blob failure
            // or prevent the missing/corrupt metric increment above.
        }
    }

    private HydratedChange DecodeFinal(CdcEnvelope envelope, byte[] root, byte[][]? chunks)
    {
        var header = ParseHeader(root);
        var key = envelope.Payload.Key ?? "";

        if (envelope.Payload.Mode == CdcPayloadMode.Inline)
        {
            if (header.Chunked)
            {
                throw new CdcFormatException("inline envelope contains a chunked blob");
            }
            if (header.UncompressedLen > _options.MaxUncompressedBytes)
            {
                throw new CdcFormatException($"inline payload exceeds max uncompressed size ({_options.MaxUncompressedBytes})");
            }
            if (root.Length <= BlobHeaderLen)
            {
                throw new CdcFormatException("inline blob has no compressed body");
            }
            return DecodeBody(envelope, header, root.AsSpan(BlobHeaderLen), null);
        }

        if (header.Chunked != envelope.Payload.Chunked)
        {
            throw new CdcFormatException("blob header chunked flag does not match envelope");
        }
        if (header.ChunkCount != envelope.Payload.ChunkCount)
        {
            throw new CdcFormatException("blob header chunk count does not match envelope");
        }
        if (header.UncompressedLen > _options.MaxUncompressedBytes
            || envelope.Payload.UncompressedLen > (ulong)_options.MaxUncompressedBytes)
        {
            throw new CdcFormatException($"payload exceeds max uncompressed size ({_options.MaxUncompressedBytes})");
        }
        if (envelope.Payload.UncompressedLen != header.UncompressedLen)
        {
            throw new CdcFormatException("envelope uncompressed_len does not match blob header");
        }

        if (!header.Chunked)
        {
            if (root.Length <= BlobHeaderLen)
            {
                throw new CdcFormatException("ref blob has no compressed body");
            }
            if ((ulong)(root.Length - BlobHeaderLen) != envelope.Payload.CompressedLen)
            {
                throw new CdcFormatException("envelope compressed_len does not match ref blob body");
            }
            return DecodeBody(envelope, header, root.AsSpan(BlobHeaderLen), envelope.Payload.Sha256);
        }

        if (root.Length != BlobHeaderLen)
        {
            throw new CdcFormatException("chunked root blob must contain only the 45-byte header");
        }
        if (chunks is null || chunks.Length != header.ChunkCount)
        {
            throw new CdcFormatException("chunked blob is missing chunks");
        }
        var total = chunks.Sum(c => (long)c.Length);
        if ((ulong)total != envelope.Payload.CompressedLen)
        {
            throw new CdcFormatException("envelope compressed_len does not match chunk total");
        }
        var joined = new byte[total];
        var at = 0;
        foreach (var chunk in chunks)
        {
            Buffer.BlockCopy(chunk, 0, joined, at, chunk.Length);
            at += chunk.Length;
        }
        return DecodeBody(envelope, header, joined, envelope.Payload.Sha256);
    }

    private HydratedChange DecodeBody(
        CdcEnvelope envelope, BlobHeader header, ReadOnlySpan<byte> compressed, string? expectedSha256)
    {
        byte[] raw;
        if (header.Codec == CodecNone)
        {
            if (compressed.Length != header.UncompressedLen)
            {
                throw new CdcFormatException("uncompressed blob body length does not match header");
            }
            raw = compressed.ToArray();
        }
        else if (header.Codec == CodecZstd)
        {
            var expected = checked((int)header.UncompressedLen);
            var decompressor = Decompressors.Rent();
            try
            {
                var unwrapped = decompressor.Unwrap(compressed, expected);
                raw = unwrapped.ToArray();
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                throw new CdcFormatException($"zstd decompression failed: {e.Message}", e);
            }
            finally
            {
                Decompressors.Return(decompressor);
            }
            if (raw.Length != expected)
            {
                throw new CdcFormatException(
                    $"decompressed length {raw.Length} does not match header length {expected}");
            }
        }
        else
        {
            throw new CdcFormatException($"unsupported blob codec {header.Codec}");
        }

        var actual = SHA256.HashData(raw);
        if (!CryptographicOperations.FixedTimeEquals(actual, header.Sha256))
        {
            var e = new CdcHashMismatchException(
                $"blob header SHA-256 mismatch for '{envelope.Payload.Key ?? envelope.EventId}'",
                envelope.Payload.Key);
            RecordHashMismatch(envelope, e.Message, e);
            throw e;
        }
        if (expectedSha256 is not null)
        {
            byte[] expected;
            try
            {
                expected = DecodeHex(expectedSha256, "payload.sha256");
            }
            catch (CdcFormatException e)
            {
                throw new CdcFormatException($"invalid payload.sha256: {e.Message}", e);
            }
            if (expected.Length != 32 || !CryptographicOperations.FixedTimeEquals(actual, expected))
            {
                var e = new CdcHashMismatchException(
                    $"envelope SHA-256 mismatch for '{envelope.Payload.Key ?? envelope.EventId}'",
                    envelope.Payload.Key);
                RecordHashMismatch(envelope, e.Message, e);
                throw e;
            }
        }

        var record = CdcJson.ParseRecord(raw);
        return new HydratedChange
        {
            Envelope = envelope,
            Record = record,
            Utf8Json = raw,
        };
    }

    private void RecordHashMismatch(CdcEnvelope envelope, string message, Exception exception)
    {
        var key = envelope.Payload.Key ?? envelope.EventId;
        CdcMetrics.RecordBlobMissing();
        NotifyAlert(new CdcBlobFailure(
            CdcBlobFailureKind.HashMismatch, key, envelope, message, exception));
    }

    private static byte[] DecodeHex(string? text, string field)
    {
        if (text is null || text.Length % 2 != 0)
        {
            throw new CdcFormatException($"invalid hex in {field}");
        }
        try
        {
            return Convert.FromHexString(text);
        }
        catch (FormatException e)
        {
            throw new CdcFormatException($"invalid hex in {field}", e);
        }
    }

    private static BlobHeader ParseHeader(byte[] bytes)
    {
        if (bytes.Length < BlobHeaderLen)
        {
            throw new CdcFormatException("blob is shorter than the 45-byte header");
        }
        var span = bytes.AsSpan();
        var magic = BinaryPrimitives.ReadUInt16BigEndian(span);
        if (magic != BlobMagic)
        {
            throw new CdcFormatException("bad blob magic");
        }
        var version = span[2];
        if (version != BlobVersion)
        {
            throw new CdcFormatException($"unsupported blob version {version}");
        }
        var codec = span[3];
        if (codec is not (CodecNone or CodecZstd))
        {
            throw new CdcFormatException($"unsupported blob codec {codec}");
        }
        var flags = span[4];
        if ((flags & 0xFE) != 0)
        {
            throw new CdcFormatException("unknown blob flags");
        }
        var uncompressedLen = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(5, 4));
        var chunkCount = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(9, 2));
        var reserved = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(11, 2));
        if (reserved != 0)
        {
            throw new CdcFormatException("blob header reserved field must be zero");
        }
        var chunked = (flags & FlagChunked) != 0;
        if (chunked && chunkCount == 0)
        {
            throw new CdcFormatException("chunked blob has zero chunks");
        }
        if (!chunked && chunkCount != 0)
        {
            throw new CdcFormatException("inline blob must have chunk_count 0");
        }
        return new BlobHeader
        {
            Version = version,
            Codec = codec,
            Flags = flags,
            UncompressedLen = uncompressedLen,
            ChunkCount = chunkCount,
            Reserved = reserved,
            Chunked = chunked,
            Sha256 = span.Slice(13, 32).ToArray(),
        };
    }

    /// <summary>
    /// Bounded pool of ZstdSharp decomposers. Unlike ThreadLocal, idle entries are reused across
    /// thread-pool threads and excess entries are disposed on return instead of leaking native
    /// ZSTD_DCtx handles when threads retire. Never disposes a rented instance.
    /// </summary>
    private sealed class DecompressorPool
    {
        private readonly object _lock = new();
        private readonly Stack<Decompressor> _idle = new();
        private readonly int _maxIdle;

        public DecompressorPool(int maxIdle)
        {
            _maxIdle = Math.Max(1, maxIdle);
        }

        public Decompressor Rent()
        {
            lock (_lock)
            {
                if (_idle.Count > 0)
                {
                    return _idle.Pop();
                }
            }
            return new Decompressor();
        }

        public void Return(Decompressor decompressor)
        {
            lock (_lock)
            {
                if (_idle.Count < _maxIdle)
                {
                    _idle.Push(decompressor);
                    return;
                }
            }
            try { decompressor.Dispose(); } catch { }
        }
    }

    private sealed record BlobHeader
    {
        public byte Version { get; init; }
        public byte Codec { get; init; }
        public byte Flags { get; init; }
        public uint UncompressedLen { get; init; }
        public ushort ChunkCount { get; init; }
        public ushort Reserved { get; init; }
        public bool Chunked { get; init; }
        public byte[] Sha256 { get; init; } = Array.Empty<byte>();
    }

    private sealed record BatchPlan(string? Key, int RootAt, int[] Chunks);
}
