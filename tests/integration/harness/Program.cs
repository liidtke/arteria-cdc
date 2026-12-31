using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Arteria;
using Arteria.Cdc;
using Arteria.Wire;
using StackExchange.Redis;
using ZstdSharp;

namespace Arteria.Cdc.Bench;

internal static class Program
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    public static async Task<int> Main(string[] args)
    {
        if (args.Length == 0 || args[0] is "-h" or "--help")
        {
            Console.Error.WriteLine(
                "usage: CdcBenchHarness publish|consume [options]\n" +
                "  publish  --broker H:P --token T --kv redis://H:P --topic T --subscription S\n" +
                "           --count N --source SRC --table TBL --kind mssql|mongo [--output FILE]\n" +
                "  consume  --broker H:P --token T --kv redis://H:P --topic T --subscription S\n" +
                "           [--expected N] [--credit 256] [--batch-size 64] [--window-ms 2]\n" +
                "           [--idle-timeout-ms 2000] [--timeout-seconds 120] [--ready-file FILE]\n" +
                "           [--output FILE] [--latency-file FILE] [--consumer-name NAME]");
            return args.Length == 0 ? 2 : 0;
        }

        try
        {
            return args[0] switch
            {
                "publish" => await RunPublishAsync(Args.Parse(args[1..])),
                "consume" => await RunConsumeAsync(Args.Parse(args[1..])),
                _ => throw new ArgumentException($"unknown command '{args[0]}'"),
            };
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"cdc-bench-harness: {e}");
            return 1;
        }
    }

    private static (string Host, int Port) ParseNode(string node)
    {
        var i = node.LastIndexOf(':');
        if (i <= 0 || !int.TryParse(node[(i + 1)..], out var port))
        {
            throw new ArgumentException($"node '{node}' must be host:port");
        }
        return (node[..i], port);
    }

    private static string RedisHostPort(string endpoint)
    {
        if (endpoint.Contains("://", StringComparison.Ordinal))
        {
            var uri = new Uri(endpoint, UriKind.Absolute);
            return $"{uri.Host}:{(uri.IsDefaultPort ? 6379 : uri.Port)}";
        }
        return endpoint;
    }

    private static ArteriaClient OptionsFrom(Args a, string name, out string broker)
    {
        broker = a.Require("broker");
        var (host, port) = ParseNode(broker);
        return new ArteriaClient(new ClientOptions
        {
            Connection = new ConnectionOptions
            {
                Host = host,
                Port = port,
                Name = name,
                Token = a.Get("token", "secret"),
            },
        });
    }

    private static Task WriteJsonAsync(string path, object value) =>
        File.WriteAllTextAsync(path, JsonSerializer.Serialize(value, JsonOptions) + "\n");

    // ---- publish -----------------------------------------------------------

    private static async Task<int> RunPublishAsync(Args a)
    {
        var topic = a.Require("topic");
        var subscription = a.Require("subscription");
        var count = a.GetInt("count", 100);
        var source = a.Require("source");
        var table = a.Require("table");
        var kind = a.Get("kind", "mssql");
        var kv = a.Require("kv");
        var output = a.Get("output", "");
        var inlinePct = a.GetInt("inline-pct", 80);
        var refPct = a.GetInt("ref-pct", 15);
        if (count <= 0 || inlinePct < 0 || refPct < 0 || inlinePct + refPct > 100)
        {
            throw new ArgumentException("invalid count or tier percentages");
        }

        await using var client = OptionsFrom(a, a.Get("name", "cdc-bench-publisher"), out _);
        await client.StartAsync(TimeSpan.FromSeconds(10));
        try
        {
            await client.DeclareTopicAsync(topic, 8);
        }
        catch (BrokerException e) when (e.Code == Code.Conflict)
        {
            // A pre-existing topic from compose config may have its own definition; it is fine.
        }
        await client.DeclareSubscriptionAsync(subscription, new[] { topic }, Mode.Shared, Retry.Default);

        await using var mux = await ConnectionMultiplexer.ConnectAsync(RedisHostPort(kv));
        var db = mux.GetDatabase();

        var seedBytes = Encoding.UTF8.GetBytes($"{source}:{subscription}");
        var idPrefix = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(seedBytes), 0, 8)
            .ToLowerInvariant();
        var rng = new Random(unchecked((int)BitConverter.ToUInt32(seedBytes, 0)));
        var random = new byte[8192];
        rng.NextBytes(random);
        var hexBlock = Convert.ToHexString(random).ToLowerInvariant();
        if (hexBlock.Length < 16384)
        {
            hexBlock = (hexBlock + hexBlock)[..16384];
        }

        using var compressor = new Compressor();
        var stopwatch = Stopwatch.StartNew();
        long published = 0;
        long blobKeys = 0;
        long inlineCount = 0, refCount = 0, chunkCount = 0;
        var batchSize = Math.Min(64, count);

        for (var offset = 0; offset < count; offset += batchSize)
        {
            var n = Math.Min(batchSize, count - offset);
            var messages = new List<Message>(n);
            var blobTasks = new List<Task<bool>>();
            var batch = db.CreateBatch();

            for (var j = 0; j < n; j++)
            {
                var i = offset + j;
                var x = (int)((long)i * 37 % 100);
                var tier = x < inlinePct ? "inline" : (x < inlinePct + refPct ? "ref" : "chunk");
                var payloadLen = tier == "inline" ? 64 : (tier == "ref" ? 4096 : 16384);
                var payload = hexBlock[..payloadLen];
                var id = i + 1;
                var now = DateTimeOffset.UtcNow;
                var recordJson = kind == "mongo"
                    ? MongoRecord(source, table, id, payload, now)
                    : SqlRecord(source, table, id, payload, now);
                var raw = Encoding.UTF8.GetBytes(recordJson);
                var sha = System.Security.Cryptography.SHA256.HashData(raw);
                var compressed = compressor.Wrap(raw).ToArray();
                var eventId = idPrefix + ((ulong)id).ToString("x16");
                var key = kind == "mongo" ? $"cdc_test.orders|_id=i:{id}" : $"id=i:{id}";
                CdcEnvelope envelope;

                if (tier == "inline")
                {
                    inlineCount++;
                    var header = BlobHeader(codec: 1, flags: 0, (uint)raw.Length, 0, sha);
                    var blob = header.Concat(compressed).ToArray();
                    envelope = new CdcEnvelope
                    {
                        V = 1,
                        Source = source,
                        Table = table,
                        Op = CdcOp.Create,
                        Key = key,
                        EventId = eventId,
                        Payload = new CdcPayload
                        {
                            Mode = CdcPayloadMode.Inline,
                            Blob = Convert.ToHexString(blob).ToLowerInvariant(),
                        },
                    };
                }
                else if (tier == "ref")
                {
                    refCount++;
                    var blobKey = $"cdc:v1:blob:{source}:{eventId}";
                    var header = BlobHeader(codec: 1, flags: 0, (uint)raw.Length, 0, sha);
                    var root = header.Concat(compressed).ToArray();
                    blobKeys++;
                    blobTasks.Add(batch.StringSetAsync(blobKey, root, TimeSpan.FromHours(24)));
                    envelope = RefEnvelope(source, table, key, eventId, blobKey, raw.Length, compressed.Length, sha, false, 0);
                }
                else
                {
                    chunkCount++;
                    var blobKey = $"cdc:v1:blob:{source}:{eventId}";
                    var chunks = 3;
                    var chunkLen = (compressed.Length + chunks - 1) / chunks;
                    var header = BlobHeader(codec: 1, flags: 1, (uint)raw.Length, (ushort)chunks, sha);
                    blobKeys++;
                    blobTasks.Add(batch.StringSetAsync(blobKey, header, TimeSpan.FromHours(24)));
                    for (var c = 0; c < chunks; c++)
                    {
                        var start = c * chunkLen;
                        var len = Math.Max(0, Math.Min(chunkLen, compressed.Length - start));
                        var piece = len == 0 ? Array.Empty<byte>() : compressed[start..(start + len)];
                        blobKeys++;
                        blobTasks.Add(batch.StringSetAsync($"{blobKey}:{c}", piece, TimeSpan.FromHours(24)));
                    }
                    envelope = RefEnvelope(source, table, key, eventId, blobKey, raw.Length, compressed.Length, sha, true, chunks);
                }

                var body = Encoding.UTF8.GetBytes(envelope.Json());
                messages.Add(new Message(topic, key, Id.New(), Array.Empty<Header>(), body));
            }

            batch.Execute();
            if (blobTasks.Count > 0)
            {
                await Task.WhenAll(blobTasks);
            }
            var outcomes = await client.PublishBatchAsync(messages);
            if (outcomes.Count != messages.Count || outcomes.Any(o => o.Code != 0))
            {
                throw new InvalidOperationException(
                    $"publish failed: {outcomes.Count(o => o.Code != 0)} of {messages.Count} not stored");
            }
            published += messages.Count;
        }

        stopwatch.Stop();
        var wall = Math.Max(stopwatch.Elapsed.TotalSeconds, 0.001);
        var result = new
        {
            role = "publisher",
            topic,
            subscription,
            count,
            published,
            blobKeys,
            tiers = new { inline = inlineCount, @ref = refCount, chunk = chunkCount },
            wallSeconds = Math.Round(wall, 6),
            msgsPerS = Math.Round(published / wall, 3),
        };
        if (output.Length > 0)
        {
            await WriteJsonAsync(output, result);
        }
        else
        {
            Console.WriteLine(JsonSerializer.Serialize(result, JsonOptions));
        }
        return 0;
    }

    private static CdcEnvelope RefEnvelope(
        string source, string table, string key, string eventId, string blobKey,
        int rawLen, int compressedLen, byte[] sha, bool chunked, int chunks) => new()
    {
        V = 1,
        Source = source,
        Table = table,
        Op = CdcOp.Create,
        Key = key,
        EventId = eventId,
        Payload = new CdcPayload
        {
            Mode = CdcPayloadMode.Ref,
            Key = blobKey,
            Sha256 = Convert.ToHexString(sha).ToLowerInvariant(),
            UncompressedLen = (ulong)rawLen,
            CompressedLen = (ulong)compressedLen,
            Chunked = chunked,
            ChunkCount = chunks,
        },
    };

    private static byte[] BlobHeader(byte codec, byte flags, uint uncompressedLen, ushort chunkCount, byte[] sha)
    {
        var bytes = new byte[45];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(bytes.AsSpan(0, 2), 0x4143);
        bytes[2] = 1;
        bytes[3] = codec;
        bytes[4] = flags;
        System.Buffers.Binary.BinaryPrimitives.WriteUInt32BigEndian(bytes.AsSpan(5, 4), uncompressedLen);
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(bytes.AsSpan(9, 2), chunkCount);
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(bytes.AsSpan(11, 2), 0);
        sha.CopyTo(bytes, 13);
        return bytes;
    }

    private static string SqlRecord(string source, string table, int id, string payload, DateTimeOffset now)
    {
        var ts = now.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.fffffff", CultureInfo.InvariantCulture);
        var schema = new object[]
        {
            new Dictionary<string, object?>
            {
                ["name"] = "id", ["type_name"] = "int", ["nullable"] = false, ["primary_key"] = true, ["ordinal"] = 0,
            },
            new Dictionary<string, object?>
            {
                ["name"] = "status", ["type_name"] = "nvarchar(256)", ["nullable"] = false, ["primary_key"] = false, ["ordinal"] = 1,
            },
            new Dictionary<string, object?>
            {
                ["name"] = "updated_at", ["type_name"] = "datetime2", ["nullable"] = false, ["primary_key"] = false, ["ordinal"] = 2,
            },
            new Dictionary<string, object?>
            {
                ["name"] = "payload", ["type_name"] = "nvarchar(max)", ["nullable"] = true, ["primary_key"] = false, ["ordinal"] = 3,
            },
        };
        var after = new object[]
        {
            new Dictionary<string, object?> { ["Int"] = new Dictionary<string, object?> { ["0"] = id } },
            new Dictionary<string, object?> { ["Text"] = new Dictionary<string, object?> { ["0"] = "bench-b5" } },
            new Dictionary<string, object?> { ["Timestamp"] = new Dictionary<string, object?> { ["0"] = ts } },
            new Dictionary<string, object?> { ["Text"] = new Dictionary<string, object?> { ["0"] = payload } },
        };
        var record = new Dictionary<string, object?>
        {
            ["source"] = source,
            ["table"] = table,
            ["op"] = "c",
            ["key"] = $"id=i:{id}",
            ["position"] = new Dictionary<string, object?>
            {
                ["kind"] = "sql_server",
                ["lsn"] = "00000000000000000001",
                ["seqval"] = "00000000000000000001",
            },
            ["schema"] = schema,
            ["before"] = null,
            ["after"] = after,
            ["ts_ms"] = now.ToUnixTimeMilliseconds(),
        };
        return JsonSerializer.Serialize(record);
    }

    private static string MongoRecord(string source, string table, int id, string payload, DateTimeOffset now)
    {
        var ts = now.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture);
        var doc = JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["_id"] = new Dictionary<string, object?> { ["$numberInt"] = id.ToString(CultureInfo.InvariantCulture) },
            ["status"] = "bench-b5",
            ["updatedAt"] = new Dictionary<string, object?> { ["$date"] = ts },
            ["payload"] = payload,
        });
        var schema = new object[]
        {
            new Dictionary<string, object?>
            {
                ["name"] = "_id", ["type_name"] = "bson", ["nullable"] = false, ["primary_key"] = true, ["ordinal"] = 0,
            },
            new Dictionary<string, object?>
            {
                ["name"] = "document", ["type_name"] = "bson_document", ["nullable"] = true, ["primary_key"] = false, ["ordinal"] = 1,
            },
        };
        var after = new object[]
        {
            new Dictionary<string, object?> { ["Int"] = new Dictionary<string, object?> { ["0"] = id } },
            new Dictionary<string, object?> { ["Document"] = new Dictionary<string, object?> { ["0"] = doc } },
        };
        var record = new Dictionary<string, object?>
        {
            ["source"] = source,
            ["table"] = table,
            ["op"] = "c",
            ["key"] = $"cdc_test.orders|_id=i:{id}",
            ["position"] = new Dictionary<string, object?>
            {
                ["kind"] = "mongo_db",
                ["resume_token"] = "{}",
                ["operation_time_ms"] = now.ToUnixTimeMilliseconds(),
            },
            ["schema"] = schema,
            ["before"] = null,
            ["after"] = after,
            ["ts_ms"] = now.ToUnixTimeMilliseconds(),
        };
        return JsonSerializer.Serialize(record);
    }

    // ---- consume -----------------------------------------------------------

    private static async Task<int> RunConsumeAsync(Args a)
    {
        var topics = a.Require("topic").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var subscription = a.Require("subscription");
        var expected = a.GetInt("expected", 0);
        var credit = (uint)a.GetInt("credit", 256);
        var batchSize = Math.Max(1, a.GetInt("batch-size", 64));
        var windowMs = Math.Max(0, a.GetInt("window-ms", 2));
        var idleTimeoutMs = Math.Max(0, a.GetInt("idle-timeout-ms", 2000));
        var timeoutSeconds = Math.Max(1, a.GetInt("timeout-seconds", 120));
        var readyFile = a.Get("ready-file", "");
        var preparedFile = a.Get("prepared-file", "");
        var startFile = a.Get("start-file", "");
        var output = a.Get("output", "");
        var latencyFile = a.Get("latency-file", "");
        var consumerName = a.Get("name", "cdc-bench-consumer");
        var kv = a.Require("kv");

        var startedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await using var client = OptionsFrom(a, consumerName, out _);
        await client.StartAsync(TimeSpan.FromSeconds(10), CancellationToken.None);
        await client.DeclareSubscriptionAsync(subscription, topics, Mode.Shared, Retry.Default);

        var inner = new RedisCdcBlobStore(new[] { kv });
        var store = new CountingBlobStore(inner);
        var alerts = 0;
        var hydrator = new CdcHydrator(store, new CdcHydratorOptions
        {
            OnAlert = _ => Interlocked.Increment(ref alerts),
        });
        var missingBefore = CdcMetrics.BlobMissingTotal;

        var channel = System.Threading.Channels.Channel.CreateUnbounded<Delivery>(
            new System.Threading.Channels.UnboundedChannelOptions { SingleReader = true, SingleWriter = false });
        if (preparedFile.Length > 0)
        {
            await File.WriteAllTextAsync(preparedFile, startedAt.ToString(CultureInfo.InvariantCulture) + "\n");
        }
        if (startFile.Length > 0)
        {
            var deadline = DateTime.UtcNow.AddSeconds(timeoutSeconds);
            while (!File.Exists(startFile))
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException($"start barrier not released after {timeoutSeconds}s");
                }
                await Task.Delay(1).ConfigureAwait(false);
            }
        }
        using var globalCts = new CancellationTokenSource(TimeSpan.FromSeconds(timeoutSeconds));
        var selfMetrics = new SelfMetrics();
        selfMetrics.Start();
        var readyAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await client.ConsumeAsync(subscription, credit, delivery => channel.Writer.TryWrite(delivery));
        readyAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        if (readyFile.Length > 0)
        {
            await File.WriteAllTextAsync(readyFile, readyAt.ToString(CultureInfo.InvariantCulture) + "\n");
        }

        long eventsAcked = 0;
        long eventsFailed = 0;
        long retries = 0;
        long deadLetters = 0;
        long duplicates = 0;
        double? firstDeliveryAt = null;
        double? lastAckAt = null;
        var ackedIds = new HashSet<string>(StringComparer.Ordinal);
        var latencyMs = new List<double>();
        var failed = false;
        var timedOut = false;
        string? lastError = null;

        try
        {
            while (true)
            {
                if (expected > 0 && ackedIds.Count >= expected)
                {
                    break;
                }

                Delivery first;
                if (expected == 0 && idleTimeoutMs > 0)
                {
                    using var idleCts = CancellationTokenSource.CreateLinkedTokenSource(globalCts.Token);
                    idleCts.CancelAfter(idleTimeoutMs);
                    try
                    {
                        first = await channel.Reader.ReadAsync(idleCts.Token);
                    }
                    catch (OperationCanceledException) when (!globalCts.IsCancellationRequested)
                    {
                        break;
                    }
                }
                else
                {
                    first = await channel.Reader.ReadAsync(globalCts.Token);
                }

                var batch = new List<(Delivery Delivery, CdcEnvelope Envelope)>(batchSize);
                batch.Add((first, hydrator.ParseEnvelope(first.Body)));
                while (batch.Count < batchSize && channel.Reader.TryRead(out var more))
                {
                    batch.Add((more, hydrator.ParseEnvelope(more.Body)));
                }
                if (windowMs > 0 && batch.Count < batchSize)
                {
                    using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(globalCts.Token);
                    delayCts.CancelAfter(windowMs);
                    try
                    {
                        while (batch.Count < batchSize && await channel.Reader.WaitToReadAsync(delayCts.Token))
                        {
                            while (batch.Count < batchSize && channel.Reader.TryRead(out var more))
                            {
                                batch.Add((more, hydrator.ParseEnvelope(more.Body)));
                            }
                        }
                    }
                    catch (OperationCanceledException) when (!globalCts.IsCancellationRequested)
                    {
                    }
                }

                firstDeliveryAt ??= DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                IReadOnlyList<HydratedChange> changes;
                try
                {
                    changes = await hydrator.HydrateBatchAsync(batch.Select(b => b.Envelope).ToList(), globalCts.Token);
                }
                catch (OperationCanceledException) when (globalCts.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception e)
                {
                    lastError = e.Message;
                    failed = true;
                    eventsFailed += batch.Count;
                    foreach (var item in batch)
                    {
                        try
                        {
                            await client.NackAsync(item.Delivery.Tag, false, "cdc bench hydration failed: " + e.Message);
                        }
                        catch
                        {
                        }
                    }
                    await Task.Delay(50, CancellationToken.None);
                    continue;
                }

                if (changes.Count != batch.Count)
                {
                    throw new InvalidOperationException(
                        $"HydrateBatchAsync returned {changes.Count} changes for {batch.Count} envelopes");
                }

                var ackTasks = new List<Task<(Delivery Delivery, CdcEnvelope Envelope, double AckMs, double? CommitMs)>>(batch.Count);
                for (var i = 0; i < batch.Count; i++)
                {
                    var delivery = batch[i].Delivery;
                    var envelope = batch[i].Envelope;
                    var commitMs = TryExtractCommitMs(changes[i].Record);
                    ackTasks.Add(AckOneAsync(client, delivery, envelope, commitMs));
                }

                var acked = await Task.WhenAll(ackTasks);
                foreach (var item in acked)
                {
                    eventsAcked++;
                    if (!ackedIds.Add(item.Envelope.EventId))
                    {
                        duplicates++;
                    }
                    lastAckAt = item.AckMs;
                    if (item.CommitMs is { } commit)
                    {
                        var latency = item.AckMs - commit;
                        if (latency >= -5.0)
                        {
                            latencyMs.Add(Math.Max(0.0, latency));
                        }
                    }
                }
            }
        }
        catch (OperationCanceledException) when (globalCts.IsCancellationRequested)
        {
            timedOut = true;
            lastError = $"timed out after {timeoutSeconds}s";
        }
        catch (Exception e)
        {
            failed = true;
            lastError = e.ToString();
        }
        finally
        {
            try { await client.StopConsumingAsync(subscription); } catch { }
        }

        var endedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var metrics = selfMetrics.Stop();
        var blobMissingDelta = CdcMetrics.BlobMissingTotal - missingBefore;
        var sorted = latencyMs.OrderBy(v => v).ToArray();
        var activeSeconds = firstDeliveryAt is { } firstMs && lastAckAt is { } lastMs && lastMs > firstMs
            ? (lastMs - firstMs) / 1000.0
            : 0.0;
        var readyToDoneSeconds = lastAckAt is { } doneMs && doneMs > readyAt ? (doneMs - readyAt) / 1000.0 : 0.0;
        var denominator = activeSeconds > 0 ? activeSeconds : readyToDoneSeconds;
        var unique = ackedIds.Count;
        var success = !timedOut && !failed && blobMissingDelta == 0 && alerts == 0
            && (expected == 0 || (unique == expected && eventsAcked >= expected));

        if (latencyFile.Length > 0)
        {
            await File.WriteAllLinesAsync(
                latencyFile,
                sorted.Select(v => v.ToString("0.###", CultureInfo.InvariantCulture)));
        }

        var result = new
        {
            role = "consumer",
            name = consumerName,
            subscription,
            topics,
            expected,
            eventsAcked,
            uniqueEvents = unique,
            duplicates,
            eventsFailed,
            retries,
            deadLetters,
            blobMissingDelta,
            alerts,
            kvGetCalls = Interlocked.Read(ref store.GetCalls),
            kvMgetCalls = Interlocked.Read(ref store.MGetCalls),
            kvMgetKeys = Interlocked.Read(ref store.MGetKeys),
            startedAtUnixMs = startedAt,
            readyAtUnixMs = readyAt,
            firstDeliveryAtUnixMs = firstDeliveryAt is { } f ? (long)f : (long?)null,
            lastAckAtUnixMs = lastAckAt is { } l ? (long)l : (long?)null,
            endedAtUnixMs = endedAt,
            activeSeconds = Math.Round(activeSeconds, 6),
            readyToDoneSeconds = Math.Round(readyToDoneSeconds, 6),
            msgsPerS = denominator > 0 ? Math.Round(unique / denominator, 3) : 0.0,
            latency = new
            {
                count = sorted.Length,
                minMs = sorted.Length > 0 ? Math.Round(sorted[0], 3) : (double?)null,
                p50Ms = sorted.Length > 0 ? Math.Round(Quantile(sorted, 0.50), 3) : (double?)null,
                p95Ms = sorted.Length > 0 ? Math.Round(Quantile(sorted, 0.95), 3) : (double?)null,
                p99Ms = sorted.Length > 0 ? Math.Round(Quantile(sorted, 0.99), 3) : (double?)null,
                maxMs = sorted.Length > 0 ? Math.Round(sorted[^1], 3) : (double?)null,
                meanMs = sorted.Length > 0 ? Math.Round(sorted.Average(), 3) : (double?)null,
            },
            cpuSeconds = Math.Round(metrics.CpuSeconds, 6),
            cpuAvgCores = denominator > 0 ? Math.Round(metrics.CpuSeconds / denominator, 6) : 0.0,
            rssPeakBytes = metrics.RssPeakBytes,
            rssEndBytes = metrics.RssEndBytes,
            vmHwmBytes = metrics.VmHwmBytes,
            threadsPeak = metrics.ThreadsPeak,
            timedOut,
            success,
            lastError,
        };

        if (output.Length > 0)
        {
            await WriteJsonAsync(output, result);
        }
        else
        {
            Console.WriteLine(JsonSerializer.Serialize(result, JsonOptions));
        }

        await inner.DisposeAsync();
        return success ? 0 : 1;
    }

    private static async Task<(Delivery Delivery, CdcEnvelope Envelope, double AckMs, double? CommitMs)> AckOneAsync(
        ArteriaClient client, Delivery delivery, CdcEnvelope envelope, double? commitMs)
    {
        await client.AckAsync(delivery.Tag).ConfigureAwait(false);
        var ackMs = (DateTimeOffset.UtcNow - DateTimeOffset.UnixEpoch).TotalMilliseconds;
        return (delivery, envelope, ackMs, commitMs);
    }

    private static double? TryExtractCommitMs(ChangeRecord record)
    {
        // SQL Server benchmark rows carry updated_at (datetime2 SQL text). MongoDB benchmark docs
        // carry updatedAt as an EJSON date inside the "document" column.
        for (var i = 0; i < record.Schema.Count && i < (record.After?.Count ?? 0); i++)
        {
            var name = record.Schema[i].Name;
            var value = record.After![i];
            if (name.Equals("updated_at", StringComparison.OrdinalIgnoreCase)
                || name.Equals("updatedAt", StringComparison.OrdinalIgnoreCase))
            {
                if (value.Kind is CdcValueKind.Timestamp or CdcValueKind.Text)
                {
                    return ParseTimeText(value.TextValue);
                }
            }
            if (value.Kind == CdcValueKind.Document
                && name.Equals("document", StringComparison.OrdinalIgnoreCase))
            {
                return ParseMongoDocumentTime(value.TextValue);
            }
        }
        return null;
    }

    private static double? ParseTimeText(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return null;
        }
        if (DateTimeOffset.TryParse(
                text,
                CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
                out var dto))
        {
            return (dto - DateTimeOffset.UnixEpoch).TotalMilliseconds;
        }
        return null;
    }

    private static double? ParseMongoDocumentTime(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }
        try
        {
            using var doc = JsonDocument.Parse(json);
            if (!doc.RootElement.TryGetProperty("updatedAt", out var value)
                && !doc.RootElement.TryGetProperty("updated_at", out value))
            {
                return null;
            }
            return ParseTimeElement(value);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static double? ParseTimeElement(JsonElement value)
    {
        switch (value.ValueKind)
        {
            case JsonValueKind.String:
                return ParseTimeText(value.GetString());
            case JsonValueKind.Number when value.TryGetDouble(out var ms):
                return ms;
            case JsonValueKind.Object when value.TryGetProperty("$date", out var date):
                if (date.ValueKind == JsonValueKind.String)
                {
                    return ParseTimeText(date.GetString());
                }
                if (date.ValueKind == JsonValueKind.Number && date.TryGetDouble(out var num))
                {
                    return num;
                }
                if (date.ValueKind == JsonValueKind.Object
                    && date.TryGetProperty("$numberLong", out var nl))
                {
                    if (nl.ValueKind == JsonValueKind.String
                        && double.TryParse(nl.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
                    {
                        return parsed;
                    }
                    if (nl.ValueKind == JsonValueKind.Number && nl.TryGetDouble(out var n))
                    {
                        return n;
                    }
                }
                break;
        }
        return null;
    }

    private static double Quantile(double[] sorted, double q)
    {
        if (sorted.Length == 0)
        {
            return 0;
        }
        var pos = (sorted.Length - 1) * q;
        var lo = (int)Math.Floor(pos);
        var hi = (int)Math.Ceiling(pos);
        if (lo == hi)
        {
            return sorted[lo];
        }
        return sorted[lo] + (sorted[hi] - sorted[lo]) * (pos - lo);
    }

    private sealed class CountingBlobStore : ICdcBlobStore
    {
        private readonly ICdcBlobStore _inner;
        public long GetCalls;
        public long MGetCalls;
        public long MGetKeys;

        public CountingBlobStore(ICdcBlobStore inner) => _inner = inner;

        public ValueTask<byte[]?> GetAsync(string key, CancellationToken ct = default)
        {
            Interlocked.Increment(ref GetCalls);
            return _inner.GetAsync(key, ct);
        }

        public ValueTask<IReadOnlyList<byte[]?>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken ct = default)
        {
            Interlocked.Increment(ref MGetCalls);
            Interlocked.Add(ref MGetKeys, keys.Count);
            return _inner.GetManyAsync(keys, ct);
        }
    }

    private sealed class SelfMetrics
    {
        private readonly Process _process = Process.GetCurrentProcess();
        private readonly CancellationTokenSource _stop = new();
        private Task? _sampler;
        private TimeSpan _startCpu;
        private long _rssPeak;
        private int _threadsPeak;

        public double CpuSeconds { get; private set; }
        public long RssPeakBytes => _rssPeak;
        public long RssEndBytes { get; private set; }
        public long VmHwmBytes { get; private set; }
        public int ThreadsPeak => _threadsPeak;

        public void Start()
        {
            _process.Refresh();
            _startCpu = _process.TotalProcessorTime;
            _rssPeak = _process.WorkingSet64;
            _threadsPeak = _process.Threads.Count;
            _sampler = Task.Run(async () =>
            {
                while (!_stop.IsCancellationRequested)
                {
                    try
                    {
                        _process.Refresh();
                        var ws = _process.WorkingSet64;
                        if (ws > _rssPeak)
                        {
                            Interlocked.Exchange(ref _rssPeak, ws);
                        }
                        var threads = _process.Threads.Count;
                        if (threads > _threadsPeak)
                        {
                            Interlocked.Exchange(ref _threadsPeak, threads);
                        }
                    }
                    catch
                    {
                    }
                    try
                    {
                        await Task.Delay(50, _stop.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            });
        }

        public (double CpuSeconds, long RssPeakBytes, long RssEndBytes, long VmHwmBytes, int ThreadsPeak) Stop()
        {
            _stop.Cancel();
            try { _sampler?.Wait(TimeSpan.FromSeconds(1)); } catch { }
            _process.Refresh();
            CpuSeconds = Math.Max(0.0, (_process.TotalProcessorTime - _startCpu).TotalSeconds);
            RssEndBytes = _process.WorkingSet64;
            if (RssEndBytes > _rssPeak)
            {
                Interlocked.Exchange(ref _rssPeak, RssEndBytes);
            }
            VmHwmBytes = ReadVmHwm();
            return (CpuSeconds, _rssPeak, RssEndBytes, VmHwmBytes, _threadsPeak);
        }

        private static long ReadVmHwm()
        {
            try
            {
                foreach (var line in File.ReadLines("/proc/self/status"))
                {
                    if (line.StartsWith("VmHWM:", StringComparison.Ordinal))
                    {
                        var parts = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                        if (parts.Length >= 2
                            && long.TryParse(parts[1], NumberStyles.Integer, CultureInfo.InvariantCulture, out var kb))
                        {
                            return kb * 1024;
                        }
                    }
                }
            }
            catch
            {
            }
            return 0;
        }
    }

    private sealed class Args
    {
        private readonly Dictionary<string, string> _values = new(StringComparer.Ordinal);

        public static Args Parse(string[] args)
        {
            var result = new Args();
            for (var i = 0; i < args.Length; i++)
            {
                var arg = args[i];
                if (!arg.StartsWith("--", StringComparison.Ordinal))
                {
                    throw new ArgumentException($"unexpected argument '{arg}'");
                }
                var key = arg[2..];
                if (i + 1 >= args.Length)
                {
                    throw new ArgumentException($"missing value for --{key}");
                }
                result._values[key] = args[++i];
            }
            return result;
        }

        public string Get(string key, string fallback) =>
            _values.TryGetValue(key, out var value) ? value : fallback;

        public string Require(string key) =>
            _values.TryGetValue(key, out var value) && !string.IsNullOrWhiteSpace(value)
                ? value
                : throw new ArgumentException($"--{key} is required");

        public int GetInt(string key, int fallback)
        {
            if (!_values.TryGetValue(key, out var value))
            {
                return fallback;
            }
            return int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var result)
                ? result
                : throw new ArgumentException($"--{key} must be an integer");
        }
    }
}
