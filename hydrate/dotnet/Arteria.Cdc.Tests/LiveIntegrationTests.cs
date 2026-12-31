using System.Collections.Concurrent;
using System.Net;
using System.Text;
using System.Threading.Channels;
using Arteria;
using Arteria.Cdc;
using Arteria.Wire;
using NUnit.Framework;
using StackExchange.Redis;

namespace Arteria.Cdc.Tests;

public class LiveIntegrationTests
{
    private static (string Host, int Port) ParseNode(string node)
    {
        var i = node.LastIndexOf(':');
        return (node[..i], int.Parse(node[(i + 1)..]));
    }

    private static string RedisEndpoint(string endpoint)
    {
        if (endpoint.Contains("://", StringComparison.Ordinal))
        {
            var uri = new Uri(endpoint);
            return $"{uri.Host}:{(uri.IsDefaultPort ? 6666 : uri.Port)}";
        }
        return endpoint;
    }

    [Test]
    public async Task Live_csharp_consumer_hydrates_chunked_blob_from_real_arteria_and_kvrocks()
    {
        var arteria = Environment.GetEnvironmentVariable("CDC_LIVE_ARTERIA");
        var kv = Environment.GetEnvironmentVariable("CDC_LIVE_KV");
        if (string.IsNullOrWhiteSpace(arteria) || string.IsNullOrWhiteSpace(kv))
        {
            Assert.Ignore("set CDC_LIVE_ARTERIA=host:port and CDC_LIVE_KV=redis://host:port to run");
        }

        var (host, port) = ParseNode(arteria!);
        var run = Guid.NewGuid().ToString("N")[..12];
        var topic = $"cdc.LiveCdc-{run}";
        var subscription = $"cdc.live-dotnet-{run}";
        var token = Environment.GetEnvironmentVariable("CDC_LIVE_TOKEN") ?? "secret";

        ClientOptions Options() => new()
        {
            Connection = new ConnectionOptions
            {
                Host = host,
                Port = port,
                Name = $"live-dotnet-{run}",
                Token = token,
            },
        };

        await using var consumerClient = new ArteriaClient(Options());
        await using var producerClient = new ArteriaClient(Options());
        await consumerClient.StartAsync(TimeSpan.FromSeconds(5));
        await producerClient.StartAsync(TimeSpan.FromSeconds(5));

        var (env, key, root, chunks) = BloodFixtures.RefEnvelope(
            chunked: true, chunkSize: 64, eventId: run.PadRight(32, '0')[..32]);
        Assert.That(chunks.Length, Is.GreaterThan(1));

        await using (var mux = await ConnectionMultiplexer.ConnectAsync(RedisEndpoint(kv!)))
        {
            var db = mux.GetDatabase();
            await db.StringSetAsync(key, root);
            for (var i = 0; i < chunks.Length; i++)
            {
                await db.StringSetAsync($"{key}:{i}", chunks[i]);
            }

            await consumerClient.DeclareTopicAsync(topic, 1);
            await using var store = new RedisCdcBlobStore(new[] { kv! });
            var hydrateTask = new TaskCompletionSource<HydratedChange>(TaskCreationOptions.RunContinuationsAsynchronously);
            var consumer = new CdcConsumer(consumerClient, store, new CdcConsumerOptions
            {
                SubscriptionName = subscription,
                Credit = 4,
            });
            await consumer.SubscribeAsync(new[] { topic }, (change, _) =>
            {
                hydrateTask.TrySetResult(change);
                return Task.CompletedTask;
            });

            var outcome = await producerClient.PublishAsync(topic, Encoding.UTF8.GetBytes(env.Json()), "id=i:42");
            Assert.That(outcome.Code, Is.Zero);

            var hydrated = await hydrateTask.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(hydrated.Record.Source, Is.EqualTo("siscred"));
            Assert.That(hydrated.Record.Table, Is.EqualTo("orders"));
            Assert.That(hydrated.Record.After![1].TextValue, Is.EqualTo("paid"));

            // Consumers never delete blobs on ACK; TTL owns cleanup.
            await Task.Delay(200);
            Assert.That(await db.KeyExistsAsync(key), Is.True);
            Assert.That(await db.KeyExistsAsync($"{key}:0"), Is.True);
        }
    }

    [Test]
    public async Task Live_csharp_consumer_retries_missing_blob_then_acks_after_seed()
    {
        var arteria = Environment.GetEnvironmentVariable("CDC_LIVE_ARTERIA");
        var kv = Environment.GetEnvironmentVariable("CDC_LIVE_KV");
        if (string.IsNullOrWhiteSpace(arteria) || string.IsNullOrWhiteSpace(kv))
        {
            Assert.Ignore("set CDC_LIVE_ARTERIA=host:port and CDC_LIVE_KV=redis://host:port to run");
        }

        var (host, port) = ParseNode(arteria!);
        var run = Guid.NewGuid().ToString("N")[..12];
        var topic = $"cdc.LiveCdcMissing-{run}";
        var subscription = $"cdc.live-dotnet-missing-{run}";
        var token = Environment.GetEnvironmentVariable("CDC_LIVE_TOKEN") ?? "secret";
        var retry = new Retry(5, Backoff.Exponential, 10, 50, 0);

        ClientOptions Options() => new()
        {
            Connection = new ConnectionOptions
            {
                Host = host,
                Port = port,
                Name = $"live-dotnet-missing-{run}",
                Token = token,
            },
        };

        await using var consumerClient = new ArteriaClient(Options());
        await using var producerClient = new ArteriaClient(Options());
        await consumerClient.StartAsync(TimeSpan.FromSeconds(5));
        await producerClient.StartAsync(TimeSpan.FromSeconds(5));

        var (env, key, root, _) = BloodFixtures.RefEnvelope(
            chunked: false, eventId: run.PadRight(32, '0'));

        await using var mux = await ConnectionMultiplexer.ConnectAsync(RedisEndpoint(kv!));
        var db = mux.GetDatabase();
        await db.KeyDeleteAsync(key);

        await producerClient.DeclareTopicAsync(topic, 1);
        await consumerClient.DeclareSubscriptionAsync(subscription, new[] { topic }, Mode.Shared, retry);
        var deliveries = Channel.CreateUnbounded<Delivery>();
        await consumerClient.ConsumeAsync(subscription, 4, delivery => deliveries.Writer.TryWrite(delivery));

        var missingBefore = CdcMetrics.BlobMissingTotal;
        var alerts = new ConcurrentQueue<CdcBlobFailure>();
        await using var store = new RedisCdcBlobStore(new[] { kv! });
        var consumer = new CdcConsumer(consumerClient, store, new CdcConsumerOptions
        {
            SubscriptionName = subscription,
            Credit = 4,
            Retry = retry,
            OnAlert = alerts.Enqueue,
        });

        var handled = 0;
        var published = await producerClient.PublishAsync(topic, Encoding.UTF8.GetBytes(env.Json()), "id=i:42");
        Assert.That(published.Code, Is.Zero);

        var first = await deliveries.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        var firstResult = await consumer.HandleDeliveryAsync(first, (_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.CompletedTask;
        });
        Assert.That(firstResult.Settlement, Is.EqualTo(CdcSettlement.Retry));
        Assert.That(firstResult.Hydrated, Is.False);
        Assert.That(handled, Is.Zero);
        Assert.That(CdcMetrics.BlobMissingTotal, Is.EqualTo(missingBefore + 1));
        Assert.That(alerts.Count, Is.EqualTo(1));
        Assert.That(alerts.TryPeek(out var alert), Is.True);
        Assert.That(alert!.Kind, Is.EqualTo(CdcBlobFailureKind.Missing));
        Assert.That(alert.Key, Is.EqualTo(key));

        await db.StringSetAsync(key, root);

        var second = await deliveries.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        HydratedChange? hydrated = null;
        var secondResult = await consumer.HandleDeliveryAsync(second, (change, _) =>
        {
            hydrated = change;
            Interlocked.Increment(ref handled);
            return Task.CompletedTask;
        });
        Assert.That(secondResult.Settlement, Is.EqualTo(CdcSettlement.Ack));
        Assert.That(secondResult.Hydrated, Is.True);
        Assert.That(handled, Is.EqualTo(1));
        Assert.That(hydrated, Is.Not.Null);
        Assert.That(hydrated!.Record.Source, Is.EqualTo("siscred"));
        Assert.That(hydrated.Record.After![1].TextValue, Is.EqualTo("paid"));
        Assert.That(CdcMetrics.BlobMissingTotal, Is.EqualTo(missingBefore + 1));
        Assert.That(alerts.Count, Is.EqualTo(1));
        Assert.That(await db.KeyExistsAsync(key), Is.True);
        await db.KeyDeleteAsync(key);
    }

    [Test]
    public async Task Live_csharp_consumer_retries_corrupt_blob_then_acks_after_repair()
    {
        var arteria = Environment.GetEnvironmentVariable("CDC_LIVE_ARTERIA");
        var kv = Environment.GetEnvironmentVariable("CDC_LIVE_KV");
        if (string.IsNullOrWhiteSpace(arteria) || string.IsNullOrWhiteSpace(kv))
        {
            Assert.Ignore("set CDC_LIVE_ARTERIA=host:port and CDC_LIVE_KV=redis://host:port to run");
        }

        var (host, port) = ParseNode(arteria!);
        var run = Guid.NewGuid().ToString("N")[..12];
        var topic = $"cdc.LiveCdcCorrupt-{run}";
        var subscription = $"cdc.live-dotnet-corrupt-{run}";
        var token = Environment.GetEnvironmentVariable("CDC_LIVE_TOKEN") ?? "secret";
        var retry = new Retry(5, Backoff.Exponential, 10, 50, 0);

        ClientOptions Options() => new()
        {
            Connection = new ConnectionOptions
            {
                Host = host,
                Port = port,
                Name = $"live-dotnet-corrupt-{run}",
                Token = token,
            },
        };

        await using var consumerClient = new ArteriaClient(Options());
        await using var producerClient = new ArteriaClient(Options());
        await consumerClient.StartAsync(TimeSpan.FromSeconds(5));
        await producerClient.StartAsync(TimeSpan.FromSeconds(5));

        var (env, key, root, _) = BloodFixtures.RefEnvelope(
            chunked: false, eventId: run.PadRight(32, '0'));
        var corrupt = (byte[])root.Clone();
        corrupt[13] ^= 0x01;

        await using var mux = await ConnectionMultiplexer.ConnectAsync(RedisEndpoint(kv!));
        var db = mux.GetDatabase();
        await db.StringSetAsync(key, corrupt);

        await producerClient.DeclareTopicAsync(topic, 1);
        await consumerClient.DeclareSubscriptionAsync(subscription, new[] { topic }, Mode.Shared, retry);
        var deliveries = Channel.CreateUnbounded<Delivery>();
        await consumerClient.ConsumeAsync(subscription, 4, delivery => deliveries.Writer.TryWrite(delivery));

        var missingBefore = CdcMetrics.BlobMissingTotal;
        var alerts = new ConcurrentQueue<CdcBlobFailure>();
        await using var store = new RedisCdcBlobStore(new[] { kv! });
        var consumer = new CdcConsumer(consumerClient, store, new CdcConsumerOptions
        {
            SubscriptionName = subscription,
            Credit = 4,
            Retry = retry,
            OnAlert = alerts.Enqueue,
        });

        var handled = 0;
        var published = await producerClient.PublishAsync(topic, Encoding.UTF8.GetBytes(env.Json()), "id=i:43");
        Assert.That(published.Code, Is.Zero);

        var first = await deliveries.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        var firstResult = await consumer.HandleDeliveryAsync(first, (_, _) =>
        {
            Interlocked.Increment(ref handled);
            return Task.CompletedTask;
        });
        Assert.That(firstResult.Settlement, Is.EqualTo(CdcSettlement.Retry));
        Assert.That(firstResult.Hydrated, Is.False);
        Assert.That(handled, Is.Zero);
        Assert.That(CdcMetrics.BlobMissingTotal, Is.EqualTo(missingBefore + 1));
        Assert.That(alerts.TryPeek(out var alert), Is.True);
        Assert.That(alert!.Kind, Is.EqualTo(CdcBlobFailureKind.HashMismatch));

        await db.StringSetAsync(key, root);

        var second = await deliveries.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        HydratedChange? hydrated = null;
        var secondResult = await consumer.HandleDeliveryAsync(second, (change, _) =>
        {
            hydrated = change;
            Interlocked.Increment(ref handled);
            return Task.CompletedTask;
        });
        Assert.That(secondResult.Settlement, Is.EqualTo(CdcSettlement.Ack));
        Assert.That(secondResult.Hydrated, Is.True);
        Assert.That(handled, Is.EqualTo(1));
        Assert.That(hydrated!.Record.After![1].TextValue, Is.EqualTo("paid"));
        Assert.That(CdcMetrics.BlobMissingTotal, Is.EqualTo(missingBefore + 1));
        await db.KeyDeleteAsync(key);
    }
}
