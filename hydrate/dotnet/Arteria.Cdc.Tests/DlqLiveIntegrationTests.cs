using System.Collections.Concurrent;
using System.Text;
using Arteria;
using Arteria.Cdc;
using Arteria.Wire;
using NUnit.Framework;
using StackExchange.Redis;

namespace Arteria.Cdc.Tests;

/// <summary>
/// Gated live dead-letter/redrive tests against the real Arteria broker and Kvrocks:
/// retry exhaustion and explicit <c>DeadLetterOnMissingBlob</c> both move the un-ACKed delivery
/// to <c>$dlq.&lt;subscription&gt;</c>, increment <c>cdc_blob_missing_total</c>, fire alerts,
/// are visible through the admin API, and succeed after the blob is repaired and redriven.
/// </summary>
public class DlqLiveIntegrationTests
{
    private static (string Host, int Port) ParseNode(string node)
    {
        var i = node.LastIndexOf(':');
        return (node[..i], int.Parse(node[(i + 1)..]));
    }

    private static ClientOptions ClientOptions(string host, int port, string name, string token) => new()
    {
        Connection = new ConnectionOptions
        {
            Host = host,
            Port = port,
            Name = name,
            Token = token,
        },
    };

    [Test]
    public async Task Live_dlq_missing_chunked_blob_retries_to_exhaustion_dead_letters_and_redrives_after_repair()
    {
        var arteria = Environment.GetEnvironmentVariable("CDC_LIVE_ARTERIA");
        var kv = Environment.GetEnvironmentVariable("CDC_LIVE_KV");
        if (string.IsNullOrWhiteSpace(arteria) || string.IsNullOrWhiteSpace(kv))
        {
            Assert.Ignore("set CDC_LIVE_ARTERIA=host:port and CDC_LIVE_KV=redis://host:port to run");
        }

        var (host, port) = LiveFixtures.ParseNode(arteria!);
        var token = Environment.GetEnvironmentVariable("CDC_LIVE_TOKEN") ?? "secret";
        var (adminAddress, adminToken) = LiveAdminClient.FromEnv();
        using var admin = new LiveAdminClient(adminAddress, adminToken);

        var run = Guid.NewGuid().ToString("N")[..12];
        var source = $"dlq{run}";
        var table = "orders";
        var topic = $"cdc.{source}.{table}";
        var subscription = $"cdc.live-dlq-{run}";
        var retry = new Retry(3, Backoff.Fixed, 20, 20, 0);

        await using var consumerClient = new ArteriaClient(
            ClientOptions(host, port, $"live-dlq-consumer-{run}", token));
        await using var producerClient = new ArteriaClient(
            ClientOptions(host, port, $"live-dlq-producer-{run}", token));
        await consumerClient.StartAsync(TimeSpan.FromSeconds(5));
        await producerClient.StartAsync(TimeSpan.FromSeconds(5));

        var recordJson = LiveFixtures.RecordJson(source, table, 42, "open", "paid");
        var (env, key, root, chunks) = BloodFixtures.RefEnvelope(
            chunked: true,
            chunkSize: 64,
            eventId: Guid.NewGuid().ToString("N"),
            source: source,
            table: table,
            recordJson: recordJson);
        Assert.That(chunks.Length, Is.GreaterThan(1), "fixture should be chunked");

        await using var mux = await ConnectionMultiplexer.ConnectAsync(LiveFixtures.RedisEndpoint(kv!));
        var db = mux.GetDatabase();
        await db.KeyDeleteAsync(key);
        for (var i = 0; i < chunks.Length; i++)
        {
            await db.KeyDeleteAsync($"{key}:{i}");
        }

        var alerts = new ConcurrentQueue<CdcBlobFailure>();
        var handled = new ConcurrentQueue<HydratedChange>();
        await using var store = new RedisCdcBlobStore(new[] { kv! });
        var missingBefore = CdcMetrics.BlobMissingTotal;
        var consumer = new CdcConsumer(consumerClient, store, new CdcConsumerOptions
        {
            SubscriptionName = subscription,
            Credit = 4,
            Retry = retry,
            OnAlert = alerts.Enqueue,
        });

        var started = false;
        try
        {
            await consumerClient.DeclareTopicAsync(topic, 1);
            await consumer.StartAsync(new[] { topic }, (change, _) =>
            {
                handled.Enqueue(change);
                return Task.CompletedTask;
            });
            started = true;

            var published = await producerClient.PublishAsync(
                topic, Encoding.UTF8.GetBytes(env.Json()), "id=i:42");
            Assert.That(published.Code, Is.Zero);

            var dead = await admin.WaitForSubscriptionAsync(
                subscription,
                s => s.DeadLettered >= 1
                    && s.DeadLetters >= 1
                    && s.Lag == 0
                    && s.InFlight == 0
                    && s.Retrying == 0,
                "retry exhaustion to dead-letter the missing chunked blob",
                20);
            Assert.That(dead.MaxAttempts, Is.EqualTo(3));
            Assert.That(dead.DeadLettered, Is.EqualTo(1));
            Assert.That(dead.DeadLetters, Is.EqualTo(1));
            Assert.That(dead.Delivered, Is.EqualTo(3), "three delivery attempts before dead-lettering");
            Assert.That(handled.IsEmpty, Is.True, "missing blob must never reach the handler");
            Assert.That(alerts.Count, Is.EqualTo(3));
            Assert.That(alerts.All(a => a.Kind == CdcBlobFailureKind.Missing), Is.True);
            Assert.That(alerts.All(a => a.Key == key), Is.True);
            Assert.That(CdcMetrics.BlobMissingTotal - missingBefore, Is.EqualTo(3));

            var dlq = await admin.PeekAsync($"$dlq.{subscription}", 10);
            Assert.That(dlq.GetArrayLength(), Is.EqualTo(1));
            var deadRecord = dlq[0];
            Assert.That(deadRecord.GetProperty("body").GetString(), Does.Contain(env.EventId));
            var headers = deadRecord.GetProperty("headers").EnumerateArray().ToList();
            Assert.That(
                headers.Any(h => h.GetProperty("key").GetString() == "x-attempts"
                    && h.GetProperty("value").GetString() == "3"),
                Is.True,
                "DLQ record carries x-attempts=3");

            await db.StringSetAsync(key, root);
            for (var i = 0; i < chunks.Length; i++)
            {
                await db.StringSetAsync($"{key}:{i}", chunks[i]);
            }

            var redriven = await admin.RedriveAsync(subscription);
            Assert.That(redriven, Is.EqualTo(1));

            await admin.WaitUntilAsync(
                () => Task.FromResult(!handled.IsEmpty),
                "redriven delivery to hydrate and reach the handler",
                15);
            var acked = await admin.WaitForSubscriptionAsync(
                subscription,
                s => s.DeadLetters == 0
                    && s.Lag == 0
                    && s.InFlight == 0
                    && s.Retrying == 0
                    && s.Delivered >= dead.Delivered + 1,
                "redriven delivery to ACK",
                20);
            Assert.That(acked.DeadLettered, Is.EqualTo(1), "dead-letter counter is historical");
            Assert.That(acked.DeadLetters, Is.Zero);
            Assert.That(handled.TryDequeue(out var change), Is.True);
            Assert.That(change!.Record.Source, Is.EqualTo(source));
            Assert.That(change.Record.After![1].TextValue, Is.EqualTo("paid"));
            Assert.That(alerts.Count, Is.EqualTo(3), "successful repair/redrive adds no alert");
            Assert.That(CdcMetrics.BlobMissingTotal - missingBefore, Is.EqualTo(3));
            Assert.That(await db.KeyExistsAsync(key), Is.True, "blobs remain after ACK");
        }
        finally
        {
            if (started)
            {
                await consumer.StopAsync();
            }
            await db.KeyDeleteAsync(key);
            for (var i = 0; i < chunks.Length; i++)
            {
                await db.KeyDeleteAsync($"{key}:{i}");
            }
        }
    }

    [Test]
    public async Task Live_dlq_corrupt_blob_dead_letters_immediately_when_configured_and_redrives_after_repair()
    {
        var arteria = Environment.GetEnvironmentVariable("CDC_LIVE_ARTERIA");
        var kv = Environment.GetEnvironmentVariable("CDC_LIVE_KV");
        if (string.IsNullOrWhiteSpace(arteria) || string.IsNullOrWhiteSpace(kv))
        {
            Assert.Ignore("set CDC_LIVE_ARTERIA=host:port and CDC_LIVE_KV=redis://host:port to run");
        }

        var (host, port) = ParseNode(arteria!);
        var token = Environment.GetEnvironmentVariable("CDC_LIVE_TOKEN") ?? "secret";
        var (adminAddress, adminToken) = LiveAdminClient.FromEnv();
        using var admin = new LiveAdminClient(adminAddress, adminToken);

        var run = Guid.NewGuid().ToString("N")[..12];
        var source = $"dlqc{run}";
        var table = "orders";
        var topic = $"cdc.{source}.{table}";
        var subscription = $"cdc.live-dlqc-{run}";
        // Keep a multi-attempt policy so an immediate DLQ proves DeadLetterOnMissingBlob was honored.
        var retry = new Retry(5, Backoff.Fixed, 20, 20, 0);

        await using var consumerClient = new ArteriaClient(
            ClientOptions(host, port, $"live-dlqc-consumer-{run}", token));
        await using var producerClient = new ArteriaClient(
            ClientOptions(host, port, $"live-dlqc-producer-{run}", token));
        await consumerClient.StartAsync(TimeSpan.FromSeconds(5));
        await producerClient.StartAsync(TimeSpan.FromSeconds(5));

        var recordJson = LiveFixtures.RecordJson(source, table, 42, "open", "paid");
        var (env, key, root, _) = BloodFixtures.RefEnvelope(
            chunked: false,
            eventId: Guid.NewGuid().ToString("N"),
            source: source,
            table: table,
            recordJson: recordJson);
        var corrupt = (byte[])root.Clone();
        corrupt[13] ^= 0x01;

        await using var mux = await ConnectionMultiplexer.ConnectAsync(LiveFixtures.RedisEndpoint(kv!));
        var db = mux.GetDatabase();
        await db.StringSetAsync(key, corrupt);

        var alerts = new ConcurrentQueue<CdcBlobFailure>();
        var handled = new ConcurrentQueue<HydratedChange>();
        await using var store = new RedisCdcBlobStore(new[] { kv! });
        var missingBefore = CdcMetrics.BlobMissingTotal;
        var consumer = new CdcConsumer(consumerClient, store, new CdcConsumerOptions
        {
            SubscriptionName = subscription,
            Credit = 4,
            Retry = retry,
            OnAlert = alerts.Enqueue,
            DeadLetterOnMissingBlob = true,
        });

        var started = false;
        try
        {
            await consumerClient.DeclareTopicAsync(topic, 1);
            await consumer.StartAsync(new[] { topic }, (change, _) =>
            {
                handled.Enqueue(change);
                return Task.CompletedTask;
            });
            started = true;

            var published = await producerClient.PublishAsync(
                topic, Encoding.UTF8.GetBytes(env.Json()), "id=i:42");
            Assert.That(published.Code, Is.Zero);

            var dead = await admin.WaitForSubscriptionAsync(
                subscription,
                s => s.DeadLettered >= 1
                    && s.DeadLetters >= 1
                    && s.Lag == 0
                    && s.InFlight == 0
                    && s.Retrying == 0,
                "corrupt blob to dead-letter immediately when configured",
                20);
            Assert.That(dead.MaxAttempts, Is.EqualTo(5));
            Assert.That(dead.DeadLettered, Is.EqualTo(1));
            Assert.That(dead.DeadLetters, Is.EqualTo(1));
            Assert.That(dead.Delivered, Is.EqualTo(1), "explicit dead-letter policy skips retries");
            Assert.That(handled.IsEmpty, Is.True, "corrupt blob must never reach the handler");
            Assert.That(alerts.Count, Is.EqualTo(1));
            Assert.That(alerts.TryPeek(out var alert), Is.True);
            Assert.That(alert!.Kind, Is.EqualTo(CdcBlobFailureKind.HashMismatch));
            Assert.That(alert.Key, Is.EqualTo(key));
            Assert.That(CdcMetrics.BlobMissingTotal - missingBefore, Is.EqualTo(1));

            var dlq = await admin.PeekAsync($"$dlq.{subscription}", 10);
            Assert.That(dlq.GetArrayLength(), Is.EqualTo(1));
            var deadRecord = dlq[0];
            Assert.That(deadRecord.GetProperty("body").GetString(), Does.Contain(env.EventId));
            var headers = deadRecord.GetProperty("headers").EnumerateArray().ToList();
            Assert.That(
                headers.Any(h => h.GetProperty("key").GetString() == "x-attempts"
                    && h.GetProperty("value").GetString() == "1"),
                Is.True,
                "DLQ record carries x-attempts=1");

            await db.StringSetAsync(key, root);
            var redriven = await admin.RedriveAsync(subscription);
            Assert.That(redriven, Is.EqualTo(1));

            await admin.WaitUntilAsync(
                () => Task.FromResult(!handled.IsEmpty),
                "redriven corrupt-blob delivery to hydrate and reach the handler",
                15);
            var acked = await admin.WaitForSubscriptionAsync(
                subscription,
                s => s.DeadLetters == 0
                    && s.Lag == 0
                    && s.InFlight == 0
                    && s.Retrying == 0
                    && s.Delivered >= dead.Delivered + 1,
                "redriven corrupt-blob delivery to ACK",
                20);
            Assert.That(acked.DeadLettered, Is.EqualTo(1), "dead-letter counter is historical");
            Assert.That(acked.DeadLetters, Is.Zero);
            Assert.That(handled.TryDequeue(out var change), Is.True);
            Assert.That(change!.Record.Source, Is.EqualTo(source));
            Assert.That(change.Record.After![1].TextValue, Is.EqualTo("paid"));
            Assert.That(alerts.Count, Is.EqualTo(1), "successful repair/redrive adds no alert");
            Assert.That(CdcMetrics.BlobMissingTotal - missingBefore, Is.EqualTo(1));
            Assert.That(await db.KeyExistsAsync(key), Is.True, "blobs remain after ACK");
        }
        finally
        {
            if (started)
            {
                await consumer.StopAsync();
            }
            await db.KeyDeleteAsync(key);
        }
    }
}
