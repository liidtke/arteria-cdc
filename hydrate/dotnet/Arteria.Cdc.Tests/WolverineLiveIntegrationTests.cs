using System.Text;
using Arteria;
using Arteria.Cdc;
using Arteria.Wire;
using Arteria.Wolverine;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NUnit.Framework;
using StackExchange.Redis;
using Wolverine;

namespace Arteria.Cdc.Tests;

/// <summary>
/// Gated live Wolverine end-to-end test: a real Wolverine host configured with
/// <c>UseArteriaCdc</c> + <c>MapTable</c> consumes engine-style inline and chunked-ref CDC
/// envelopes from a real Arteria topic, hydrates them from real Kvrocks, dispatches typed
/// <c>CdcChange&lt;OrderRow&gt;</c> messages to its handler, and ACKs them.
/// </summary>
public class WolverineLiveIntegrationTests
{
    [Test]
    public async Task Live_wolverine_hydrates_inline_and_chunked_ref_from_real_broker_and_acks()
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
        var source = $"wv{run}";
        var table = "orders";
        var topic = $"cdc.{source}.{table}";
        var subscription = $"cdc.live-wolverine-{run}";
        var sink = new OrderRowSink();
        var alerts = new List<CdcBlobFailure>();

        using var hostInstance = Host.CreateDefaultBuilder()
            .UseWolverine(opts =>
            {
                opts.ServiceName = $"live-wolverine-{run}";
                opts.Discovery.DisableConventionalDiscovery();
                opts.Discovery.IncludeType<CdcOrderHandler>();
                opts.UseArteriaCdc(a =>
                {
                    a.SubscriptionName = subscription;
                    a.Credit = 8;
                    a.Client.Connection.Host = host;
                    a.Client.Connection.Port = port;
                    a.Client.Connection.Name = $"live-wolverine-{run}";
                    a.Client.Connection.Token = token;
                    a.KvEndpoints.Add(kv!);
                    a.OnAlert = failure =>
                    {
                        lock (alerts)
                        {
                            alerts.Add(failure);
                        }
                    };
                    a.MapTable<OrderRow>(source, table);
                });
            })
            .ConfigureServices(services => services.AddSingleton(sink))
            .Build();

        await using var mux = await ConnectionMultiplexer.ConnectAsync(LiveFixtures.RedisEndpoint(kv!));
        var db = mux.GetDatabase();

        var inlineJson = LiveFixtures.RecordJson(source, table, 42, "inline-open", "inline-paid");
        var refJson = LiveFixtures.RecordJson(source, table, 42, "ref-open", "ref-paid");
        var inlineEnv = LiveFixtures.InlineEnvelope(
            source, table, "id=i:42", CdcOp.Update, inlineJson, Guid.NewGuid().ToString("N"));
        var (refEnv, key, root, chunks) = BloodFixtures.RefEnvelope(
            chunked: true,
            chunkSize: 64,
            eventId: Guid.NewGuid().ToString("N"),
            source: source,
            table: table,
            recordJson: refJson);
        Assert.That(chunks.Length, Is.GreaterThan(1), "fixture should be chunked");
        await db.StringSetAsync(key, root);
        for (var i = 0; i < chunks.Length; i++)
        {
            await db.StringSetAsync($"{key}:{i}", chunks[i]);
        }

        try
        {
            await hostInstance.StartAsync();
            await admin.WaitForSubscriptionAsync(
                subscription,
                s => s.Consumers >= 1,
                "Wolverine subscription consumer",
                20);

            await using var producer = new ArteriaClient(new ClientOptions
            {
                Connection = new ConnectionOptions
                {
                    Host = host,
                    Port = port,
                    Name = $"live-wolverine-producer-{run}",
                    Token = token,
                },
            });
            await producer.StartAsync(TimeSpan.FromSeconds(5));

            var inlineOutcome = await producer.PublishAsync(
                topic, Encoding.UTF8.GetBytes(inlineEnv.Json()), "id=i:42");
            var refOutcome = await producer.PublishAsync(
                topic, Encoding.UTF8.GetBytes(refEnv.Json()), "id=i:42");
            Assert.That(inlineOutcome.Code, Is.Zero);
            Assert.That(refOutcome.Code, Is.Zero);

            await admin.WaitUntilAsync(
                () =>
                {
                    lock (sink.Received)
                    {
                        return Task.FromResult(sink.Received.Count >= 2);
                    }
                },
                "handler to receive inline and chunked CDC changes",
                20);

            List<CdcChange<OrderRow>> received;
            lock (sink.Received)
            {
                received = sink.Received.ToList();
            }
            Assert.That(received, Has.Count.EqualTo(2));
            var inlineChange = received.Single(c => c.After?.Status == "inline-paid");
            var refChange = received.Single(c => c.After?.Status == "ref-paid");

            foreach (var change in new[] { inlineChange, refChange })
            {
                Assert.That(change.Source, Is.EqualTo(source));
                Assert.That(change.Table, Is.EqualTo(table));
                Assert.That(change.Op, Is.EqualTo(CdcOp.Update));
                Assert.That(change.Key, Is.EqualTo("id=i:42"));
                Assert.That(change.After!.Id, Is.EqualTo(42));
                Assert.That(change.Before!.Id, Is.EqualTo(42));
            }
            Assert.That(inlineChange.Before!.Status, Is.EqualTo("inline-open"));
            Assert.That(refChange.Before!.Status, Is.EqualTo("ref-open"));

            var stats = await admin.WaitForSubscriptionAsync(
                subscription,
                s => s.Delivered >= 2
                    && s.Lag == 0
                    && s.InFlight == 0
                    && s.Retrying == 0
                    && s.DeadLetters == 0,
                "Wolverine to ACK both hydrated deliveries",
                20);
            Assert.That(stats.DeadLettered, Is.Zero);
            Assert.That(stats.DeadLetters, Is.Zero);
            Assert.That(stats.Consumers, Is.GreaterThanOrEqualTo(1));
            lock (alerts)
            {
                Assert.That(alerts, Is.Empty);
            }

            // Consumers never delete blobs on ACK; TTL owns cleanup.
            Assert.That(await db.KeyExistsAsync(key), Is.True);
            Assert.That(await db.KeyExistsAsync($"{key}:0"), Is.True);
        }
        finally
        {
            using var stopCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await hostInstance.StopAsync(stopCts.Token);
            hostInstance.Dispose();
        }

        await admin.WaitForSubscriptionAsync(
            subscription,
            s => s.Consumers == 0,
            "Wolverine host clean shutdown to release its consumer",
            10);

        await db.KeyDeleteAsync(key);
        for (var i = 0; i < chunks.Length; i++)
        {
            await db.KeyDeleteAsync($"{key}:{i}");
        }
    }

    [Test]
    public async Task Live_wolverine_dlq_retries_missing_chunked_blob_dead_letters_and_redrives_after_repair()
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
        var source = $"wdlq{run}";
        var table = "orders";
        var topic = $"cdc.{source}.{table}";
        var subscription = $"cdc.live-wolverine-dlq-{run}";
        var sink = new OrderRowSink();
        var alerts = new List<CdcBlobFailure>();

        using var hostInstance = Host.CreateDefaultBuilder()
            .UseWolverine(opts =>
            {
                opts.ServiceName = $"live-wolverine-dlq-{run}";
                opts.Discovery.DisableConventionalDiscovery();
                opts.Discovery.IncludeType<CdcOrderHandler>();
                opts.UseArteriaCdc(a =>
                {
                    a.SubscriptionName = subscription;
                    a.Credit = 8;
                    a.Retry = new Retry(3, Backoff.Fixed, 20, 20, 0);
                    a.Client.Connection.Host = host;
                    a.Client.Connection.Port = port;
                    a.Client.Connection.Name = $"live-wolverine-dlq-{run}";
                    a.Client.Connection.Token = token;
                    a.KvEndpoints.Add(kv!);
                    a.OnAlert = failure =>
                    {
                        lock (alerts)
                        {
                            alerts.Add(failure);
                        }
                    };
                    a.MapTable<OrderRow>(source, table);
                });
            })
            .ConfigureServices(services => services.AddSingleton(sink))
            .Build();

        await using var mux = await ConnectionMultiplexer.ConnectAsync(LiveFixtures.RedisEndpoint(kv!));
        var db = mux.GetDatabase();
        var recordJson = LiveFixtures.RecordJson(source, table, 42, "open", "paid");
        var (env, key, root, chunks) = BloodFixtures.RefEnvelope(
            chunked: true,
            chunkSize: 64,
            eventId: Guid.NewGuid().ToString("N"),
            source: source,
            table: table,
            recordJson: recordJson);
        Assert.That(chunks.Length, Is.GreaterThan(1), "fixture should be chunked");
        await db.KeyDeleteAsync(key);
        for (var i = 0; i < chunks.Length; i++)
        {
            await db.KeyDeleteAsync($"{key}:{i}");
        }

        try
        {
            await hostInstance.StartAsync();
            await admin.WaitForSubscriptionAsync(
                subscription,
                s => s.Consumers >= 1,
                "Wolverine DLQ subscription consumer",
                20);

            await using var producer = new ArteriaClient(new ClientOptions
            {
                Connection = new ConnectionOptions
                {
                    Host = host,
                    Port = port,
                    Name = $"live-wolverine-dlq-producer-{run}",
                    Token = token,
                },
            });
            await producer.StartAsync(TimeSpan.FromSeconds(5));
            var published = await producer.PublishAsync(
                topic, Encoding.UTF8.GetBytes(env.Json()), "id=i:42");
            Assert.That(published.Code, Is.Zero);

            var dead = await admin.WaitForSubscriptionAsync(
                subscription,
                s => s.DeadLettered >= 1
                    && s.DeadLetters >= 1
                    && s.Lag == 0
                    && s.InFlight == 0
                    && s.Retrying == 0,
                "Wolverine retry exhaustion to dead-letter missing chunked blob",
                20);
            Assert.That(dead.DeadLettered, Is.EqualTo(1));
            Assert.That(dead.DeadLetters, Is.EqualTo(1));
            Assert.That(dead.Delivered, Is.EqualTo(3), "three delivery attempts before dead-lettering");
            lock (sink.Received)
            {
                Assert.That(sink.Received, Is.Empty, "missing blob must not reach the handler");
            }
            lock (alerts)
            {
                Assert.That(alerts.Count, Is.EqualTo(3));
                Assert.That(alerts.All(a => a.Kind == CdcBlobFailureKind.Missing), Is.True);
                Assert.That(alerts.All(a => a.Key == key), Is.True);
            }

            var dlq = await admin.PeekAsync($"$dlq.{subscription}", 10);
            Assert.That(dlq.GetArrayLength(), Is.EqualTo(1));
            Assert.That(dlq[0].GetProperty("body").GetString(), Does.Contain(env.EventId));

            await db.StringSetAsync(key, root);
            for (var i = 0; i < chunks.Length; i++)
            {
                await db.StringSetAsync($"{key}:{i}", chunks[i]);
            }
            var redriven = await admin.RedriveAsync(subscription);
            Assert.That(redriven, Is.EqualTo(1));

            await admin.WaitUntilAsync(
                () =>
                {
                    lock (sink.Received)
                    {
                        return Task.FromResult(sink.Received.Count >= 1);
                    }
                },
                "Wolverine handler to receive redriven hydrated CDC change",
                15);

            var acked = await admin.WaitForSubscriptionAsync(
                subscription,
                s => s.DeadLetters == 0
                    && s.Lag == 0
                    && s.InFlight == 0
                    && s.Retrying == 0
                    && s.Delivered >= dead.Delivered + 1,
                "Wolverine to ACK redriven delivery",
                20);
            Assert.That(acked.DeadLettered, Is.EqualTo(1));
            Assert.That(acked.DeadLetters, Is.Zero);
            CdcChange<OrderRow> change;
            lock (sink.Received)
            {
                change = sink.Received.Single();
            }
            Assert.That(change.Source, Is.EqualTo(source));
            Assert.That(change.Op, Is.EqualTo(CdcOp.Update));
            Assert.That(change.After!.Id, Is.EqualTo(42));
            Assert.That(change.After.Status, Is.EqualTo("paid"));
            lock (alerts)
            {
                Assert.That(alerts.Count, Is.EqualTo(3), "repair and redrive add no alert");
            }
            Assert.That(await db.KeyExistsAsync(key), Is.True, "blobs remain after ACK");
        }
        finally
        {
            using var stopCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await hostInstance.StopAsync(stopCts.Token);
            hostInstance.Dispose();
            await db.KeyDeleteAsync(key);
            for (var i = 0; i < chunks.Length; i++)
            {
                await db.KeyDeleteAsync($"{key}:{i}");
            }
        }

        await admin.WaitForSubscriptionAsync(
            subscription,
            s => s.Consumers == 0,
            "Wolverine DLQ host clean shutdown to release its consumer",
            10);
    }
}
