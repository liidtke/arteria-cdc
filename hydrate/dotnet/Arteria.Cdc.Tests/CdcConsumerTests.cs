using Arteria;
using Arteria.Cdc;
using Arteria.Wire;
using NUnit.Framework;

namespace Arteria.Cdc.Tests;

public class CdcConsumerTests
{
    [Test]
    public async Task Consumer_acks_successful_hydration_and_skips_filtered_deliveries_without_kv()
    {
        var broker = new FakeBroker();
        var store = new FakeBlobStore();
        var (env, _, _) = BloodFixtures.InlineEnvelope();
        var body = System.Text.Encoding.UTF8.GetBytes(env.Json());
        var calls = 0;
        var consumer = new CdcConsumer(broker, store, new CdcConsumerOptions
        {
            SubscriptionName = "orders-sub",
        });

        var ack = await consumer.HandleDeliveryAsync(
            BloodFixtures.Delivery(body, tag: 10),
            (_, _) => { calls++; return Task.CompletedTask; });

        Assert.That(ack.Settlement, Is.EqualTo(CdcSettlement.Ack));
        Assert.That(calls, Is.EqualTo(1));
        Assert.That(broker.Acked, Does.Contain(10));

        var planner = new CdcConsumer(broker, store, new CdcConsumerOptions
        {
            SubscriptionName = "orders-sub",
            ShouldHydrate = _ => false,
        });
        var skipped = await planner.HandleDeliveryAsync(
            BloodFixtures.Delivery(body, tag: 11),
            (_, _) => { calls++; return Task.CompletedTask; });

        Assert.That(skipped.Skipped, Is.True);
        Assert.That(calls, Is.EqualTo(1));
        Assert.That(broker.Acked, Does.Contain(11));
        Assert.That(store.GetCalls, Is.Zero);
        Assert.That(store.MGetCalls, Is.Zero);
    }

    [Test]
    public async Task Consumer_retries_transient_kv_handler_errors_and_never_acks_missing_blobs()
    {
        var broker = new FakeBroker();
        var transientStore = new FakeBlobStore { ThrowOnGet = new CdcTransientException("timeout") };
        var (refEnv, _, _, _) = BloodFixtures.RefEnvelope();
        var refBody = System.Text.Encoding.UTF8.GetBytes(refEnv.Json());
        var transientConsumer = new CdcConsumer(broker, transientStore, new CdcConsumerOptions
        {
            SubscriptionName = "orders-sub",
        });

        var retry = await transientConsumer.HandleDeliveryAsync(BloodFixtures.Delivery(refBody, tag: 20));
        Assert.That(retry.Settlement, Is.EqualTo(CdcSettlement.Retry));
        Assert.That(broker.Acked, Is.Empty);
        Assert.That(broker.Nacked[^1], Is.EqualTo((20ul, false, "timeout")));

        var (inlineEnv, _, _) = BloodFixtures.InlineEnvelope();
        var inlineBody = System.Text.Encoding.UTF8.GetBytes(inlineEnv.Json());
        var handlerConsumer = new CdcConsumer(broker, new FakeBlobStore(), new CdcConsumerOptions
        {
            SubscriptionName = "orders-sub",
        });
        var handlerRetry = await handlerConsumer.HandleDeliveryAsync(
            BloodFixtures.Delivery(inlineBody, tag: 21),
            (_, _) => Task.FromException(new InvalidOperationException("db down")));
        Assert.That(handlerRetry.Settlement, Is.EqualTo(CdcSettlement.Retry));
        Assert.That(broker.Nacked[^1].Item1, Is.EqualTo(21ul));
        Assert.That(broker.Nacked[^1].Item2, Is.False);

        var alerts = new List<CdcBlobFailure>();
        var missingConsumer = new CdcConsumer(broker, new FakeBlobStore(), new CdcConsumerOptions
        {
            SubscriptionName = "orders-sub",
            OnAlert = alerts.Add,
        });
        var missing = await missingConsumer.HandleDeliveryAsync(BloodFixtures.Delivery(refBody, tag: 22));
        Assert.That(missing.Settlement, Is.EqualTo(CdcSettlement.Retry));
        Assert.That(alerts, Has.Count.EqualTo(1));
        Assert.That(broker.Acked, Is.Empty);
        Assert.That(broker.Nacked[^1].Item1, Is.EqualTo(22ul));
        Assert.That(broker.Nacked[^1].Item2, Is.False);
    }

    [Test]
    public async Task Consumer_settles_stale_delivery_on_its_originating_connection_not_current()
    {
        var broker = new FakeBroker();
        var store = new FakeBlobStore();
        var (env, _, _) = BloodFixtures.InlineEnvelope();
        var body = System.Text.Encoding.UTF8.GetBytes(env.Json());

        // Real Connection objects with the two broker generations; only the consumer's
        // settlement target matters here, so a bare loopback handshake broker suffices.
        await using var transport = new TestBroker();
        var connectionOptions = new ConnectionOptions
        {
            Host = "127.0.0.1",
            Port = transport.Port,
            Name = "cdc-tag-test",
            Token = "test",
        };
        await using var connectionA = await Connection.ConnectAsync(connectionOptions);
        await using var connectionB = await Connection.ConnectAsync(connectionOptions);
        broker.CurrentConnection = connectionB;

        var consumer = new CdcConsumer(broker, store, new CdcConsumerOptions
        {
            SubscriptionName = "orders-sub",
            MaxConcurrentDeliveries = 4,
        });
        var staleStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStale = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var currentDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        await consumer.StartAsync(new[] { "cdc.siscred.orders" }, async (_, _) =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                staleStarted.TrySetResult();
                await releaseStale.Task.ConfigureAwait(false);
            }
            else
            {
                currentDone.TrySetResult();
            }
        });

        static async Task WaitUntil(Func<bool> condition, string what)
        {
            var until = DateTime.UtcNow.AddSeconds(5);
            while (!condition())
            {
                if (DateTime.UtcNow > until)
                {
                    throw new TimeoutException($"timed out waiting for {what}");
                }
                await Task.Delay(10).ConfigureAwait(false);
            }
        }

        // Generation A delivered tag 1; the broker reconnects and generation B restarts tags at 1.
        broker.Deliver(connectionA, BloodFixtures.Delivery(body, tag: 1));
        await staleStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        broker.CurrentConnection = connectionB;
        broker.Deliver(connectionB, BloodFixtures.Delivery(body, tag: 1));
        await currentDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await WaitUntil(() => broker.AckCount(connectionB, 1) == 1, "current delivery ack on B");

        // The stale delivery finishes after B is current: it must not ACK tag 1 on B a second time.
        releaseStale.TrySetResult();
        await WaitUntil(() => broker.AckCount(connectionA, 1) == 1, "stale delivery ack on A");
        await Task.Delay(100);
        Assert.That(broker.AckCount(connectionA, 1), Is.EqualTo(1));
        Assert.That(broker.AckCount(connectionB, 1), Is.EqualTo(1));
    }

    [Test]
    public async Task Shared_consumer_batches_ref_hydration_mget_and_acks()
    {
        var broker = new FakeBroker();
        var store = new FakeBlobStore();
        await using var transport = new TestBroker();
        var connectionOptions = new ConnectionOptions
        {
            Host = "127.0.0.1",
            Port = transport.Port,
            Name = "cdc-batch-test",
            Token = "test",
        };
        await using var connection = await Connection.ConnectAsync(connectionOptions);
        var consumer = new CdcConsumer(broker, store, new CdcConsumerOptions
        {
            SubscriptionName = "orders-sub",
            BatchSize = 8,
            BatchLinger = TimeSpan.FromMilliseconds(40),
            MaxConcurrentDeliveries = 4,
        });
        var seen = 0;
        await consumer.StartAsync(new[] { "cdc.siscred.orders" }, (_, _) =>
        {
            Interlocked.Increment(ref seen);
            return Task.CompletedTask;
        });

        const int count = 8;
        for (var i = 0; i < count; i++)
        {
            var (env, key, root, chunks) = BloodFixtures.RefEnvelope(eventId: i.ToString("x32"));
            BloodFixtures.Store(store, env, key, root, chunks);
            var body = System.Text.Encoding.UTF8.GetBytes(env.Json());
            broker.Deliver(connection, BloodFixtures.Delivery(body, tag: (ulong)(i + 1)));
        }
        await WaitUntil(() => broker.AckTotal == count, "all batched acks");
        Assert.That(Interlocked.CompareExchange(ref seen, 0, 0), Is.EqualTo(count));
        Assert.That(store.MGetCalls, Is.EqualTo(1));
        Assert.That(store.MGetBatches, Has.Count.EqualTo(1));
        Assert.That(store.MGetBatches[0], Has.Count.EqualTo(count));
        Assert.That(broker.AckManyCalls, Is.Not.Empty);
        Assert.That(broker.AckManyCalls.SelectMany(tags => tags).Count(), Is.EqualTo(count));
        await consumer.StopAsync();
    }

    private static async Task WaitUntil(Func<bool> condition, string what, int timeoutMs = 5000)
    {
        var until = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!condition())
        {
            if (DateTime.UtcNow > until)
            {
                throw new TimeoutException($"timed out waiting for {what}");
            }
            await Task.Delay(10).ConfigureAwait(false);
        }
    }

    [Test]
    public async Task Ordered_mode_runs_deliveries_sequentially_in_delivery_order()
    {
        var broker = new FakeBroker();
        var store = new FakeBlobStore();
        await using var transport = new TestBroker();
        var options = new ConnectionOptions
        {
            Host = "127.0.0.1",
            Port = transport.Port,
            Name = "ordered-test",
            Token = "test",
        };
        await using var connection = await Connection.ConnectAsync(options);

        var bodies = Enumerable.Range(1, 4)
            .Select(i => System.Text.Encoding.UTF8.GetBytes(
                BloodFixtures.InlineEnvelope(eventId: i.ToString("x32")).Envelope.Json()))
            .ToArray();
        var consumer = new CdcConsumer(broker, store, new CdcConsumerOptions
        {
            SubscriptionName = "ordered-sub",
            Mode = Mode.Ordered,
            MaxConcurrentDeliveries = 8,
        });
        var active = 0;
        var maxActive = 0;
        var completed = 0;
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var seen = new List<string>();
        var seenLock = new object();

        await consumer.StartAsync(new[] { "cdc.siscred.orders" }, async (change, _) =>
        {
            var current = Interlocked.Increment(ref active);
            lock (seenLock)
            {
                if (current > maxActive) maxActive = current;
                seen.Add(change.Envelope.EventId);
            }
            if (Interlocked.Increment(ref completed) == 1)
            {
                firstStarted.TrySetResult();
                await releaseFirst.Task.ConfigureAwait(false);
            }
            Interlocked.Decrement(ref active);
            if (Volatile.Read(ref completed) == bodies.Length)
            {
                allDone.TrySetResult();
            }
        });

        for (var i = 0; i < bodies.Length; i++)
        {
            broker.Deliver(connection, BloodFixtures.Delivery(bodies[i], tag: (ulong)(i + 1)));
        }
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(100);
        Assert.That(maxActive, Is.EqualTo(1));
        Assert.That(seen, Has.Count.EqualTo(1));

        releaseFirst.TrySetResult();
        await allDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await WaitUntil(() => broker.AckTotal == bodies.Length, "all ordered acks");
        Assert.That(maxActive, Is.EqualTo(1));
        Assert.That(seen, Is.EqualTo(new[] { "00000000000000000000000000000001", "00000000000000000000000000000002", "00000000000000000000000000000003", "00000000000000000000000000000004" }));
        await consumer.StopAsync();
    }

    [Test]
    public async Task StopAsync_waits_for_in_flight_delivery_then_disposes_slots_idempotently()
    {
        var broker = new FakeBroker();
        var store = new FakeBlobStore();
        await using var transport = new TestBroker();
        var options = new ConnectionOptions
        {
            Host = "127.0.0.1",
            Port = transport.Port,
            Name = "stop-drain-test",
            Token = "test",
        };
        await using var connection = await Connection.ConnectAsync(options);
        var (env, _, _) = BloodFixtures.InlineEnvelope();
        var body = System.Text.Encoding.UTF8.GetBytes(env.Json());
        var consumer = new CdcConsumer(broker, store, new CdcConsumerOptions
        {
            SubscriptionName = "stop-sub",
            MaxConcurrentDeliveries = 4,
        });
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await consumer.StartAsync(new[] { "cdc.siscred.orders" }, async (_, _) =>
        {
            entered.TrySetResult();
            await release.Task.ConfigureAwait(false);
        });

        broker.Deliver(connection, BloodFixtures.Delivery(body, tag: 7));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var stopping = consumer.StopAsync();
        await Task.Delay(100);
        Assert.That(stopping.IsCompleted, Is.False);
        Assert.That(broker.AckTotal, Is.Zero);
        Assert.That(consumer.DeliverySlotsDisposed, Is.False);

        release.TrySetResult();
        await stopping.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(broker.AckCount(connection, 7), Is.EqualTo(1));
        Assert.That(consumer.DeliverySlotsDisposed, Is.True);

        var second = consumer.StopAsync();
        Assert.That(second.IsCompletedSuccessfully, Is.True);
        await second;
        Assert.That(consumer.DeliverySlotsDisposed, Is.True);
    }

    [Test]
    public async Task StopAsync_before_Start_is_safe_and_idempotent()
    {
        var broker = new FakeBroker();
        var named = new CdcConsumer(broker, new FakeBlobStore(), new CdcConsumerOptions
        {
            SubscriptionName = "not-started",
        });
        await named.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
        await named.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(named.DeliverySlotsDisposed, Is.True);

        var unnamed = new CdcConsumer(broker, new FakeBlobStore(), new CdcConsumerOptions());
        await unnamed.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
        await unnamed.StopAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(unnamed.DeliverySlotsDisposed, Is.True);
    }
}
