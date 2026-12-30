using Arteria.Cdc;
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
}
