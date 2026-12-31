using System.Text.Json;
using Arteria.Cdc;
using Arteria.Wire;
using Arteria.Wolverine;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NUnit.Framework;
using Wolverine;

namespace Arteria.Cdc.Tests;

public sealed class OrderRowSink
{
    public List<CdcChange<OrderRow>> Received { get; } = new();
    public TaskCompletionSource<CdcChange<OrderRow>> First { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}

public sealed class CdcOrderHandler
{
    private readonly OrderRowSink _sink;

    public CdcOrderHandler(OrderRowSink sink)
    {
        _sink = sink;
    }

    public Task Handle(CdcChange<OrderRow> change, CancellationToken ct)
    {
        lock (_sink.Received)
        {
            _sink.Received.Add(change);
        }
        _sink.First.TrySetResult(change);
        return Task.CompletedTask;
    }
}

public class WolverineCdcTests
{
    private static IHost BuildHost(
        TestBroker broker,
        OrderRowSink sink,
        FakeBlobStore store,
        Func<CdcEnvelope, bool>? shouldHydrate = null,
        Action<CdcBlobFailure>? onAlert = null,
        bool deadLetterOnMissing = false)
    {
        var builder = Host.CreateDefaultBuilder();
        builder.UseWolverine(opts =>
        {
            opts.ServiceName = "cdc-consumer-test";
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery.IncludeType<CdcOrderHandler>();
            opts.UseArteriaCdc(a =>
            {
                a.SubscriptionName = "orders-sub";
                a.Client.Connection.Host = "127.0.0.1";
                a.Client.Connection.Port = broker.Port;
                a.Client.Connection.Name = "cdc-test";
                a.Client.Connection.Token = "test";
                a.Hydrator = new CdcHydrator(store, new CdcHydratorOptions
                {
                    ShouldHydrate = shouldHydrate,
                    OnAlert = onAlert,
                    DeadLetterOnMissingBlob = deadLetterOnMissing,
                });
                a.DeadLetterOnMissingBlob = deadLetterOnMissing;
                a.MapTable<OrderRow>("siscred", "orders");
            });
        });
        builder.ConfigureServices(services => services.AddSingleton(sink));
        return builder.Build();
    }

    [Test]
    public async Task UseArteriaCdc_hydrates_and_dispatches_typed_change_then_acks()
    {
        await using var broker = new TestBroker();
        var store = new FakeBlobStore();
        var (env, key, root, chunks) = BloodFixtures.RefEnvelope();
        BloodFixtures.Store(store, env, key, root, chunks);
        var sink = new OrderRowSink();
        using var host = BuildHost(broker, sink, store);
        await host.StartAsync();
        try
        {
            await broker.WaitAsync(
                () => broker.Received.OfType<Subscribe>().Any(s => s.Subscription == "orders-sub"),
                "subscription");
            await broker.SendDeliveryAsync(BloodFixtures.Delivery(System.Text.Encoding.UTF8.GetBytes(env.Json()), tag: 77));

            var received = await sink.First.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(received.Source, Is.EqualTo("siscred"));
            Assert.That(received.Table, Is.EqualTo("orders"));
            Assert.That(received.Op, Is.EqualTo(CdcOp.Update));
            Assert.That(received.After!.Id, Is.EqualTo(42));
            Assert.That(received.After.Status, Is.EqualTo("paid"));
            Assert.That(store.GetCalls, Is.EqualTo(1));
            await broker.WaitAsync(() => broker.Acked.Contains(77), "ack");
            Assert.That(broker.Nacked, Is.Empty);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Test]
    public async Task Redriven_delivery_topic_is_hydrated_and_dispatched_as_typed_change()
    {
        await using var broker = new TestBroker();
        var store = new FakeBlobStore();
        var (env, key, root, chunks) = BloodFixtures.RefEnvelope(chunked: true, chunkSize: 64);
        BloodFixtures.Store(store, env, key, root, chunks);
        var sink = new OrderRowSink();
        using var host = BuildHost(broker, sink, store);
        await host.StartAsync();
        try
        {
            await broker.WaitAsync(
                () => broker.Received.OfType<Subscribe>().Any(s => s.Subscription == "orders-sub"),
                "subscription");
            await broker.SendDeliveryAsync(BloodFixtures.Delivery(
                System.Text.Encoding.UTF8.GetBytes(env.Json()),
                tag: 78,
                topic: "$redrive.orders-sub"));

            var received = await sink.First.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(received.Source, Is.EqualTo("siscred"));
            Assert.That(received.After!.Id, Is.EqualTo(42));
            Assert.That(received.After.Status, Is.EqualTo("paid"));
            await broker.WaitAsync(() => broker.Acked.Contains(78), "redrive ack");
            Assert.That(broker.Nacked, Is.Empty);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Test]
    public async Task Pre_filter_acks_without_kv_or_dispatch_and_missing_blob_retries_with_alert()
    {
        await using var broker = new TestBroker();
        var store = new FakeBlobStore();
        var sink = new OrderRowSink();
        using var host = BuildHost(broker, sink, store, shouldHydrate: _ => false);
        await host.StartAsync();
        try
        {
            var (inline, _, _) = BloodFixtures.InlineEnvelope();
            await broker.WaitAsync(
                () => broker.Received.OfType<Subscribe>().Any(s => s.Subscription == "orders-sub"),
                "subscription");
            await broker.SendDeliveryAsync(BloodFixtures.Delivery(System.Text.Encoding.UTF8.GetBytes(inline.Json()), tag: 81));
            await broker.WaitAsync(() => broker.Acked.Contains(81), "skip ack");
            Assert.That(sink.Received, Is.Empty);
            Assert.That(store.GetCalls, Is.Zero);
            Assert.That(store.MGetCalls, Is.Zero);
        }
        finally
        {
            await host.StopAsync();
        }

        await using var broker2 = new TestBroker();
        var alerts = new List<CdcBlobFailure>();
        var sink2 = new OrderRowSink();
        var store2 = new FakeBlobStore();
        using var host2 = BuildHost(broker2, sink2, store2, onAlert: alerts.Add);
        await host2.StartAsync();
        try
        {
            var (missing, _, _, _) = BloodFixtures.RefEnvelope();
            await broker2.WaitAsync(
                () => broker2.Received.OfType<Subscribe>().Any(s => s.Subscription == "orders-sub"),
                "subscription");
            await broker2.SendDeliveryAsync(BloodFixtures.Delivery(System.Text.Encoding.UTF8.GetBytes(missing.Json()), tag: 82));
            await broker2.WaitAsync(() => broker2.Nacked.Any(n => n.Tag == 82), "missing nack");
            Assert.That(alerts, Has.Count.EqualTo(1));
            Assert.That(broker2.Acked, Does.Not.Contain(82));
            Assert.That(broker2.Nacked.Single().Dead, Is.False);
        }
        finally
        {
            await host2.StopAsync();
        }
    }

    [Test]
    public async Task CdcChangeJson_serializes_row_fields_with_fidelity()
    {
        var store = new FakeBlobStore();
        var (inline, _, _) = BloodFixtures.InlineEnvelope();
        var hydrator = new CdcHydrator(store);
        var change = await hydrator.HydrateAsync(inline);

        var bytes = CdcChangeJson.Serialize(change, typeof(CdcChange<OrderRow>));
        using var doc = JsonDocument.Parse(bytes);
        var root = doc.RootElement;
        Assert.That(root.GetProperty("source").GetString(), Is.EqualTo("siscred"));
        Assert.That(root.GetProperty("table").GetString(), Is.EqualTo("orders"));
        Assert.That(root.GetProperty("op").GetString(), Is.EqualTo("u"));
        Assert.That(root.GetProperty("after").GetProperty("id").GetInt64(), Is.EqualTo(42));
        Assert.That(root.GetProperty("after").GetProperty("status").GetString(), Is.EqualTo("paid"));
        Assert.That(root.GetProperty("before").GetProperty("status").GetString(), Is.EqualTo("open"));

        var round = JsonSerializer.Deserialize<CdcChange<OrderRow>>(
            bytes, new JsonSerializerOptions(JsonSerializerDefaults.Web));
        Assert.That(round, Is.Not.Null);
        Assert.That(round!.After!.Id, Is.EqualTo(42));
        Assert.That(round.After.Status, Is.EqualTo("paid"));
        Assert.That(round.Before!.Status, Is.EqualTo("open"));
    }

    [Test]
    public async Task CdcConsumer_over_real_client_acks_after_handler()
    {
        await using var broker = new TestBroker();
        var store = new FakeBlobStore();
        var (inline, _, _) = BloodFixtures.InlineEnvelope();
        var client = new ArteriaClient(new ClientOptions
        {
            Connection = new ConnectionOptions
            {
                Host = "127.0.0.1",
                Port = broker.Port,
                Name = "cdc-real-client",
                Token = "test",
            },
        });
        var consumer = new CdcConsumer(client, store, new CdcConsumerOptions
        {
            SubscriptionName = "orders-sub",
        });
        var called = new TaskCompletionSource<HydratedChange>(TaskCreationOptions.RunContinuationsAsynchronously);
        await consumer.StartAsync(
            new[] { "cdc.siscred.orders" },
            (change, _) =>
            {
                called.TrySetResult(change);
                return Task.CompletedTask;
            });
        await broker.WaitAsync(
            () => broker.Received.OfType<Subscribe>().Any(s => s.Subscription == "orders-sub"),
            "subscription");
        await broker.SendDeliveryAsync(BloodFixtures.Delivery(System.Text.Encoding.UTF8.GetBytes(inline.Json()), tag: 90));
        var hydrated = await called.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(hydrated.Record.Table, Is.EqualTo("orders"));
        await broker.WaitAsync(() => broker.Acked.Contains(90), "real client ack");
        await client.DisposeAsync();
    }
}
