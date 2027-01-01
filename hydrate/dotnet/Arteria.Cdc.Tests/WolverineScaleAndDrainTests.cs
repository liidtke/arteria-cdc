using System.Security.Cryptography;
using System.Text;
using Arteria.Cdc;
using Arteria.Wire;
using Arteria.Wolverine;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NUnit.Framework;
using Wolverine;

namespace Arteria.Cdc.Tests;

public sealed class SharedCdcRow
{
    public long Id { get; set; }
    public string? Status { get; set; }
}

public sealed class SharedCdcSink
{
    private readonly object _lock = new();
    private readonly List<CdcChange<SharedCdcRow>> _received = new();

    public IReadOnlyList<CdcChange<SharedCdcRow>> Received
    {
        get
        {
            lock (_lock)
            {
                return _received.ToArray();
            }
        }
    }

    public void Add(CdcChange<SharedCdcRow> change)
    {
        lock (_lock)
        {
            _received.Add(change);
        }
    }
}

public sealed class SharedCdcHandler
{
    private readonly SharedCdcSink _sink;

    public SharedCdcHandler(SharedCdcSink sink)
    {
        _sink = sink;
    }

    public Task Handle(CdcChange<SharedCdcRow> change, CancellationToken ct)
    {
        _sink.Add(change);
        return Task.CompletedTask;
    }
}

public sealed class BlockingCdcSink
{
    private int _entered;

    public TaskCompletionSource Release { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public int Entered => Volatile.Read(ref _entered);

    public void RecordEntered() => Interlocked.Increment(ref _entered);
}

public sealed class BlockingCdcHandler
{
    private readonly BlockingCdcSink _sink;

    public BlockingCdcHandler(BlockingCdcSink sink)
    {
        _sink = sink;
    }

    public async Task Handle(CdcChange<SharedCdcRow> change, CancellationToken ct)
    {
        _sink.RecordEntered();
        await _sink.Release.Task.ConfigureAwait(false);
    }
}

public class WolverineScaleAndDrainTests
{
    private static IHost BuildHost<TSink>(
        TestBroker broker,
        FakeBlobStore store,
        TSink sink,
        Action<ArteriaCdcOptions> configure,
        params Type[] handlers)
        where TSink : class
    {
        var builder = Host.CreateDefaultBuilder();
        builder.UseWolverine(opts =>
        {
            opts.ServiceName = "cdc-scale-test";
            opts.Discovery.DisableConventionalDiscovery();
            foreach (var handler in handlers)
            {
                opts.Discovery.IncludeType(handler);
            }
            opts.UseArteriaCdc(a =>
            {
                a.Client.Connection.Host = "127.0.0.1";
                a.Client.Connection.Port = broker.Port;
                a.Client.Connection.Name = "cdc-scale-test";
                a.Client.Connection.Token = "test";
                a.Hydrator = new CdcHydrator(store);
                configure(a);
            });
        });
        builder.ConfigureServices(services => services.AddSingleton(sink));
        return builder.Build();
    }

    private static CdcEnvelope InlineEnvelope(
        string source,
        string table,
        long id,
        string status,
        string? eventId = null)
    {
        var json =
            "{\"source\":\"" + source + "\",\"table\":\"" + table +
            "\",\"op\":\"u\",\"key\":\"id=i:" + id +
            "\",\"position\":{\"kind\":\"sql_server\",\"lsn\":\"0000000000000001\",\"seqval\":\"0000000000000001\"},\"schema\":[" +
            "{\"name\":\"id\",\"type_name\":\"int\",\"nullable\":false,\"primary_key\":true,\"ordinal\":0}," +
            "{\"name\":\"status\",\"type_name\":\"nvarchar(32)\",\"nullable\":false,\"primary_key\":false,\"ordinal\":1}]," +
            "\"before\":[{\"Int\":{\"0\":" + id + "}},{\"Text\":{\"0\":\"open-" + status + "\"}}]," +
            "\"after\":[{\"Int\":{\"0\":" + id + "}},{\"Text\":{\"0\":\"" + status + "\"}}]," +
            "\"ts_ms\":1700000000000}";
        var raw = Encoding.UTF8.GetBytes(json);
        var header = new BlobHeaderData(1, 0, 0, (uint)raw.Length, 0, 0, SHA256.HashData(raw));
        var blob = header.ToBytes().Concat(raw).ToArray();
        return new CdcEnvelope
        {
            V = 1,
            Source = source,
            Table = table,
            Op = CdcOp.Update,
            Key = $"id=i:{id}",
            EventId = eventId ?? Guid.NewGuid().ToString("N"),
            Payload = new CdcPayload
            {
                Mode = CdcPayloadMode.Inline,
                Blob = Convert.ToHexString(blob).ToLowerInvariant(),
            },
        };
    }

    private static Delivery DeliveryFor(
        string subscription,
        string topic,
        CdcEnvelope envelope,
        ulong tag)
    {
        return new Delivery(
            tag,
            subscription,
            topic,
            0,
            1,
            1,
            1_700_000_000_000,
            Id.New(),
            envelope.Key,
            Array.Empty<Header>(),
            Encoding.UTF8.GetBytes(envelope.Json()));
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string what, int timeoutMs = 10_000)
    {
        var until = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!condition())
        {
            if (DateTime.UtcNow > until)
            {
                throw new TimeoutException($"timed out waiting for {what}");
            }
            await Task.Delay(20).ConfigureAwait(false);
        }
    }

    [Test]
    public async Task Shared_dto_type_tables_are_both_subscribed_and_delivered()
    {
        await using var broker = new TestBroker();
        var store = new FakeBlobStore();
        var sink = new SharedCdcSink();
        using var host = BuildHost(
            broker,
            store,
            sink,
            a =>
            {
                a.SubscriptionName = "shared-sub";
                a.MapTable<SharedCdcRow>("dbo", "orders_a");
                a.MapTable<SharedCdcRow>("dbo", "orders_b");
            },
            typeof(SharedCdcHandler));
        await host.StartAsync();
        try
        {
            await WaitUntilAsync(
                () => broker.Received.OfType<Subscribe>().Any(s => s.Subscription == "shared-sub"),
                "shared subscription");
            var declared = broker.Received.OfType<DeclareSubscription>()
                .Single(d => d.Name == "shared-sub");
            Assert.That(
                declared.Topics,
                Is.EquivalentTo(new[] { "cdc.dbo.orders_a", "cdc.dbo.orders_b" }));

            await broker.SendDeliveryAsync(DeliveryFor(
                "shared-sub",
                "cdc.dbo.orders_a",
                InlineEnvelope("dbo", "orders_a", 11, "a-paid"),
                tag: 101));
            await broker.SendDeliveryAsync(DeliveryFor(
                "shared-sub",
                "cdc.dbo.orders_b",
                InlineEnvelope("dbo", "orders_b", 22, "b-shipped"),
                tag: 102));

            await WaitUntilAsync(() => sink.Received.Count >= 2, "both shared-DTO deliveries");
            var received = sink.Received;
            var a = received.Single(c => c.Table == "orders_a");
            var b = received.Single(c => c.Table == "orders_b");
            Assert.That(a.After!.Id, Is.EqualTo(11));
            Assert.That(a.After.Status, Is.EqualTo("a-paid"));
            Assert.That(b.After!.Id, Is.EqualTo(22));
            Assert.That(b.After.Status, Is.EqualTo("b-shipped"));
            await broker.WaitAsync(
                () => broker.Acked.Contains(101) && broker.Acked.Contains(102),
                "both shared-DTO acks");
            Assert.That(broker.Nacked, Is.Empty);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Test]
    public async Task MapTables_shards_shared_dto_across_named_subscriptions()
    {
        await using var broker = new TestBroker();
        var store = new FakeBlobStore();
        var sink = new SharedCdcSink();
        using var host = BuildHost(
            broker,
            store,
            sink,
            a =>
            {
                a.SubscriptionName = "unused-default";
                a.MapTables<SharedCdcRow>(
                    "dbo",
                    new[] { "critical_orders" },
                    "cdc-critical",
                    s =>
                    {
                        s.Credit = 7;
                        s.Mode = Mode.Ordered;
                    });
                a.MapTables<SharedCdcRow>(
                    "dbo",
                    new[] { "bulk_orders_a", "bulk_orders_b" },
                    "cdc-bulk",
                    s => s.Credit = 3);
            },
            typeof(SharedCdcHandler));
        await host.StartAsync();
        try
        {
            await WaitUntilAsync(
                () => broker.Received.OfType<Subscribe>().Select(s => s.Subscription)
                    .OrderBy(s => s, StringComparer.Ordinal)
                    .SequenceEqual(new[] { "cdc-bulk", "cdc-critical" }),
                "both sharded subscriptions");
            var declarations = broker.Received.OfType<DeclareSubscription>().ToList();
            var critical = declarations.Single(d => d.Name == "cdc-critical");
            var bulk = declarations.Single(d => d.Name == "cdc-bulk");
            Assert.That(critical.Topics, Is.EqualTo(new[] { "cdc.dbo.critical_orders" }));
            Assert.That(
                bulk.Topics,
                Is.EqualTo(new[] { "cdc.dbo.bulk_orders_a", "cdc.dbo.bulk_orders_b" }));
            Assert.That(critical.Mode, Is.EqualTo(Mode.Ordered));
            Assert.That(bulk.Mode, Is.EqualTo(Mode.Shared));
            var subscriptions = broker.Received.OfType<Subscribe>().ToList();
            Assert.That(subscriptions.Single(s => s.Subscription == "cdc-critical").Credit, Is.EqualTo(7u));
            Assert.That(subscriptions.Single(s => s.Subscription == "cdc-bulk").Credit, Is.EqualTo(3u));

            await broker.SendDeliveryAsync(DeliveryFor(
                "cdc-critical",
                "cdc.dbo.critical_orders",
                InlineEnvelope("dbo", "critical_orders", 1, "critical"),
                tag: 111));
            await broker.SendDeliveryAsync(DeliveryFor(
                "cdc-bulk",
                "cdc.dbo.bulk_orders_b",
                InlineEnvelope("dbo", "bulk_orders_b", 2, "bulk"),
                tag: 112));

            await WaitUntilAsync(() => sink.Received.Count >= 2, "both sharded deliveries");
            Assert.That(
                sink.Received.Select(c => c.Table),
                Is.EquivalentTo(new[] { "critical_orders", "bulk_orders_b" }));
            await broker.WaitAsync(
                () => broker.Acked.Contains(111) && broker.Acked.Contains(112),
                "both sharded acks");
            Assert.That(broker.Nacked, Is.Empty);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Test]
    public async Task Topic_declarations_run_in_parallel_bounded_by_DeclarationConcurrency()
    {
        await using var broker = new TestBroker { DispatchDeclarationsConcurrently = true };
        var active = 0;
        var max = 0;
        broker.BeforeReply = async body =>
        {
            if (body is not DeclareTopic)
            {
                return;
            }
            var current = Interlocked.Increment(ref active);
            int observed;
            do
            {
                observed = Volatile.Read(ref max);
                if (current <= observed)
                {
                    break;
                }
            }
            while (Interlocked.CompareExchange(ref max, current, observed) != observed);
            await Task.Delay(120).ConfigureAwait(false);
            Interlocked.Decrement(ref active);
        };
        var store = new FakeBlobStore();
        var sink = new SharedCdcSink();
        var tables = Enumerable.Range(0, 12).Select(i => $"table_{i}").ToArray();
        using var host = BuildHost(
            broker,
            store,
            sink,
            a =>
            {
                a.SubscriptionName = "parallel-sub";
                a.DeclarationConcurrency = 4;
                a.MapTables<SharedCdcRow>("dbo", tables);
            },
            typeof(SharedCdcHandler));
        await host.StartAsync();
        try
        {
            Assert.That(Volatile.Read(ref max), Is.GreaterThan(1));
            Assert.That(Volatile.Read(ref max), Is.LessThanOrEqualTo(4));
            Assert.That(broker.Received.OfType<DeclareTopic>().Count(), Is.EqualTo(tables.Length));
            var declared = broker.Received.OfType<DeclareSubscription>()
                .Single(d => d.Name == "parallel-sub");
            Assert.That(
                declared.Topics,
                Is.EquivalentTo(tables.Select(t => $"cdc.dbo.{t}")));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Test]
    public async Task StopAsync_waits_for_in_flight_handlers_and_their_acks()
    {
        await using var broker = new TestBroker();
        var store = new FakeBlobStore();
        var sink = new BlockingCdcSink();
        using var host = BuildHost(
            broker,
            store,
            sink,
            a =>
            {
                a.SubscriptionName = "drain-sub";
                a.ShutdownTimeout = TimeSpan.FromSeconds(10);
                a.MapTable<SharedCdcRow>("dbo", "orders_a");
            },
            typeof(BlockingCdcHandler));
        await host.StartAsync();
        try
        {
            await WaitUntilAsync(
                () => broker.Received.OfType<Subscribe>().Any(s => s.Subscription == "drain-sub"),
                "drain subscription");
            await broker.SendDeliveryAsync(DeliveryFor(
                "drain-sub",
                "cdc.dbo.orders_a",
                InlineEnvelope("dbo", "orders_a", 31, "one"),
                tag: 201));
            await broker.SendDeliveryAsync(DeliveryFor(
                "drain-sub",
                "cdc.dbo.orders_a",
                InlineEnvelope("dbo", "orders_a", 32, "two"),
                tag: 202));
            await WaitUntilAsync(() => sink.Entered >= 2, "both handlers in flight");

            var stopping = host.StopAsync();
            await Task.Delay(150);
            Assert.That(stopping.IsCompleted, Is.False, "StopAsync returned before in-flight handlers drained");
            Assert.That(broker.Acked, Is.Empty);
            Assert.That(broker.Nacked, Is.Empty);

            sink.Release.TrySetResult();
            await stopping.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.That(broker.Acked, Does.Contain(201));
            Assert.That(broker.Acked, Does.Contain(202));
            Assert.That(broker.Nacked, Is.Empty);
        }
        finally
        {
            sink.Release.TrySetResult();
            await host.StopAsync();
        }
    }

    [Test]
    public async Task StopAsync_timeout_blocks_late_settlement_on_disposed_client()
    {
        await using var broker = new TestBroker();
        var store = new FakeBlobStore();
        var sink = new BlockingCdcSink();
        using var host = BuildHost(
            broker,
            store,
            sink,
            a =>
            {
                a.SubscriptionName = "timeout-sub";
                a.ShutdownTimeout = TimeSpan.FromMilliseconds(300);
                a.MapTable<SharedCdcRow>("dbo", "orders_a");
            },
            typeof(BlockingCdcHandler));
        await host.StartAsync();
        try
        {
            await WaitUntilAsync(
                () => broker.Received.OfType<Subscribe>().Any(s => s.Subscription == "timeout-sub"),
                "timeout subscription");
            await broker.SendDeliveryAsync(DeliveryFor(
                "timeout-sub",
                "cdc.dbo.orders_a",
                InlineEnvelope("dbo", "orders_a", 41, "slow"),
                tag: 301));
            await WaitUntilAsync(() => sink.Entered >= 1, "blocked handler");

            var stopping = host.StopAsync();
            // The listener's 300 ms shutdown timeout returns while the handler is still blocked;
            // releasing it afterwards must not settle on the client that shutdown disposed.
            await Task.Delay(800);
            sink.Release.TrySetResult();
            await stopping.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Delay(200);
            Assert.That(broker.Acked, Does.Not.Contain(301));
            Assert.That(broker.Nacked, Is.Empty);
        }
        finally
        {
            sink.Release.TrySetResult();
            await host.StopAsync();
        }
    }
}
