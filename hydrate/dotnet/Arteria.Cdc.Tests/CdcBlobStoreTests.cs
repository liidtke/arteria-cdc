using System.Diagnostics;
using StackExchange.Redis;
using NUnit.Framework;

namespace Arteria.Cdc.Tests;

public class CdcBlobStoreTests
{
    private sealed class FakeRedisConnection : IRedisBlobConnection
    {
        private int _disposeCount;
        private int _getCalls;
        private int _mgetCalls;

        public bool IsConnected { get; set; } = true;
        public Func<string, Task<byte[]?>> OnGet { get; set; } =
            _ => Task.FromResult<byte[]?>(null);
        public Func<IReadOnlyList<string>, Task<IReadOnlyList<byte[]?>>> OnGetMany { get; set; } =
            keys => Task.FromResult<IReadOnlyList<byte[]?>>(new byte[]?[keys.Count]);

        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public int GetCalls => Volatile.Read(ref _getCalls);
        public int MGetCalls => Volatile.Read(ref _mgetCalls);

        public Task<byte[]?> GetAsync(string key)
        {
            Interlocked.Increment(ref _getCalls);
            return OnGet(key);
        }

        public Task<IReadOnlyList<byte[]?>> GetManyAsync(IReadOnlyList<string> keys)
        {
            Interlocked.Increment(ref _mgetCalls);
            return OnGetMany(keys);
        }

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            return ValueTask.CompletedTask;
        }
    }

    private static RedisCdcBlobStore Store(
        FakeRedisConnection connection,
        TimeSpan? retryBackoff = null,
        TimeSpan? sustainedThreshold = null)
    {
        var expected = connection;
        return new RedisCdcBlobStore(
            new[] { "127.0.0.1:6379" },
            TimeSpan.FromMilliseconds(100),
            (options, _) =>
            {
                Assert.That(options.AbortOnConnectFail, Is.False);
                return Task.FromResult<IRedisBlobConnection>(expected);
            },
            sustainedThreshold,
            retryBackoff ?? TimeSpan.FromMilliseconds(1));
    }

    [Test]
    public async Task Transient_failure_retries_once_after_short_backoff_without_disposing_connection()
    {
        var calls = 0;
        var connection = new FakeRedisConnection();
        connection.OnGet = _ =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                return Task.FromException<byte[]?>(new IOException("stale socket reset"));
            }
            return Task.FromResult<byte[]?>(new byte[] { 1, 2, 3 });
        };
        var created = 0;
        await using var store = new RedisCdcBlobStore(
            new[] { "127.0.0.1:6379" },
            TimeSpan.FromMilliseconds(100),
            (options, _) =>
            {
                Assert.That(options.AbortOnConnectFail, Is.False);
                created++;
                return Task.FromResult<IRedisBlobConnection>(connection);
            },
            retryBackoff: TimeSpan.FromMilliseconds(30));

        var watch = Stopwatch.StartNew();
        var value = await store.GetAsync("cdc:key");
        watch.Stop();

        Assert.That(value, Is.EqualTo(new byte[] { 1, 2, 3 }));
        Assert.That(calls, Is.EqualTo(2));
        Assert.That(created, Is.EqualTo(1));
        Assert.That(connection.DisposeCount, Is.Zero);
        Assert.That(watch.Elapsed, Is.GreaterThanOrEqualTo(TimeSpan.FromMilliseconds(20)));
    }

    [Test]
    public async Task Transient_failure_rotates_to_next_endpoint_and_keeps_previous_for_reconnect()
    {
        var bad = new FakeRedisConnection
        {
            OnGet = _ => Task.FromException<byte[]?>(new TimeoutException("kv timeout")),
        };
        var good = new FakeRedisConnection
        {
            OnGet = _ => Task.FromResult<byte[]?>(new byte[] { 9 }),
        };
        var created = 0;
        await using var store = new RedisCdcBlobStore(
            new[] { "127.0.0.1:6379", "127.0.0.1:6380" },
            TimeSpan.FromMilliseconds(100),
            (_, _) =>
            {
                var next = Interlocked.Increment(ref created);
                return Task.FromResult<IRedisBlobConnection>(next == 1 ? bad : good);
            },
            retryBackoff: TimeSpan.FromMilliseconds(1));

        var first = await store.GetAsync("k");
        Assert.That(first, Is.EqualTo(new byte[] { 9 }));
        Assert.That(bad.GetCalls, Is.EqualTo(1));
        Assert.That(good.GetCalls, Is.EqualTo(1));
        Assert.That(bad.DisposeCount, Is.Zero);

        var second = await store.GetAsync("k2");
        Assert.That(second, Is.EqualTo(new byte[] { 9 }));
        Assert.That(good.GetCalls, Is.EqualTo(2));
        Assert.That(bad.GetCalls, Is.EqualTo(1));
        Assert.That(created, Is.EqualTo(2));
    }

    [Test]
    public async Task Sustained_disconnect_replaces_multiplexer_without_disposing_in_flight_operation()
    {
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource<byte[]?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var oldConnection = new FakeRedisConnection();
        oldConnection.OnGet = _ =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                firstEntered.TrySetResult();
                return releaseFirst.Task;
            }
            return Task.FromException<byte[]?>(new TimeoutException("kv down"));
        };
        var newConnection = new FakeRedisConnection
        {
            OnGet = _ => Task.FromResult<byte[]?>(new byte[] { 7 }),
        };
        var created = 0;
        await using var store = new RedisCdcBlobStore(
            new[] { "127.0.0.1:6379" },
            TimeSpan.FromMilliseconds(100),
            (_, _) =>
            {
                var next = Interlocked.Increment(ref created);
                return Task.FromResult<IRedisBlobConnection>(next == 1 ? oldConnection : newConnection);
            },
            sustainedDisconnectThreshold: TimeSpan.FromMilliseconds(50),
            retryBackoff: TimeSpan.FromMilliseconds(1));

        var inFlight = store.GetAsync("first").AsTask();
        await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        oldConnection.IsConnected = false;

        // Observe the disconnect and let the short retry path fail while it is not yet sustained.
        await Assert.ThrowsAsync<CdcTransientException>(async () => await store.GetAsync("probe"));
        Assert.That(created, Is.EqualTo(1));
        Assert.That(oldConnection.DisposeCount, Is.Zero);

        await Task.Delay(70);
        var fresh = await store.GetAsync("second");
        Assert.That(fresh, Is.EqualTo(new byte[] { 7 }));
        Assert.That(created, Is.EqualTo(2));
        // The first operation still holds a lease on the old multiplexer; it must stay alive.
        Assert.That(oldConnection.DisposeCount, Is.Zero);

        releaseFirst.TrySetResult(new byte[] { 1 });
        Assert.That(await inFlight, Is.EqualTo(new byte[] { 1 }));
        var until = DateTime.UtcNow.AddSeconds(5);
        while (oldConnection.DisposeCount == 0 && DateTime.UtcNow < until)
        {
            await Task.Delay(10);
        }
        Assert.That(oldConnection.DisposeCount, Is.EqualTo(1));
    }

    [Test]
    public async Task GetMany_returns_values_in_order_and_honors_cancellation()
    {
        var connection = new FakeRedisConnection
        {
            OnGetMany = keys =>
            {
                var result = new byte[]?[keys.Count];
                result[0] = new byte[] { 4 };
                return Task.FromResult<IReadOnlyList<byte[]?>>(result);
            },
        };
        await using var store = Store(connection);
        var values = await store.GetManyAsync(new[] { "a", "b" });
        Assert.That(values[0], Is.EqualTo(new byte[] { 4 }));
        Assert.That(values[1], Is.Null);
        Assert.That(connection.MGetCalls, Is.EqualTo(1));

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var never = new TaskCompletionSource<IReadOnlyList<byte[]?>>(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.OnGetMany = _ =>
        {
            started.TrySetResult();
            return never.Task;
        };
        using var cts = new CancellationTokenSource();
        var pending = store.GetManyAsync(new[] { "a", "b" }, cts.Token).AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cts.Cancel();
        var cancelled = await Assert.CatchAsync<OperationCanceledException>(async () =>
            await pending.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.That(cancelled, Is.Not.Null);
    }

    [Test]
    public async Task DisposeAsync_is_idempotent_and_disposes_multiplexer_once()
    {
        var connection = new FakeRedisConnection
        {
            OnGet = _ => Task.FromResult<byte[]?>(new byte[] { 1 }),
        };
        var store = Store(connection);
        Assert.That(await store.GetAsync("k"), Is.EqualTo(new byte[] { 1 }));
        await store.DisposeAsync();
        await store.DisposeAsync();
        Assert.That(connection.DisposeCount, Is.EqualTo(1));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await store.GetAsync("k"));
    }
}
