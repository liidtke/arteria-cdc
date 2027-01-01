using System.Collections.Concurrent;
using System.Net;
using StackExchange.Redis;

namespace Arteria.Cdc;

/// <summary>Read-only blob access used by consumers (GET and batched MGET; never deletes).</summary>
public interface ICdcBlobStore
{
    ValueTask<byte[]?> GetAsync(string key, CancellationToken ct = default);
    ValueTask<IReadOnlyList<byte[]?>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken ct = default);
}

/// <summary>Minimal read-only operation surface used by <see cref="RedisCdcBlobStore"/>.</summary>
internal interface IRedisBlobConnection : IAsyncDisposable
{
    bool IsConnected { get; }
    Task<byte[]?> GetAsync(string key);
    Task<IReadOnlyList<byte[]?>> GetManyAsync(IReadOnlyList<string> keys);
}

internal sealed class RedisMultiplexerBlobConnection : IRedisBlobConnection
{
    private readonly ConnectionMultiplexer _multiplexer;

    public RedisMultiplexerBlobConnection(ConnectionMultiplexer multiplexer)
    {
        _multiplexer = multiplexer;
    }

    public bool IsConnected => _multiplexer.IsConnected;

    public async Task<byte[]?> GetAsync(string key)
    {
        var value = await _multiplexer.GetDatabase().StringGetAsync(key).ConfigureAwait(false);
        return value.HasValue ? (byte[]?)value : null;
    }

    public async Task<IReadOnlyList<byte[]?>> GetManyAsync(IReadOnlyList<string> keys)
    {
        var redisKeys = keys.Select(k => (RedisKey)k).ToArray();
        RedisValue[] values = await _multiplexer.GetDatabase().StringGetAsync(redisKeys).ConfigureAwait(false);
        var result = new byte[]?[values.Length];
        for (var i = 0; i < values.Length; i++)
        {
            result[i] = values[i].HasValue ? (byte[]?)values[i] : null;
        }
        return result;
    }

    public async ValueTask DisposeAsync()
    {
        try { await _multiplexer.CloseAsync().ConfigureAwait(false); } catch { }
        try { _multiplexer.Dispose(); } catch { }
    }
}

/// <summary>
/// Consumer-side Kvrocks/Redis adapter over <see cref="StackExchange.Redis"/>. It keeps one
/// multiplexer per endpoint and rotates to the next endpoint when a command fails with a
/// connection, timeout or transient server error. StackExchange.Redis reconnects the multiplexer
/// natively (<c>AbortOnConnectFail = false</c>); a multiplexer is only retired after a sustained
/// disconnected state and is never disposed while an operation is still using it. Point it at the
/// Kvrocks replica; only GET/MGET are ever issued.
/// </summary>
public sealed class RedisCdcBlobStore : ICdcBlobStore, IAsyncDisposable
{
    private const int AttemptRounds = 2;
    private static readonly TimeSpan DefaultSustainedDisconnectThreshold = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan DefaultRetryBackoff = TimeSpan.FromMilliseconds(100);

    private readonly string[] _endpoints;
    private readonly TimeSpan _connectTimeout;
    private readonly TimeSpan _sustainedDisconnectThreshold;
    private readonly TimeSpan _retryBackoff;
    private readonly Func<ConfigurationOptions, CancellationToken, Task<IRedisBlobConnection>> _connectionFactory;
    private readonly EndpointSlot[] _slots;
    private readonly ConcurrentDictionary<Task, byte> _pendingDisposals = new();
    private int _cursor;
    private int _disposed;

    public RedisCdcBlobStore(string endpoint, TimeSpan? connectTimeout = null)
        : this(new[] { endpoint }, connectTimeout)
    {
    }

    public RedisCdcBlobStore(IEnumerable<string> endpoints, TimeSpan? connectTimeout = null)
        : this(endpoints, connectTimeout, DefaultConnectAsync, null, null)
    {
    }

    internal RedisCdcBlobStore(
        IEnumerable<string> endpoints,
        TimeSpan? connectTimeout,
        Func<ConfigurationOptions, CancellationToken, Task<IRedisBlobConnection>> connectionFactory,
        TimeSpan? sustainedDisconnectThreshold = null,
        TimeSpan? retryBackoff = null)
    {
        _endpoints = endpoints.Where(e => !string.IsNullOrWhiteSpace(e)).Select(e => e.Trim()).ToArray();
        if (_endpoints.Length == 0)
        {
            throw new ArgumentException("at least one KV endpoint is required", nameof(endpoints));
        }
        _connectTimeout = connectTimeout ?? TimeSpan.FromSeconds(5);
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _sustainedDisconnectThreshold = sustainedDisconnectThreshold ?? DefaultSustainedDisconnectThreshold;
        _retryBackoff = retryBackoff ?? DefaultRetryBackoff;
        _slots = new EndpointSlot[_endpoints.Length];
        for (var i = 0; i < _slots.Length; i++)
        {
            _slots[i] = new EndpointSlot();
        }
    }

    public async ValueTask<byte[]?> GetAsync(string key, CancellationToken ct = default)
    {
        return await ExecuteAsync(connection => connection.GetAsync(key), ct).ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyList<byte[]?>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken ct = default)
    {
        if (keys.Count == 0)
        {
            return Array.Empty<byte[]?>();
        }
        return await ExecuteAsync(connection => connection.GetManyAsync(keys), ct).ConfigureAwait(false);
    }

    private async Task<T> ExecuteAsync<T>(
        Func<IRedisBlobConnection, Task<T>> operation, CancellationToken ct)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new ObjectDisposedException(nameof(RedisCdcBlobStore));
        }
        Exception? last = null;
        var count = _endpoints.Length;
        for (var round = 0; round < AttemptRounds; round++)
        {
            if (round > 0)
            {
                ct.ThrowIfCancellationRequested();
                try
                {
                    await Task.Delay(_retryBackoff, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
            }
            var start = Volatile.Read(ref _cursor);
            for (var attempt = 0; attempt < count; attempt++)
            {
                ct.ThrowIfCancellationRequested();
                var index = (start + attempt) % count;
                EndpointLease lease;
                try
                {
                    lease = await AcquireAsync(index, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception e) when (IsTransient(e))
                {
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        throw new ObjectDisposedException(nameof(RedisCdcBlobStore));
                    }
                    last = e;
                    Volatile.Write(ref _cursor, (index + 1) % count);
                    continue;
                }
                try
                {
                    // WaitAsync(ct) also bounds operations that ignore cancellation internally.
                    var result = await operation(lease.Connection).WaitAsync(ct).ConfigureAwait(false);
                    Volatile.Write(ref _cursor, index);
                    return result;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception e) when (IsTransient(e))
                {
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        throw new ObjectDisposedException(nameof(RedisCdcBlobStore));
                    }
                    // Do not dispose the shared multiplexer on a transient error. StackExchange.Redis
                    // reconnects it itself; only a sustained disconnect retires it in AcquireAsync.
                    last = e;
                    Volatile.Write(ref _cursor, (index + 1) % count);
                }
                finally
                {
                    lease.Dispose();
                }
            }
        }
        throw new CdcTransientException(
            $"all {count} KV endpoint(s) failed: {last?.Message ?? "unknown error"}", last);
    }

    private async Task<EndpointLease> AcquireAsync(int index, CancellationToken ct)
    {
        var slot = _slots[index];
        var pooled = slot.TryAcquire(_sustainedDisconnectThreshold, DateTime.UtcNow.Ticks);
        if (pooled is not null)
        {
            return new EndpointLease(pooled);
        }

        await slot.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(RedisCdcBlobStore));
            }
            pooled = slot.TryAcquire(_sustainedDisconnectThreshold, DateTime.UtcNow.Ticks);
            if (pooled is not null)
            {
                return new EndpointLease(pooled);
            }

            // Either no multiplexer exists yet or the existing one has been disconnected for a
            // sustained period. Swap it out and retire it; retirement waits for in-flight leases
            // to release before disposing the multiplexer.
            var retired = slot.TakeForReplacement();
            if (retired is not null)
            {
                TrackDisposal(retired.Retire());
            }

            var options = ParseEndpoint(_endpoints[index]);
            Configure(options);
            var connection = await _connectionFactory(options, ct).ConfigureAwait(false);
            if (Volatile.Read(ref _disposed) != 0)
            {
                try { await connection.DisposeAsync().ConfigureAwait(false); } catch { }
                throw new ObjectDisposedException(nameof(RedisCdcBlobStore));
            }
            var fresh = slot.Install(connection);
            return new EndpointLease(fresh);
        }
        finally
        {
            slot.Gate.Release();
        }
    }

    private void Configure(ConfigurationOptions options)
    {
        // Let StackExchange.Redis keep the multiplexer alive and reconnect on its own instead of
        // tearing it down (and racing in-flight operations) on the first timeout.
        options.AbortOnConnectFail = false;
        options.ConnectTimeout = checked((int)Math.Clamp(_connectTimeout.TotalMilliseconds, 100, int.MaxValue));
        options.ConnectRetry = 1;
    }

    private static async Task<IRedisBlobConnection> DefaultConnectAsync(
        ConfigurationOptions options, CancellationToken ct)
    {
        var connectTask = ConnectionMultiplexer.ConnectAsync(options);
        try
        {
            var multiplexer = await connectTask.WaitAsync(ct).ConfigureAwait(false);
            return new RedisMultiplexerBlobConnection(multiplexer);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            _ = connectTask.ContinueWith(task =>
            {
                if (task.Status == TaskStatus.RanToCompletion)
                {
                    try { task.Result.Dispose(); } catch { }
                }
                else
                {
                    _ = task.Exception;
                }
            }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            throw;
        }
    }

    private void TrackDisposal(Task disposal)
    {
        if (disposal.IsCompleted)
        {
            return;
        }
        _pendingDisposals.TryAdd(disposal, 0);
        _ = disposal.ContinueWith(
            completed => _pendingDisposals.TryRemove(completed, out _),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private static ConfigurationOptions ParseEndpoint(string endpoint)
    {
        if (endpoint.Contains("://", StringComparison.Ordinal))
        {
            var uri = new Uri(endpoint, UriKind.Absolute);
            var options = new ConfigurationOptions
            {
                EndPoints = { new DnsEndPoint(uri.Host, uri.IsDefaultPort ? 6379 : uri.Port) },
                Ssl = uri.Scheme.Equals("rediss", StringComparison.OrdinalIgnoreCase),
                SslHost = uri.Host,
                ConnectTimeout = 5000,
                AbortOnConnectFail = false,
            };
            if (!string.IsNullOrEmpty(uri.UserInfo))
            {
                var parts = uri.UserInfo.Split(':', 2);
                options.User = Uri.UnescapeDataString(parts[0]);
                if (parts.Length > 1)
                {
                    options.Password = Uri.UnescapeDataString(parts[1]);
                }
            }
            if (uri.AbsolutePath.Length > 1 && int.TryParse(uri.AbsolutePath[1..], out var db))
            {
                options.DefaultDatabase = db;
            }
            return options;
        }
        var parsed = ConfigurationOptions.Parse(endpoint);
        parsed.AbortOnConnectFail = false;
        return parsed;
    }

    private static bool IsTransient(Exception e)
    {
        if (e is CdcTransientException)
        {
            return true;
        }
        if (e is RedisConnectionException or RedisTimeoutException or RedisServerException)
        {
            return true;
        }
        if (e is TimeoutException or IOException or System.Net.Sockets.SocketException or ObjectDisposedException)
        {
            return true;
        }
        if (e.InnerException is { } inner)
        {
            return IsTransient(inner);
        }
        return false;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        foreach (var slot in _slots)
        {
            await slot.Gate.WaitAsync().ConfigureAwait(false);
            try
            {
                var retired = slot.TakeForReplacement();
                if (retired is not null)
                {
                    TrackDisposal(retired.Retire());
                }
            }
            finally
            {
                slot.Gate.Release();
            }
        }
        while (!_pendingDisposals.IsEmpty)
        {
            var tasks = _pendingDisposals.Keys.ToArray();
            try
            {
                await Task.WhenAll(tasks).ConfigureAwait(false);
            }
            catch
            {
            }
        }
    }

    private sealed class EndpointSlot
    {
        public readonly SemaphoreSlim Gate = new(1, 1);
        private readonly object _lock = new();
        private PooledConnection? _pooled;
        // 0 while connected/unknown; otherwise the UTC tick when a disconnect was first observed.
        private long _disconnectedSinceTicks;

        public PooledConnection? TryAcquire(TimeSpan sustainedThreshold, long nowTicks)
        {
            lock (_lock)
            {
                var pooled = _pooled;
                if (pooled is null)
                {
                    return null;
                }
                if (pooled.Connection.IsConnected)
                {
                    _disconnectedSinceTicks = 0;
                }
                else
                {
                    if (_disconnectedSinceTicks == 0)
                    {
                        _disconnectedSinceTicks = nowTicks;
                    }
                    if (nowTicks - _disconnectedSinceTicks >= sustainedThreshold.Ticks)
                    {
                        // Sustained disconnect: the slow path under Gate swaps in a fresh multiplexer.
                        return null;
                    }
                }
                return pooled.TryAddRef() ? pooled : null;
            }
        }

        public PooledConnection? TakeForReplacement()
        {
            lock (_lock)
            {
                var old = _pooled;
                _pooled = null;
                _disconnectedSinceTicks = 0;
                return old;
            }
        }

        public PooledConnection Install(IRedisBlobConnection connection)
        {
            var pooled = new PooledConnection(connection);
            lock (_lock)
            {
                _pooled = pooled;
                _disconnectedSinceTicks = 0;
            }
            if (!pooled.TryAddRef())
            {
                throw new InvalidOperationException("new KV connection was already retired");
            }
            return pooled;
        }
    }

    private sealed class PooledConnection
    {
        private readonly object _lock = new();
        private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _refs;
        private bool _retired;
        private bool _disposeStarted;

        public PooledConnection(IRedisBlobConnection connection)
        {
            Connection = connection;
        }

        public IRedisBlobConnection Connection { get; }

        public bool TryAddRef()
        {
            lock (_lock)
            {
                if (_retired)
                {
                    return false;
                }
                _refs++;
                return true;
            }
        }

        public void Release()
        {
            bool startDispose;
            lock (_lock)
            {
                _refs--;
                startDispose = RetireIfIdleLocked();
            }
            if (startDispose)
            {
                _ = DisposeCoreAsync();
            }
        }

        public Task Retire()
        {
            bool startDispose;
            lock (_lock)
            {
                _retired = true;
                startDispose = RetireIfIdleLocked();
            }
            if (startDispose)
            {
                _ = DisposeCoreAsync();
            }
            return _disposed.Task;
        }

        private bool RetireIfIdleLocked()
        {
            if (_retired && _refs == 0 && !_disposeStarted)
            {
                _disposeStarted = true;
                return true;
            }
            return false;
        }

        private async Task DisposeCoreAsync()
        {
            try
            {
                await Connection.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
            }
            _disposed.TrySetResult();
        }
    }

    private readonly struct EndpointLease : IDisposable
    {
        private readonly PooledConnection _pooled;

        public EndpointLease(PooledConnection pooled)
        {
            _pooled = pooled;
        }

        public IRedisBlobConnection Connection => _pooled.Connection;

        public void Dispose() => _pooled.Release();
    }
}
