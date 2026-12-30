using System.Net;
using StackExchange.Redis;

namespace Arteria.Cdc;

/// <summary>Read-only blob access used by consumers (GET and batched MGET; never deletes).</summary>
public interface ICdcBlobStore
{
    ValueTask<byte[]?> GetAsync(string key, CancellationToken ct = default);
    ValueTask<IReadOnlyList<byte[]?>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken ct = default);
}

/// <summary>
/// Consumer-side Kvrocks/Redis adapter over <see cref="StackExchange.Redis"/>. It keeps one
/// multiplexer per endpoint and rotates to the next endpoint when a command fails with a
/// connection, timeout or transient server error. Point it at the Kvrocks replica; only GET/MGET
/// are ever issued.
/// </summary>
public sealed class RedisCdcBlobStore : ICdcBlobStore, IAsyncDisposable
{
    private readonly string[] _endpoints;
    private readonly TimeSpan _connectTimeout;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly ConnectionMultiplexer?[] _connections;
    private int _cursor;
    private bool _disposed;

    public RedisCdcBlobStore(string endpoint, TimeSpan? connectTimeout = null)
        : this(new[] { endpoint }, connectTimeout)
    {
    }

    public RedisCdcBlobStore(IEnumerable<string> endpoints, TimeSpan? connectTimeout = null)
    {
        _endpoints = endpoints.Where(e => !string.IsNullOrWhiteSpace(e)).Select(e => e.Trim()).ToArray();
        if (_endpoints.Length == 0)
        {
            throw new ArgumentException("at least one KV endpoint is required", nameof(endpoints));
        }
        _connectTimeout = connectTimeout ?? TimeSpan.FromSeconds(5);
        _connections = new ConnectionMultiplexer?[_endpoints.Length];
    }

    public async ValueTask<byte[]?> GetAsync(string key, CancellationToken ct = default)
    {
        var value = await ExecuteAsync(async db =>
        {
            var v = await db.StringGetAsync(key).WaitAsync(ct);
            return v.HasValue ? (byte[]?)v : null;
        }, ct).ConfigureAwait(false);
        return value;
    }

    public async ValueTask<IReadOnlyList<byte[]?>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken ct = default)
    {
        if (keys.Count == 0)
        {
            return Array.Empty<byte[]?>();
        }
        var redisKeys = keys.Select(k => (RedisKey)k).ToArray();
        RedisValue[] values = await ExecuteAsync(
            db => db.StringGetAsync(redisKeys),
            ct).ConfigureAwait(false);
        var result = new byte[]?[values.Length];
        for (var i = 0; i < values.Length; i++)
        {
            result[i] = values[i].HasValue ? (byte[]?)values[i] : null;
        }
        return result;
    }

    private async Task<T> ExecuteAsync<T>(Func<IDatabase, Task<T>> operation, CancellationToken ct)
    {
        if (_disposed)
        {
            throw new ObjectDisposedException(nameof(RedisCdcBlobStore));
        }
        Exception? last = null;
        var count = _endpoints.Length;
        var start = Volatile.Read(ref _cursor);
        for (var attempt = 0; attempt < count; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            var index = (start + attempt) % count;
            try
            {
                var connection = await GetConnectionAsync(index, ct).ConfigureAwait(false);
                var db = connection.GetDatabase();
                var result = await operation(db).ConfigureAwait(false);
                Volatile.Write(ref _cursor, index);
                return result;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception e) when (IsTransient(e))
            {
                last = e;
                await DropConnectionAsync(index).ConfigureAwait(false);
                Volatile.Write(ref _cursor, (index + 1) % count);
            }
        }
        throw new CdcTransientException(
            $"all {count} KV endpoint(s) failed: {last?.Message ?? "unknown error"}", last);
    }

    private async Task<ConnectionMultiplexer> GetConnectionAsync(int index, CancellationToken ct)
    {
        var existing = _connections[index];
        if (existing is not null && existing.IsConnected)
        {
            return existing;
        }
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            existing = _connections[index];
            if (existing is not null && existing.IsConnected)
            {
                return existing;
            }
            if (existing is not null)
            {
                try { await existing.CloseAsync().ConfigureAwait(false); } catch { }
                existing.Dispose();
                _connections[index] = null;
            }
            var options = ParseEndpoint(_endpoints[index]);
            options.AbortOnConnectFail = true;
            options.ConnectTimeout = checked((int)Math.Clamp(_connectTimeout.TotalMilliseconds, 100, int.MaxValue));
            options.ConnectRetry = 1;
            var created = await ConnectionMultiplexer.ConnectAsync(options).WaitAsync(ct).ConfigureAwait(false);
            _connections[index] = created;
            return created;
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task DropConnectionAsync(int index)
    {
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            var old = _connections[index];
            _connections[index] = null;
            if (old is not null)
            {
                try { await old.CloseAsync().ConfigureAwait(false); } catch { }
                old.Dispose();
            }
        }
        finally
        {
            _gate.Release();
        }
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
                AbortOnConnectFail = true,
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
        return ConfigurationOptions.Parse(endpoint);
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
        if (e is TimeoutException or IOException or System.Net.Sockets.SocketException)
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
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            for (var i = 0; i < _connections.Length; i++)
            {
                var c = _connections[i];
                _connections[i] = null;
                if (c is not null)
                {
                    try { await c.CloseAsync().ConfigureAwait(false); } catch { }
                    c.Dispose();
                }
            }
        }
        finally
        {
            _gate.Release();
            _gate.Dispose();
        }
    }
}
