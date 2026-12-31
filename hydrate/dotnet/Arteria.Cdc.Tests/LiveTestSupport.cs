using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text.Json;
using Arteria.Cdc;
using ZstdSharp;

namespace Arteria.Cdc.Tests;

internal sealed record LiveSubscriptionInfo(
    string Name,
    IReadOnlyList<string> Topics,
    string Mode,
    int MaxAttempts,
    long Lag,
    long InFlight,
    long Retrying,
    long Consumers,
    long Delivered,
    long DeadLettered,
    long DeadLetters)
{
    public override string ToString() =>
        $"{Name}(lag={Lag}, in_flight={InFlight}, retrying={Retrying}, consumers={Consumers}, " +
        $"delivered={Delivered}, dead_lettered={DeadLettered}, dead_letters={DeadLetters})";
}

/// <summary>
/// Minimal client for the real Arteria admin HTTP API used by the gated live C# tests to
/// inspect subscription progress, dead letters, and trigger redrive.
/// </summary>
internal sealed class LiveAdminClient : IDisposable
{
    private readonly HttpClient _http;

    public LiveAdminClient(string admin, string token)
    {
        var baseUrl = admin.Contains("://", StringComparison.Ordinal) ? admin : $"http://{admin}";
        _http = new HttpClient
        {
            BaseAddress = new Uri(baseUrl.TrimEnd('/') + "/"),
            Timeout = TimeSpan.FromSeconds(10),
        };
        _http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
    }

    public static (string Admin, string Token) FromEnv()
    {
        var admin = Environment.GetEnvironmentVariable("CDC_LIVE_ADMIN");
        if (string.IsNullOrWhiteSpace(admin))
        {
            admin = "127.0.0.1:15681";
        }
        var token = Environment.GetEnvironmentVariable("CDC_LIVE_ADMIN_TOKEN");
        if (string.IsNullOrWhiteSpace(token))
        {
            token = "admin-secret";
        }
        return (admin, token);
    }

    private async Task<JsonElement> SendJsonAsync(HttpMethod method, string path, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(method, path);
        using var response = await _http.SendAsync(request, ct).ConfigureAwait(false);
        var text = await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"{method} {path} returned {(int)response.StatusCode}: {text}");
        }
        using var document = JsonDocument.Parse(text);
        return document.RootElement.Clone();
    }

    public Task<JsonElement> GetJsonAsync(string path, CancellationToken ct = default) =>
        SendJsonAsync(HttpMethod.Get, path, ct);

    public Task<JsonElement> PostAsync(string path, CancellationToken ct = default) =>
        SendJsonAsync(HttpMethod.Post, path, ct);

    public async Task<LiveSubscriptionInfo?> FindSubscriptionAsync(string name, CancellationToken ct = default)
    {
        var subscriptions = await GetJsonAsync("api/subscriptions", ct).ConfigureAwait(false);
        foreach (var item in subscriptions.EnumerateArray())
        {
            if (string.Equals(item.GetProperty("name").GetString(), name, StringComparison.Ordinal))
            {
                return ParseSubscription(item);
            }
        }
        return null;
    }

    public async Task<LiveSubscriptionInfo> WaitForSubscriptionAsync(
        string name,
        Func<LiveSubscriptionInfo, bool> predicate,
        string what,
        int timeoutSeconds = 20)
    {
        var deadline = DateTime.UtcNow.AddSeconds(timeoutSeconds);
        LiveSubscriptionInfo? last = null;
        while (DateTime.UtcNow < deadline)
        {
            last = await FindSubscriptionAsync(name).ConfigureAwait(false);
            if (last is not null && predicate(last))
            {
                return last;
            }
            await Task.Delay(50).ConfigureAwait(false);
        }
        throw new TimeoutException(
            $"timed out waiting for {what} on subscription {name}; last={(last is null ? "missing" : last.ToString())}");
    }

    public async Task<JsonElement> PeekAsync(string topic, int count = 10, CancellationToken ct = default)
    {
        var path = $"api/peek?topic={Uri.EscapeDataString(topic)}&count={count}";
        return await GetJsonAsync(path, ct).ConfigureAwait(false);
    }

    public async Task<long> RedriveAsync(string subscription, CancellationToken ct = default)
    {
        var path = $"api/redrive?subscription={Uri.EscapeDataString(subscription)}";
        var reply = await PostAsync(path, ct).ConfigureAwait(false);
        return reply.GetProperty("count").GetInt64();
    }

    public async Task WaitUntilAsync(Func<Task<bool>> condition, string what, int timeoutSeconds = 15)
    {
        var deadline = DateTime.UtcNow.AddSeconds(timeoutSeconds);
        while (DateTime.UtcNow < deadline)
        {
            if (await condition().ConfigureAwait(false))
            {
                return;
            }
            await Task.Delay(50).ConfigureAwait(false);
        }
        throw new TimeoutException($"timed out waiting for {what}");
    }

    private static LiveSubscriptionInfo ParseSubscription(JsonElement item)
    {
        var topics = new List<string>();
        foreach (var topic in item.GetProperty("topics").EnumerateArray())
        {
            topics.Add(topic.GetString() ?? "");
        }
        return new LiveSubscriptionInfo(
            item.GetProperty("name").GetString() ?? "",
            topics,
            item.GetProperty("mode").GetString() ?? "",
            item.GetProperty("max_attempts").GetInt32(),
            item.GetProperty("lag").GetInt64(),
            item.GetProperty("in_flight").GetInt64(),
            item.GetProperty("retrying").GetInt64(),
            item.GetProperty("consumers").GetInt64(),
            item.GetProperty("delivered").GetInt64(),
            item.GetProperty("dead_lettered").GetInt64(),
            item.GetProperty("dead_letters").GetInt64());
    }

    public void Dispose() => _http.Dispose();
}

internal static class LiveFixtures
{
    public static (string Host, int Port) ParseNode(string node)
    {
        var i = node.LastIndexOf(':');
        return (node[..i], int.Parse(node[(i + 1)..]));
    }

    public static string RedisEndpoint(string endpoint)
    {
        if (endpoint.Contains("://", StringComparison.Ordinal))
        {
            var uri = new Uri(endpoint);
            return $"{uri.Host}:{(uri.IsDefaultPort ? 6666 : uri.Port)}";
        }
        return endpoint;
    }

    public static byte[] RecordJson(
        string source,
        string table,
        long id,
        string beforeStatus,
        string afterStatus)
    {
        static Dictionary<string, object?> IntValue(long value) =>
            new() { ["Int"] = new Dictionary<string, object?> { ["0"] = value } };

        static Dictionary<string, object?> TextValue(string value) =>
            new() { ["Text"] = new Dictionary<string, object?> { ["0"] = value } };

        var record = new Dictionary<string, object?>
        {
            ["source"] = source,
            ["table"] = table,
            ["op"] = "u",
            ["key"] = $"id=i:{id}",
            ["position"] = new Dictionary<string, object?>
            {
                ["kind"] = "sql_server",
                ["lsn"] = "0000000000000001",
                ["seqval"] = "0000000000000001",
            },
            ["schema"] = new object[]
            {
                new Dictionary<string, object?>
                {
                    ["name"] = "id",
                    ["type_name"] = "int",
                    ["nullable"] = false,
                    ["primary_key"] = true,
                    ["ordinal"] = 0,
                },
                new Dictionary<string, object?>
                {
                    ["name"] = "status",
                    ["type_name"] = "nvarchar(32)",
                    ["nullable"] = false,
                    ["primary_key"] = false,
                    ["ordinal"] = 1,
                },
            },
            ["before"] = new object[] { IntValue(id), TextValue(beforeStatus) },
            ["after"] = new object[] { IntValue(id), TextValue(afterStatus) },
            ["ts_ms"] = 1700000000000,
        };
        return JsonSerializer.SerializeToUtf8Bytes(record);
    }

    public static CdcEnvelope InlineEnvelope(
        string source,
        string table,
        string key,
        CdcOp op,
        byte[] recordJson,
        string eventId)
    {
        var header = new BlobHeaderData(1, 1, 0, (uint)recordJson.Length, 0, 0, SHA256.HashData(recordJson));
        using var compressor = new Compressor();
        var compressed = compressor.Wrap(recordJson).ToArray();
        var blob = header.ToBytes().Concat(compressed).ToArray();
        return new CdcEnvelope
        {
            V = 1,
            Source = source,
            Table = table,
            Op = op,
            Key = key,
            EventId = eventId,
            Payload = new CdcPayload
            {
                Mode = CdcPayloadMode.Inline,
                Blob = Convert.ToHexString(blob).ToLowerInvariant(),
            },
        };
    }
}
