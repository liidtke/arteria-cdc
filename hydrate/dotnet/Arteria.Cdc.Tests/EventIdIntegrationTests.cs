using System.Buffers.Binary;
using System.Text.Json;
using System.Threading.Channels;
using Arteria;
using Arteria.Wire;
using NUnit.Framework;

namespace Arteria.Cdc.Tests;

/// <summary>
/// Gated live check for the deterministic ArteriaId derivation: consume real engine-produced
/// CDC envelopes from the Arteria broker and assert each delivery's <c>Id.Hi</c>/<c>Id.Lo</c>
/// equals the first/last 8 bytes (big-endian) of the envelope's <c>event_id</c>.
/// </summary>
public class EventIdIntegrationTests
{
    private static string ReadEnv(string name) =>
        Environment.GetEnvironmentVariable(name) ?? "";

    private static (string Host, int Port) ParseNode(string node)
    {
        var i = node.LastIndexOf(':');
        return (node[..i], int.Parse(node[(i + 1)..]));
    }

    private sealed record ExpectedEvent(string Source, string Table, string Key, string Op);

    [Test]
    public async Task Live_engine_messages_arteria_id_matches_envelope_event_id()
    {
        var expectedPath = ReadEnv("CDC_EVENT_ID_EXPECTED");
        if (string.IsNullOrWhiteSpace(expectedPath))
        {
            expectedPath = ReadEnv("CDC_FIDELITY_EXPECTED");
        }
        var arteria = ReadEnv("CDC_LIVE_ARTERIA");
        if (string.IsNullOrWhiteSpace(expectedPath) || string.IsNullOrWhiteSpace(arteria))
        {
            Assert.Ignore("set CDC_EVENT_ID_EXPECTED (or CDC_FIDELITY_EXPECTED) and CDC_LIVE_ARTERIA=host:port to run");
        }

        var topics = new List<string>();
        var expected = new Dictionary<string, ExpectedEvent>(StringComparer.Ordinal);
        using (var doc = JsonDocument.Parse(File.ReadAllText(expectedPath!)))
        {
            var root = doc.RootElement;
            foreach (var topic in root.GetProperty("topics").EnumerateArray())
            {
                var name = topic.GetString() ?? "";
                if (name.Length > 0)
                {
                    topics.Add(name);
                }
            }
            foreach (var item in root.GetProperty("events").EnumerateArray())
            {
                var record = item.GetProperty("record");
                var source = record.GetProperty("source").GetString() ?? "";
                var table = record.TryGetProperty("table", out var tableEl) ? tableEl.GetString() ?? "" : "";
                var key = record.GetProperty("key").GetString() ?? "";
                var op = record.GetProperty("op").GetString() ?? "";
                var id = $"{source}|{key}|{op}";
                Assert.That(expected.TryAdd(id, new ExpectedEvent(source, table, key, op)), Is.True,
                    $"duplicate expected event identity {id}");
            }
        }
        Assert.That(topics, Is.Not.Empty);
        Assert.That(expected, Is.Not.Empty);

        var (host, port) = ParseNode(arteria!);
        var run = Guid.NewGuid().ToString("N")[..12];
        var token = ReadEnv("CDC_LIVE_TOKEN");
        if (string.IsNullOrWhiteSpace(token))
        {
            token = "secret";
        }
        var options = new ClientOptions
        {
            Connection = new ConnectionOptions
            {
                Host = host,
                Port = port,
                Name = $"live-event-id-{run}",
                Token = token,
            },
        };

        await using var client = new ArteriaClient(options);
        await client.StartAsync(TimeSpan.FromSeconds(5));
        var subscription = $"cdc.event-id-{run}";
        var deliveries = Channel.CreateUnbounded<Delivery>();
        await client.DeclareSubscriptionAsync(
            subscription, topics, Mode.Shared, new Retry(5, Backoff.Fixed, 20, 50, 0));
        await client.ConsumeAsync(subscription, 64, delivery => deliveries.Writer.TryWrite(delivery));

        var timeoutSeconds = int.TryParse(ReadEnv("CDC_EVENT_ID_TIMEOUT_SECONDS"), out var parsed) && parsed > 0
            ? parsed
            : 60;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(timeoutSeconds));
        var remaining = new HashSet<string>(expected.Keys, StringComparer.Ordinal);
        var verified = 0;
        var matchedExpected = 0;
        try
        {
            while (remaining.Count > 0)
            {
                Delivery delivery;
                try
                {
                    delivery = await deliveries.Reader.ReadAsync(timeout.Token);
                }
                catch (OperationCanceledException)
                {
                    Assert.Fail(
                        $"timed out after {timeoutSeconds}s waiting for {remaining.Count} expected engine events; " +
                        $"missing e.g. {string.Join(", ", remaining.Take(8))}");
                    return;
                }

                using var envelopeDoc = JsonDocument.Parse(delivery.Body);
                var envelope = envelopeDoc.RootElement;
                var eventId = envelope.GetProperty("event_id").GetString() ?? "";
                Assert.That(eventId, Has.Length.EqualTo(32), "event_id is 16 bytes of lowercase hex");
                var bytes = Convert.FromHexString(eventId);
                Assert.That(bytes.Length, Is.EqualTo(16));
                var expectedHi = BinaryPrimitives.ReadUInt64BigEndian(bytes.AsSpan(0, 8));
                var expectedLo = BinaryPrimitives.ReadUInt64BigEndian(bytes.AsSpan(8, 8));
                Assert.That(delivery.Id.Hi, Is.EqualTo(expectedHi),
                    $"ArteriaId.Hi must be the first 8 event_id bytes big-endian (event_id={eventId})");
                Assert.That(delivery.Id.Lo, Is.EqualTo(expectedLo),
                    $"ArteriaId.Lo must be the last 8 event_id bytes big-endian (event_id={eventId})");
                verified++;

                var source = envelope.GetProperty("source").GetString() ?? "";
                var table = envelope.GetProperty("table").GetString() ?? "";
                var key = envelope.GetProperty("key").GetString() ?? "";
                var op = envelope.GetProperty("op").GetString() ?? "";
                var identity = $"{source}|{key}|{op}";
                if (expected.TryGetValue(identity, out var want))
                {
                    Assert.That(source, Is.EqualTo(want.Source), "envelope source");
                    Assert.That(table, Is.EqualTo(want.Table), "envelope table");
                    Assert.That(key, Is.EqualTo(want.Key), "envelope key");
                    Assert.That(op, Is.EqualTo(want.Op), "envelope op");
                    Assert.That(remaining.Remove(identity), Is.True,
                        $"expected event {identity} delivered more than once");
                    matchedExpected++;
                }
                await client.AckAsync(delivery.Tag);
            }
        }
        finally
        {
            try { await client.StopConsumingAsync(subscription); } catch { /* best effort */ }
        }

        Assert.That(remaining, Is.Empty);
        Assert.That(matchedExpected, Is.EqualTo(expected.Count));
        Assert.That(verified, Is.GreaterThanOrEqualTo(expected.Count));
        TestContext.Out.WriteLine(
            $"verified {verified} engine deliveries across {topics.Count} topics: ArteriaId.Hi/Lo match event_id bytes");
    }
}
