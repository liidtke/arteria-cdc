using Arteria;
using Arteria.Cdc;
using Arteria.Wire;
using NUnit.Framework;

namespace Arteria.Cdc.Tests;

public class CdcHydratorTests
{
    [Test]
    public async Task Inline_envelope_never_touches_kv_and_decodes_typed_change()
    {
        var store = new FakeBlobStore();
        var hydrator = new CdcHydrator(store);
        var (env, _, _) = BloodFixtures.InlineEnvelope();

        var change = await hydrator.HydrateAsync(env);
        var typed = change.ToChange<OrderRow>();

        Assert.That(store.GetCalls, Is.Zero);
        Assert.That(store.MGetCalls, Is.Zero);
        Assert.That(change.Record.Source, Is.EqualTo("siscred"));
        Assert.That(change.Record.Op, Is.EqualTo(CdcOp.Update));
        Assert.That(typed.After!.Id, Is.EqualTo(42));
        Assert.That(typed.After.Status, Is.EqualTo("paid"));
        Assert.That(typed.Before!.Status, Is.EqualTo("open"));
    }

    [Test]
    public async Task Ref_envelope_fetches_root_blob_and_verifies_sha256()
    {
        var store = new FakeBlobStore();
        var (env, key, root, chunks) = BloodFixtures.RefEnvelope();
        BloodFixtures.Store(store, env, key, root, chunks);
        var hydrator = new CdcHydrator(store);

        var change = await hydrator.HydrateAsync(env);

        Assert.That(store.GetCalls, Is.EqualTo(1));
        Assert.That(store.MGetCalls, Is.Zero);
        Assert.That(change.Record.After![1].TextValue, Is.EqualTo("paid"));
        Assert.That(CdcJson.SerializeEnvelope(env), Does.Contain("\"mode\":\"ref\""));
    }

    [Test]
    public async Task Chunked_ref_uses_one_mget_for_root_and_all_chunks()
    {
        var store = new FakeBlobStore();
        var (env, key, root, chunks) = BloodFixtures.RefEnvelope(chunked: true, chunkSize: 32);
        Assert.That(chunks.Length, Is.GreaterThan(1));
        BloodFixtures.Store(store, env, key, root, chunks);
        var hydrator = new CdcHydrator(store);

        var change = await hydrator.HydrateAsync(env);

        Assert.That(store.GetCalls, Is.Zero);
        Assert.That(store.MGetCalls, Is.EqualTo(1));
        Assert.That(store.MGetBatches[0].Count, Is.EqualTo(1 + chunks.Length));
        Assert.That(store.MGetBatches[0][0], Is.EqualTo(key));
        Assert.That(store.MGetBatches[0][1], Is.EqualTo($"{key}:0"));
        Assert.That(change.Record.Table, Is.EqualTo("orders"));
    }

    [Test]
    public async Task Batch_hydration_coalesces_multiple_refs_and_chunks_into_one_mget()
    {
        var store = new FakeBlobStore();
        var (inline, _, _) = BloodFixtures.InlineEnvelope("00000000000000000000000000000001");
        var (ref1, key1, root1, chunks1) = BloodFixtures.RefEnvelope(eventId: "00000000000000000000000000000002");
        BloodFixtures.Store(store, ref1, key1, root1, chunks1);
        var (ref2, key2, root2, chunks2) = BloodFixtures.RefEnvelope(
            chunked: true, chunkSize: 24, eventId: "00000000000000000000000000000003");
        BloodFixtures.Store(store, ref2, key2, root2, chunks2);
        var hydrator = new CdcHydrator(store);

        var results = await hydrator.HydrateBatchAsync(new[] { inline, ref1, ref2 });

        Assert.That(results.Count, Is.EqualTo(3));
        Assert.That(store.MGetCalls, Is.EqualTo(1));
        Assert.That(store.GetCalls, Is.Zero);
        Assert.That(store.MGetBatches[0].Count, Is.EqualTo(2 + chunks2.Length));
    }

    [Test]
    public async Task Batch_hydration_evaluates_should_hydrate_once_per_envelope()
    {
        var store = new FakeBlobStore();
        var (inline, _, _) = BloodFixtures.InlineEnvelope();
        var (refEnv, key, root, _) = BloodFixtures.RefEnvelope();
        store.Set(key, root);
        var calls = 0;
        var hydrator = new CdcHydrator(store, new CdcHydratorOptions
        {
            ShouldHydrate = _ => { calls++; return true; },
        });

        var batch = await hydrator.HydrateBatchAsync(new[] { inline, refEnv });
        Assert.That(batch, Has.Count.EqualTo(2));
        Assert.That(calls, Is.EqualTo(2));

        calls = 0;
        var batch2 = await hydrator.HydrateAsync(new[] { inline, refEnv });
        Assert.That(batch2, Has.Count.EqualTo(2));
        Assert.That(calls, Is.EqualTo(2));
    }

    [Test]
    public async Task Batch_hydration_wraps_mget_errors_in_transient_exception()
    {
        var store = new FakeBlobStore { ThrowOnMGet = new InvalidOperationException("kv down") };
        var (refEnv, _, _, _) = BloodFixtures.RefEnvelope();
        var hydrator = new CdcHydrator(store);

        var ex = await Assert.ThrowsAsync<CdcTransientException>(async () =>
            await hydrator.HydrateBatchAsync(new[] { refEnv }));
        Assert.That(ex!.Message, Does.Contain("KV MGET failed"));
    }

    [Test]
    public async Task DecodeRow_deserializes_before_and_after_and_is_repeatable()
    {
        var store = new FakeBlobStore();
        var (inline, _, _) = BloodFixtures.InlineEnvelope();
        var hydrator = new CdcHydrator(store);
        var change = await hydrator.HydrateAsync(inline);

        var after = change.Record.DecodeRow<OrderRow>(true);
        var before = change.Record.DecodeRow<OrderRow>(false);
        Assert.That(after, Is.Not.Null);
        Assert.That(after!.Id, Is.EqualTo(42));
        Assert.That(after.Status, Is.EqualTo("paid"));
        Assert.That(before!.Status, Is.EqualTo("open"));
        Assert.That(change.Json, Does.Contain("\"source\":\"siscred\""));
    }

    [Test]
    public async Task Pre_hydration_filter_skips_kv_and_batch_returns_only_selected()
    {
        var store = new FakeBlobStore();
        var (ref1, key1, root1, chunks1) = BloodFixtures.RefEnvelope(eventId: "00000000000000000000000000000004");
        BloodFixtures.Store(store, ref1, key1, root1, chunks1);
        var hydrator = new CdcHydrator(store, new CdcHydratorOptions { ShouldHydrate = e => e.Table == "wanted" });
        var processor = new CdcDeliveryProcessor(hydrator, new CdcConsumerOptions());

        var outcome = await processor.ProcessAsync(BloodFixtures.Delivery(System.Text.Encoding.UTF8.GetBytes(ref1.Json())).Body);

        Assert.That(outcome.Settlement, Is.EqualTo(CdcSettlement.Ack));
        Assert.That(outcome.Skipped, Is.True);
        Assert.That(store.GetCalls, Is.Zero);
        Assert.That(store.MGetCalls, Is.Zero);
    }

    [Test]
    public async Task Missing_blob_increments_metric_alerts_and_never_acks()
    {
        var store = new FakeBlobStore();
        var (env, _, _, _) = BloodFixtures.RefEnvelope();
        var alerts = new List<CdcBlobFailure>();
        var before = CdcMetrics.BlobMissingTotal;
        var hydrator = new CdcHydrator(store, new CdcHydratorOptions { OnAlert = alerts.Add });
        var processor = new CdcDeliveryProcessor(hydrator, new CdcConsumerOptions());

        var outcome = await processor.ProcessAsync(BloodFixtures.Delivery(System.Text.Encoding.UTF8.GetBytes(env.Json())).Body);

        Assert.That(outcome.Settlement, Is.EqualTo(CdcSettlement.Retry));
        Assert.That(alerts, Has.Count.EqualTo(1));
        Assert.That(alerts[0].Kind, Is.EqualTo(CdcBlobFailureKind.Missing));
        Assert.That(CdcMetrics.BlobMissingTotal, Is.EqualTo(before + 1));
    }

    [Test]
    public async Task Missing_blob_can_dead_letter_only_when_explicitly_configured()
    {
        var store = new FakeBlobStore();
        var (env, _, _, _) = BloodFixtures.RefEnvelope();
        var hydrator = new CdcHydrator(store);
        var processor = new CdcDeliveryProcessor(hydrator, new CdcConsumerOptions { DeadLetterOnMissingBlob = true });

        var outcome = await processor.ProcessAsync(BloodFixtures.Delivery(System.Text.Encoding.UTF8.GetBytes(env.Json())).Body);

        Assert.That(outcome.Settlement, Is.EqualTo(CdcSettlement.DeadLetter));
    }

    [Test]
    public async Task Hash_mismatch_alerts_and_never_acks()
    {
        var store = new FakeBlobStore();
        var (env, key, root, chunks) = BloodFixtures.RefEnvelope();
        root[13] ^= 0x01;
        store.Set(key, root);
        var alerts = new List<CdcBlobFailure>();
        var hydrator = new CdcHydrator(store, new CdcHydratorOptions { OnAlert = alerts.Add });
        var processor = new CdcDeliveryProcessor(hydrator, new CdcConsumerOptions());

        var outcome = await processor.ProcessAsync(BloodFixtures.Delivery(System.Text.Encoding.UTF8.GetBytes(env.Json())).Body);

        Assert.That(outcome.Settlement, Is.Not.EqualTo(CdcSettlement.Ack));
        Assert.That(alerts.Count, Is.GreaterThanOrEqualTo(1));
    }

    [Test]
    public async Task Transient_kv_error_returns_retry()
    {
        var store = new FakeBlobStore { ThrowOnGet = new CdcTransientException("kv timeout") };
        var (env, _, _, _) = BloodFixtures.RefEnvelope();
        var hydrator = new CdcHydrator(store);
        var processor = new CdcDeliveryProcessor(hydrator, new CdcConsumerOptions());

        var outcome = await processor.ProcessAsync(BloodFixtures.Delivery(System.Text.Encoding.UTF8.GetBytes(env.Json())).Body);

        Assert.That(outcome.Settlement, Is.EqualTo(CdcSettlement.Retry));
    }

    [Test]
    public async Task Oversized_blob_is_rejected_before_decompression()
    {
        var store = new FakeBlobStore();
        var (env, key, root, chunks) = BloodFixtures.RefEnvelope();
        store.Set(key, root);
        var hydrator = new CdcHydrator(store, new CdcHydratorOptions { MaxUncompressedBytes = 10 });

        CdcFormatException? ex = null;
        try
        {
            await hydrator.HydrateAsync(env);
        }
        catch (CdcFormatException e)
        {
            ex = e;
        }
        Assert.That(ex, Is.Not.Null);
        Assert.That(ex!.Message, Does.Contain("max uncompressed"));
    }

    [Test]
    public async Task Handler_dead_letter_exception_is_dead_lettered_but_other_errors_retry()
    {
        var store = new FakeBlobStore();
        var (env, _, _) = BloodFixtures.InlineEnvelope();
        var body = System.Text.Encoding.UTF8.GetBytes(env.Json());
        var hydrator = new CdcHydrator(store);
        var processor = new CdcDeliveryProcessor(hydrator, new CdcConsumerOptions());

        var dead = await processor.ProcessAsync(body, (_, _) =>
            Task.FromException(new CdcDeadLetterException("bad row")));
        var retry = await processor.ProcessAsync(body, (_, _) =>
            Task.FromException(new InvalidOperationException("database down")));

        Assert.That(dead.Settlement, Is.EqualTo(CdcSettlement.DeadLetter));
        Assert.That(retry.Settlement, Is.EqualTo(CdcSettlement.Retry));
    }

    [Test]
    public async Task Decodes_an_inline_envelope_and_zstd_blob_produced_by_blood_core()
    {
        const string bloodEnvelope = """{"v":1,"source":"siscred","table":"orders","op":"u","key":"id=i:42","event_id":"528594dde8eaf84eb8dba3a1b640cb98","payload":{"mode":"inline","blob":"4143010100000001c600000000332781766308b6b9a5a1293256ee83a21b78a7be1d669323a990fe34ad63966128b52ffd64c600550700424e2a207027ce01f5c14d8814dc141b15e84b6bb2032f884042d015f103620601aac210af1830d09b41ba2929196b5bf27d95ad27a8c13b0ae845db02e5b5a8e188f08c80430080f3907036dbae656b7cc52654c70d713899c4eca8ad7251caedf16d11658e32b97f0ed093d143d2c7a7b249681f6f1447df56c7b336ac8da884b209f1077d576aa9173bfe28a044a0a4a33b8a38de1d9dade39b55e1a50cd98e5794934e7d744dd8adfe131800376b1f3010aa5c57154c0d8d1ea360500cde5f0fa3041d1900634c57f432450d3702232db495ddfa3243d2506a3e823a5ce127dd3f09a260ded53af12d16b2a5"}}""";
        var hydrator = new CdcHydrator(new FakeBlobStore());
        var env = hydrator.ParseEnvelope(bloodEnvelope);

        var change = await hydrator.HydrateAsync(env);
        var typed = change.ToChange<OrderRow>();

        Assert.That(typed.EventId, Is.EqualTo("528594dde8eaf84eb8dba3a1b640cb98"));
        Assert.That(typed.After!.Id, Is.EqualTo(42));
        Assert.That(typed.After.Status, Is.EqualTo("paid"));
        Assert.That(typed.Before!.Status, Is.EqualTo("open"));
    }
}
