using System.Threading.Channels;
using Arteria;
using Arteria.Wire;

namespace Arteria.Cdc;

public enum CdcSettlement
{
    Ack,
    Retry,
    DeadLetter,
}

public sealed record CdcProcessingOutcome(
    CdcSettlement Settlement,
    string? Reason = null,
    HydratedChange? Change = null,
    bool Skipped = false);

public sealed class CdcConsumerOptions
{
    public string SubscriptionName { get; set; } = "";
    public uint Credit { get; set; } = 64;
    public Mode Mode { get; set; } = Mode.Shared;
    public Retry Retry { get; set; } = Retry.Default;
    public Func<CdcEnvelope, bool>? ShouldHydrate { get; set; }
    public Action<CdcBlobFailure>? OnAlert { get; set; }
    public bool DeadLetterOnMissingBlob { get; set; }
    public bool DeadLetterOnMalformedEnvelope { get; set; } = true;
    public Action<string>? Log { get; set; }
    /// <summary>
    /// Maximum concurrent in-flight delivery handlings; bounds handler fan-out. Ignored for
    /// <see cref="Mode.Ordered"/>, which always processes deliveries in strict FIFO order.
    /// </summary>
    public int MaxConcurrentDeliveries { get; set; } = 64;
    /// <summary>Maximum deliveries coalesced into one hydration batch (one KV MGET).</summary>
    public int BatchSize { get; set; } = 64;
    /// <summary>Short linger to gather adjacent deliveries into one hydration batch.</summary>
    public TimeSpan BatchLinger { get; set; } = TimeSpan.FromMilliseconds(2);
    /// <summary>Bound on queued, not-yet-hydrated deliveries waiting for the batch pump.</summary>
    public int MaxQueuedDeliveries { get; set; } = 4096;
}

/// <summary>
/// Applies the CDC consume protocol to one delivery without touching a broker: parse envelope,
/// pre-hydration filter (ACK without KV), hydrate/decode, call the handler, and classify errors
/// as ACK, retryable NACK, or dead-letter.
/// </summary>
public sealed class CdcDeliveryProcessor
{
    private readonly CdcHydrator _hydrator;
    private readonly CdcConsumerOptions _options;

    public CdcDeliveryProcessor(CdcHydrator hydrator, CdcConsumerOptions? options = null)
    {
        _hydrator = hydrator ?? throw new ArgumentNullException(nameof(hydrator));
        _options = options ?? new CdcConsumerOptions();
    }

    public Task<CdcProcessingOutcome> ProcessAsync(byte[] body, CancellationToken ct = default) =>
        ProcessAsync(body, null, ct);

    public async Task<CdcProcessingOutcome> ProcessAsync(
        byte[] body,
        Func<HydratedChange, CancellationToken, Task>? handler,
        CancellationToken ct = default)
    {
        CdcEnvelope envelope;
        try
        {
            envelope = _hydrator.ParseEnvelope(body);
        }
        catch (Exception e) when (e is CdcFormatException or System.Text.Json.JsonException)
        {
            return new CdcProcessingOutcome(
                _options.DeadLetterOnMalformedEnvelope ? CdcSettlement.DeadLetter : CdcSettlement.Retry,
                $"malformed CDC envelope: {e.Message}");
        }

        if (!_hydrator.ShouldHydrate(envelope))
        {
            return new CdcProcessingOutcome(CdcSettlement.Ack, Skipped: true);
        }

        HydratedChange hydrated;
        try
        {
            hydrated = await _hydrator.HydrateAsync(envelope, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (CdcBlobMissingException e)
        {
            return new CdcProcessingOutcome(
                _options.DeadLetterOnMissingBlob ? CdcSettlement.DeadLetter : CdcSettlement.Retry,
                e.Message);
        }
        catch (CdcHashMismatchException e)
        {
            return new CdcProcessingOutcome(
                _options.DeadLetterOnMissingBlob ? CdcSettlement.DeadLetter : CdcSettlement.Retry,
                e.Message);
        }
        catch (CdcTransientException e)
        {
            return new CdcProcessingOutcome(CdcSettlement.Retry, e.Message);
        }
        catch (CdcFormatException e)
        {
            return new CdcProcessingOutcome(
                _options.DeadLetterOnMalformedEnvelope ? CdcSettlement.DeadLetter : CdcSettlement.Retry,
                e.Message);
        }

        if (handler is not null)
        {
            try
            {
                await handler(hydrated, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (CdcDeadLetterException e)
            {
                return new CdcProcessingOutcome(CdcSettlement.DeadLetter, e.Message, hydrated);
            }
            catch (Exception e)
            {
                return new CdcProcessingOutcome(CdcSettlement.Retry, e.Message, hydrated);
            }
        }

        return new CdcProcessingOutcome(CdcSettlement.Ack, Change: hydrated);
    }

    /// <summary>
    /// Parses and hydrates a batch of delivery bodies with at most one KV MGET for all referenced
    /// blobs/chunks. Returns one outcome per input body in order; successful entries carry the
    /// hydrated change but have not invoked the handler or settled the broker tag yet.
    /// </summary>
    public async Task<IReadOnlyList<CdcProcessingOutcome>> HydrateBatchAsync(
        IReadOnlyList<byte[]> bodies,
        CancellationToken ct = default)
    {
        var outcomes = new CdcProcessingOutcome?[bodies.Count];
        var toHydrate = new List<CdcEnvelope>();
        var indices = new List<int>();

        for (var i = 0; i < bodies.Count; i++)
        {
            CdcEnvelope envelope;
            try
            {
                envelope = _hydrator.ParseEnvelope(bodies[i]);
            }
            catch (Exception e) when (e is CdcFormatException or System.Text.Json.JsonException)
            {
                outcomes[i] = new CdcProcessingOutcome(
                    _options.DeadLetterOnMalformedEnvelope ? CdcSettlement.DeadLetter : CdcSettlement.Retry,
                    $"malformed CDC envelope: {e.Message}");
                continue;
            }
            if (!_hydrator.ShouldHydrate(envelope))
            {
                outcomes[i] = new CdcProcessingOutcome(CdcSettlement.Ack, Skipped: true);
                continue;
            }
            toHydrate.Add(envelope);
            indices.Add(i);
        }

        if (toHydrate.Count > 0)
        {
            IReadOnlyList<CdcHydrationResult>? results = null;
            string? transientReason = null;
            try
            {
                results = await _hydrator.HydrateBatchResultsAsync(toHydrate, ct).ConfigureAwait(false);
                if (results.Count != toHydrate.Count)
                {
                    transientReason = $"KV MGET returned {results.Count} results for {toHydrate.Count} envelopes";
                    results = null;
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception e) when (e is CdcTransientException)
            {
                transientReason = e.Message;
            }
            catch (Exception e) when (e is CdcFormatException)
            {
                transientReason = e.Message;
            }

            if (results is null)
            {
                var reason = transientReason ?? "CDC batch hydration failed";
                for (var j = 0; j < indices.Count; j++)
                {
                    outcomes[indices[j]] = new CdcProcessingOutcome(CdcSettlement.Retry, reason);
                }
            }
            else
            {
                for (var j = 0; j < results.Count; j++)
                {
                    var result = results[j];
                    var at = indices[j];
                    if (result.Skipped)
                    {
                        outcomes[at] = new CdcProcessingOutcome(CdcSettlement.Ack, Skipped: true);
                    }
                    else if (result.Change is not null)
                    {
                        outcomes[at] = new CdcProcessingOutcome(CdcSettlement.Ack, Change: result.Change);
                    }
                    else
                    {
                        outcomes[at] = result.Error switch
                        {
                            CdcBlobMissingException or CdcHashMismatchException => new CdcProcessingOutcome(
                                _options.DeadLetterOnMissingBlob ? CdcSettlement.DeadLetter : CdcSettlement.Retry,
                                result.Error.Message),
                            CdcFormatException => new CdcProcessingOutcome(
                                _options.DeadLetterOnMalformedEnvelope ? CdcSettlement.DeadLetter : CdcSettlement.Retry,
                                result.Error.Message),
                            CdcTransientException => new CdcProcessingOutcome(CdcSettlement.Retry, result.Error.Message),
                            _ => new CdcProcessingOutcome(CdcSettlement.Retry, result.Error?.Message ?? "CDC hydration failed"),
                        };
                    }
                }
            }
        }

        return outcomes.Select(o => o ?? new CdcProcessingOutcome(CdcSettlement.Retry, "CDC hydration did not produce an outcome")).ToList();
    }
}

internal interface IArteriaBrokerOps
{
    Task StartAsync(CancellationToken ct = default);
    Task DeclareSubscriptionAsync(string name, IReadOnlyList<string> topics, Mode mode, Retry retry, CancellationToken ct = default);
    Task ConsumeWithConnectionAsync(string subscription, uint credit, Action<Connection, Delivery> onDelivery);
    Task StopConsumingAsync(string subscription);
    Task AckOnAsync(Connection? connection, ulong tag);
    Task AckManyOnAsync(Connection? connection, IReadOnlyList<ulong> tags);
    Task NackOnAsync(Connection? connection, ulong tag, bool deadLetter, string reason);
}

internal sealed class ArteriaClientOps : IArteriaBrokerOps
{
    private readonly ArteriaClient _client;

    public ArteriaClientOps(ArteriaClient client)
    {
        _client = client;
    }

    public Task StartAsync(CancellationToken ct = default) => _client.StartAsync(ct: ct);
    public Task DeclareSubscriptionAsync(string name, IReadOnlyList<string> topics, Mode mode, Retry retry, CancellationToken ct = default) =>
        _client.DeclareSubscriptionAsync(name, topics, mode, retry);
    public Task ConsumeWithConnectionAsync(string subscription, uint credit, Action<Connection, Delivery> onDelivery) =>
        _client.ConsumeWithConnectionAsync(subscription, credit, onDelivery);
    public Task StopConsumingAsync(string subscription) => _client.StopConsumingAsync(subscription);
    // A null connection means the delivery did not come with an originating connection
    // (HandleDeliveryAsync); settle on the client's current connection as before.
    public Task AckOnAsync(Connection? connection, ulong tag) =>
        connection is null ? _client.AckAsync(tag) : _client.AckOnAsync(connection, tag);
    public async Task AckManyOnAsync(Connection? connection, IReadOnlyList<ulong> tags)
    {
        if (tags.Count == 0)
        {
            return;
        }
        var pending = new List<Task>(tags.Count);
        foreach (var tag in tags)
        {
            pending.Add(AckOnAsync(connection, tag));
        }
        await Task.WhenAll(pending).ConfigureAwait(false);
    }
    public Task NackOnAsync(Connection? connection, ulong tag, bool deadLetter, string reason) =>
        connection is null ? _client.NackAsync(tag, deadLetter, reason) : _client.NackOnAsync(connection, tag, deadLetter, reason);
}

/// <summary>
/// High-level CDC consumer over the C# <see cref="ArteriaClient"/> and <see cref="CdcHydrator"/>.
/// Handler success ACKs; a pre-hydration filter ACKs without KV; transient KV and handler errors
/// NACK for retry; missing/corrupt blobs never ACK.
/// </summary>
public sealed class CdcConsumer
{
    private readonly IArteriaBrokerOps _broker;
    private readonly CdcConsumerOptions _options;
    private readonly CdcDeliveryProcessor _processor;
    private readonly object _lifecycleLock = new();
    private readonly SemaphoreSlim _deliverySlots;
    private readonly Channel<QueuedDelivery> _queue;
    private CancellationTokenSource? _pumpCts;
    private Task? _pumpTask;
    private int _inFlight;
    private bool _stopping;
    private bool _slotsDisposed;
    private TaskCompletionSource? _drained;
    private Task? _stopTask;
    private readonly record struct QueuedDelivery(Connection Connection, Delivery Delivery);

    public CdcConsumer(ArteriaClient client, ICdcBlobStore store, CdcConsumerOptions options)
        : this(new ArteriaClientOps(client), store, options)
    {
    }

    public CdcConsumer(ArteriaClient client, CdcHydrator hydrator, CdcConsumerOptions options)
        : this(new ArteriaClientOps(client), hydrator, options)
    {
    }

    internal CdcConsumer(IArteriaBrokerOps broker, ICdcBlobStore store, CdcConsumerOptions options)
        : this(broker, new CdcHydrator(store, new CdcHydratorOptions
        {
            ShouldHydrate = options?.ShouldHydrate,
            OnAlert = options?.OnAlert,
            DeadLetterOnMissingBlob = options?.DeadLetterOnMissingBlob ?? false,
        }), options!)
    {
    }

    internal CdcConsumer(IArteriaBrokerOps broker, CdcHydrator hydrator, CdcConsumerOptions options)
    {
        _broker = broker ?? throw new ArgumentNullException(nameof(broker));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _processor = new CdcDeliveryProcessor(hydrator, options);
        // Ordered mode must never process two deliveries concurrently (or same-key order breaks).
        var concurrency = options.Mode == Mode.Ordered
            ? 1
            : Math.Max(1, options.MaxConcurrentDeliveries);
        _deliverySlots = new SemaphoreSlim(concurrency, concurrency);
        var queueCapacity = Math.Max(1, options.MaxQueuedDeliveries);
        _queue = Channel.CreateBounded<QueuedDelivery>(new BoundedChannelOptions(queueCapacity)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait,
        });
    }

    public CdcConsumerOptions Options => _options;

    /// <summary>Starts the broker, declares the subscription and begins hydrating deliveries.</summary>
    public async Task StartAsync(
        IEnumerable<string> topics,
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(topics);
        ArgumentNullException.ThrowIfNull(handler);
        EnsureSubscriptionName();
        await _broker.StartAsync(ct).ConfigureAwait(false);
        await SubscribeAsync(topics, handler, ct).ConfigureAwait(false);
    }

    /// <summary>Declares the subscription on an already-started broker and consumes it.</summary>
    public async Task SubscribeAsync(
        IEnumerable<string> topics,
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(topics);
        ArgumentNullException.ThrowIfNull(handler);
        EnsureSubscriptionName();
        var list = topics.ToList();
        StartPump(handler, ct);
        await _broker.DeclareSubscriptionAsync(
            _options.SubscriptionName, list, _options.Mode, _options.Retry, ct).ConfigureAwait(false);
        await _broker.ConsumeWithConnectionAsync(
            _options.SubscriptionName,
            _options.Credit,
            (connection, delivery) => DispatchTracked(connection, delivery))
            .ConfigureAwait(false);
    }

    private void StartPump(Func<HydratedChange, CancellationToken, Task> handler, CancellationToken ct)
    {
        lock (_lifecycleLock)
        {
            if (_pumpTask is not null || _stopping)
            {
                return;
            }
            _pumpCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var token = _pumpCts.Token;
            _pumpTask = Task.Run(() => PumpAsync(handler, token), CancellationToken.None);
        }
    }

    private void DispatchTracked(Connection connection, Delivery delivery)
    {
        lock (_lifecycleLock)
        {
            if (_stopping)
            {
                return;
            }
            if (!_queue.Writer.TryWrite(new QueuedDelivery(connection, delivery)))
            {
                _options.Log?.Invoke($"queued delivery backlog full; leaving tag {delivery.Tag} unacknowledged for redelivery");
                return;
            }
            _inFlight++;
        }
    }

    private void CompleteSettled(int count)
    {
        TaskCompletionSource? drained = null;
        lock (_lifecycleLock)
        {
            _inFlight -= count;
            if (_inFlight <= 0)
            {
                _inFlight = 0;
                if (_drained is not null)
                {
                    drained = _drained;
                    _drained = null;
                }
            }
        }
        drained?.TrySetResult();
    }

    private async Task PumpAsync(
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct)
    {
        try
        {
            var reader = _queue.Reader;
            while (await reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                var batch = new List<QueuedDelivery>(Math.Max(1, _options.BatchSize));
                if (!reader.TryRead(out var first))
                {
                    continue;
                }
                batch.Add(first);
                await GatherBatchAsync(reader, batch, ct).ConfigureAwait(false);
                await DispatchBatchAsync(batch, handler, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception e)
        {
            _options.Log?.Invoke($"CDC consumer pump stopped: {e.Message}");
        }
    }

    private async Task GatherBatchAsync(
        ChannelReader<QueuedDelivery> reader,
        List<QueuedDelivery> batch,
        CancellationToken ct)
    {
        var max = Math.Max(1, _options.BatchSize);
        while (batch.Count < max && reader.TryRead(out var extra))
        {
            batch.Add(extra);
        }
        if (batch.Count >= max || _options.BatchLinger <= TimeSpan.Zero || reader.TryPeek(out _))
        {
            return;
        }
        try
        {
            await Task.Delay(_options.BatchLinger, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return;
        }
        while (batch.Count < max && reader.TryRead(out var extra))
        {
            batch.Add(extra);
        }
    }

    private async Task DispatchBatchAsync(
        List<QueuedDelivery> batch,
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct)
    {
        try
        {
            var bodies = new List<byte[]>(batch.Count);
            foreach (var item in batch)
            {
                bodies.Add(item.Delivery.Body);
            }
            IReadOnlyList<CdcProcessingOutcome> hydrated;
            try
            {
                hydrated = await _processor.HydrateBatchAsync(bodies, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                CompleteSettled(batch.Count);
                return;
            }
            catch (Exception e)
            {
                hydrated = Enumerable.Repeat(
                    new CdcProcessingOutcome(CdcSettlement.Retry, e.Message), batch.Count).ToList();
            }

            if (_options.Mode == Mode.Ordered)
            {
                await ProcessOrderedBatchAsync(batch, hydrated, handler, ct).ConfigureAwait(false);
            }
            else
            {
                _ = ProcessSharedBatchAsync(batch, hydrated, handler, ct);
            }
        }
        catch (Exception e)
        {
            _options.Log?.Invoke($"cannot dispatch CDC batch: {e.Message}");
            CompleteSettled(batch.Count);
        }
    }

    private async Task ProcessOrderedBatchAsync(
        List<QueuedDelivery> batch,
        IReadOnlyList<CdcProcessingOutcome> hydrated,
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct)
    {
        var outcomes = new CdcProcessingOutcome[batch.Count];
        try
        {
            for (var i = 0; i < batch.Count; i++)
            {
                outcomes[i] = await ApplyHandlerAsync(hydrated[i], handler, ct).ConfigureAwait(false);
            }
            await SettleBatchAsync(batch, outcomes).ConfigureAwait(false);
        }
        finally
        {
            CompleteSettled(batch.Count);
        }
    }

    private async Task ProcessSharedBatchAsync(
        List<QueuedDelivery> batch,
        IReadOnlyList<CdcProcessingOutcome> hydrated,
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct)
    {
        var outcomes = new CdcProcessingOutcome?[batch.Count];
        try
        {
            var tasks = new List<Task>(batch.Count);
            for (var i = 0; i < batch.Count; i++)
            {
                var idx = i;
                tasks.Add(Task.Run(async () =>
                {
                    try
                    {
                        await _deliverySlots.WaitAsync(ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        outcomes[idx] = new CdcProcessingOutcome(CdcSettlement.Retry, "consumer stopped");
                        return;
                    }
                    try
                    {
                        outcomes[idx] = await ApplyHandlerAsync(hydrated[idx], handler, ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        outcomes[idx] = new CdcProcessingOutcome(CdcSettlement.Retry, "consumer stopped");
                    }
                    finally
                    {
                        _deliverySlots.Release();
                    }
                }, CancellationToken.None));
            }
            await Task.WhenAll(tasks).ConfigureAwait(false);
            var finalized = new List<CdcProcessingOutcome>(batch.Count);
            for (var i = 0; i < batch.Count; i++)
            {
                finalized.Add(outcomes[i] ?? new CdcProcessingOutcome(CdcSettlement.Retry, "handler did not complete"));
            }
            await SettleBatchAsync(batch, finalized).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _options.Log?.Invoke($"cannot process CDC batch: {e.Message}");
        }
        finally
        {
            CompleteSettled(batch.Count);
        }
    }

    private static async Task<CdcProcessingOutcome> ApplyHandlerAsync(
        CdcProcessingOutcome hydrated,
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct)
    {
        if (hydrated.Change is null)
        {
            return hydrated;
        }
        try
        {
            await handler(hydrated.Change, ct).ConfigureAwait(false);
            return hydrated;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (CdcDeadLetterException e)
        {
            return new CdcProcessingOutcome(CdcSettlement.DeadLetter, e.Message, hydrated.Change, hydrated.Skipped);
        }
        catch (Exception e)
        {
            return new CdcProcessingOutcome(CdcSettlement.Retry, e.Message, hydrated.Change, hydrated.Skipped);
        }
    }

    private async Task SettleBatchAsync(
        List<QueuedDelivery> batch,
        IReadOnlyList<CdcProcessingOutcome> outcomes)
    {
        var ackGroups = new Dictionary<Connection, List<ulong>>(ReferenceEqualityComparer.Instance);
        for (var i = 0; i < batch.Count; i++)
        {
            if (outcomes[i].Settlement != CdcSettlement.Ack)
            {
                continue;
            }
            var item = batch[i];
            if (!ackGroups.TryGetValue(item.Connection, out var tags))
            {
                tags = new List<ulong>();
                ackGroups[item.Connection] = tags;
            }
            tags.Add(item.Delivery.Tag);
        }

        foreach (var group in ackGroups)
        {
            try
            {
                await _broker.AckManyOnAsync(group.Key, group.Value).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                _options.Log?.Invoke($"cannot settle CDC ACK batch: {e.Message}");
            }
        }

        for (var i = 0; i < batch.Count; i++)
        {
            var outcome = outcomes[i];
            if (outcome.Settlement == CdcSettlement.Ack)
            {
                continue;
            }
            var item = batch[i];
            try
            {
                await _broker.NackOnAsync(
                    item.Connection,
                    item.Delivery.Tag,
                    outcome.Settlement == CdcSettlement.DeadLetter,
                    Truncate(outcome.Reason)).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                _options.Log?.Invoke($"cannot settle delivery {item.Delivery.Tag}: {e.Message}");
            }
        }
    }

    public Task SubscribeAsync<T>(
        IEnumerable<string> topics,
        Func<CdcChange<T>, CancellationToken, Task> handler,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        return SubscribeAsync(topics, (change, token) => handler(change.ToChange<T>(), token), ct);
    }

    public Task StartAsync<T>(
        IEnumerable<string> topics,
        Func<CdcChange<T>, CancellationToken, Task> handler,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        return StartAsync(topics, (change, token) => handler(change.ToChange<T>(), token), ct);
    }

    /// <summary>
    /// Stops consuming, waits for all accepted in-flight deliveries to settle, then disposes the
    /// delivery slots. Idempotent and safe before or after StartAsync.
    /// </summary>
    public Task StopAsync()
    {
        lock (_lifecycleLock)
        {
            if (_stopTask is not null)
            {
                return _stopTask;
            }
            _stopping = true;
            _stopTask = StopCoreAsync();
            return _stopTask;
        }
    }

    private async Task StopCoreAsync()
    {
        try
        {
            if (!string.IsNullOrWhiteSpace(_options.SubscriptionName))
            {
                await _broker.StopConsumingAsync(_options.SubscriptionName).ConfigureAwait(false);
            }
        }
        finally
        {
            while (true)
            {
                Task? wait;
                lock (_lifecycleLock)
                {
                    if (_inFlight == 0)
                    {
                        break;
                    }
                    _drained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    wait = _drained.Task;
                }
                await wait.ConfigureAwait(false);
            }
            CancellationTokenSource? pumpCts;
            Task? pumpTask;
            lock (_lifecycleLock)
            {
                pumpCts = _pumpCts;
                pumpTask = _pumpTask;
                _pumpCts = null;
                _pumpTask = null;
            }
            if (pumpCts is not null)
            {
                pumpCts.Cancel();
                if (pumpTask is not null)
                {
                    try { await pumpTask.ConfigureAwait(false); } catch { }
                }
                pumpCts.Dispose();
            }
            lock (_lifecycleLock)
            {
                if (!_slotsDisposed)
                {
                    _slotsDisposed = true;
                    _deliverySlots.Dispose();
                }
            }
        }
    }

    internal bool DeliverySlotsDisposed
    {
        get
        {
            lock (_lifecycleLock)
            {
                return _slotsDisposed;
            }
        }
    }

    public Task<NackOutcome> HandleDeliveryAsync(
        Delivery delivery,
        Func<HydratedChange, CancellationToken, Task>? handler = null,
        CancellationToken ct = default)
    {
        return DispatchAndSettleCoreAsync(null, delivery, handler, ct);
    }

    private async Task DispatchAndSettleAsync(
        Connection? connection,
        Delivery delivery,
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct)
    {
        try
        {
            await DispatchAndSettleCoreAsync(connection, delivery, handler, ct).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _options.Log?.Invoke($"cannot settle delivery {delivery.Tag}: {e.Message}");
        }
    }

    private async Task<NackOutcome> DispatchAndSettleCoreAsync(
        Connection? connection,
        Delivery delivery,
        Func<HydratedChange, CancellationToken, Task>? handler,
        CancellationToken ct)
    {
        CdcProcessingOutcome outcome;
        try
        {
            outcome = await _processor.ProcessAsync(delivery.Body, handler, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception e)
        {
            outcome = new CdcProcessingOutcome(CdcSettlement.Retry, e.Message);
        }

        switch (outcome.Settlement)
        {
            case CdcSettlement.Ack:
                await _broker.AckOnAsync(connection, delivery.Tag).ConfigureAwait(false);
                return new NackOutcome(CdcSettlement.Ack, outcome.Reason, outcome.Skipped, outcome.Change is not null);
            case CdcSettlement.DeadLetter:
                await _broker.NackOnAsync(connection, delivery.Tag, true, Truncate(outcome.Reason)).ConfigureAwait(false);
                return new NackOutcome(CdcSettlement.DeadLetter, outcome.Reason, outcome.Skipped, outcome.Change is not null);
            default:
                await _broker.NackOnAsync(connection, delivery.Tag, false, Truncate(outcome.Reason)).ConfigureAwait(false);
                return new NackOutcome(CdcSettlement.Retry, outcome.Reason, outcome.Skipped, outcome.Change is not null);
        }
    }

    private static string Truncate(string? reason)
    {
        if (string.IsNullOrEmpty(reason))
        {
            return "CDC processing failed";
        }
        return reason.Length > 1000 ? reason[..1000] : reason;
    }

    private void EnsureSubscriptionName()
    {
        if (string.IsNullOrWhiteSpace(_options.SubscriptionName))
        {
            throw new InvalidOperationException("CdcConsumerOptions.SubscriptionName is required");
        }
    }

    public sealed record NackOutcome(
        CdcSettlement Settlement,
        string? Reason,
        bool Skipped,
        bool Hydrated);
}
