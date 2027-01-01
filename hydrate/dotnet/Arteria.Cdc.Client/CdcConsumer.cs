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
    /// Maximum concurrent in-flight delivery handlings; bounds Task.Run fan-out. Ignored for
    /// <see cref="Mode.Ordered"/>, which always uses a single sequential delivery slot.
    /// </summary>
    public int MaxConcurrentDeliveries { get; set; } = 64;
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
}

internal interface IArteriaBrokerOps
{
    Task StartAsync(CancellationToken ct = default);
    Task DeclareSubscriptionAsync(string name, IReadOnlyList<string> topics, Mode mode, Retry retry, CancellationToken ct = default);
    Task ConsumeWithConnectionAsync(string subscription, uint credit, Action<Connection, Delivery> onDelivery);
    Task StopConsumingAsync(string subscription);
    Task AckOnAsync(Connection? connection, ulong tag);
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
    private int _inFlight;
    private bool _stopping;
    private bool _slotsDisposed;
    private TaskCompletionSource? _drained;
    private Task? _stopTask;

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
        await _broker.DeclareSubscriptionAsync(
            _options.SubscriptionName, list, _options.Mode, _options.Retry, ct).ConfigureAwait(false);
        await _broker.ConsumeWithConnectionAsync(
            _options.SubscriptionName,
            _options.Credit,
            (connection, delivery) => DispatchTracked(connection, delivery, handler, ct))
            .ConfigureAwait(false);
    }

    private void DispatchTracked(
        Connection connection,
        Delivery delivery,
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct)
    {
        Task task;
        lock (_lifecycleLock)
        {
            if (_stopping)
            {
                return;
            }
            _inFlight++;
            task = DispatchBoundedAsync(connection, delivery, handler, ct);
        }
        _ = CompleteTrackedAsync(task);
    }

    private async Task CompleteTrackedAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch
        {
        }
        TaskCompletionSource? drained = null;
        lock (_lifecycleLock)
        {
            _inFlight--;
            if (_inFlight == 0 && _drained is not null)
            {
                drained = _drained;
                _drained = null;
            }
        }
        drained?.TrySetResult();
    }

    private async Task DispatchBoundedAsync(
        Connection connection,
        Delivery delivery,
        Func<HydratedChange, CancellationToken, Task> handler,
        CancellationToken ct)
    {
        try
        {
            await _deliverySlots.WaitAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return;
        }
        try
        {
            await Task.Run(() => DispatchAndSettleAsync(connection, delivery, handler, ct), CancellationToken.None)
                .ConfigureAwait(false);
        }
        finally
        {
            _deliverySlots.Release();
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
