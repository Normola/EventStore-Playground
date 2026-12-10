using System.Diagnostics;
using System.Net.Sockets;
using System.Text.Json;
using KurrentDB.Client;
using Npgsql;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure.Projections;

/// <summary>
/// Feeds one projection from a KurrentDB stream (by default <c>$ce-cart</c>, every
/// cart's events). For each event it opens a transaction, applies the event, saves
/// the checkpoint and commits, so a crash at any point either keeps both changes or
/// neither. On restart it subscribes from the saved checkpoint.
/// <para>Failures are handled at two levels (lesson 09):</para>
/// <list type="bullet">
///   <item><b>One event fails</b>: a transient error (see <see cref="IsTransient"/>) is retried with
///   backoff per <see cref="Retry"/>. A permanent error, or a transient one that outlasts the
///   retries, parks the event in <c>parked_event</c> and the projection moves on.</item>
///   <item><b>The subscription fails</b> (KurrentDB or Postgres unreachable): it is restarted from
///   the checkpoint with backoff, so no event is skipped.</item>
/// </list>
/// </summary>
public sealed class ProjectionRunner(KurrentDBClient client, NpgsqlDataSource db, IProjection projection, string sourceStream = "$ce-cart")
{
    private readonly CheckpointStore _checkpoints = new(db);
    private readonly ParkedEventStore _parked = new(db);
    private readonly KeyValuePair<string, object?> _tag = new("projection", projection.Name);
    private TaskCompletionSource _caughtUp = NewSignal();
    private long _processed, _retries, _parkedCount, _restarts;

    public IProjection Projection => projection;

    /// <summary>Position in the source stream of the last event handled, or null before the first.</summary>
    public ulong? Checkpoint { get; private set; }

    /// <summary>Events handled since this runner started (including parked ones).</summary>
    public long EventsProcessed => Interlocked.Read(ref _processed);

    /// <summary>Failed attempts that were retried, since this runner started.</summary>
    public long Retries => Interlocked.Read(ref _retries);

    /// <summary>Events parked since this runner started.</summary>
    public long ParkedCount => Interlocked.Read(ref _parkedCount);

    /// <summary>Times the subscription was restarted since this runner started.</summary>
    public long Restarts => Interlocked.Read(ref _restarts);

    /// <summary>Completes the first time the subscription reaches the end of the stream.</summary>
    public Task CaughtUp => _caughtUp.Task;

    /// <summary>Retries for one failing event, and the backoff between subscription restarts.</summary>
    public RetryPolicy Retry { get; set; } = RetryPolicy.Default;

    /// <summary>How many consecutive subscription failures, with no progress between them, before giving up.</summary>
    public int MaxRestarts { get; set; } = 20;

    /// <summary>Which errors are worth retrying. Anything else parks the event straight away.</summary>
    public Func<Exception, bool> IsTransient { get; set; } = DefaultIsTransient;

    /// <summary>Called with a readable message on each retry, park and restart.</summary>
    public Action<string>? OnWarning { get; set; }

    /// <summary>Errors that usually go away by themselves: timeouts, dropped connections, deadlocks.</summary>
    public static bool DefaultIsTransient(Exception ex) => ex switch
    {
        NpgsqlException { IsTransient: true } => true,
        TimeoutException or IOException or SocketException => true,
        _ when ex.InnerException is { } inner => DefaultIsTransient(inner),
        _ => false,
    };

    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        await _checkpoints.EnsureSchemaAsync(ct);
        await _parked.EnsureSchemaAsync(ct);
        await using var conn = await db.OpenConnectionAsync(ct);
        await conn.ExecAsync(null, projection.Schema, ct);
    }

    /// <summary>Empties the read model, its parked events and its checkpoint, so the next run replays from the start.</summary>
    public async Task ResetAsync(CancellationToken ct = default)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await conn.ExecAsync(tx, projection.ResetSql, ct);
        await CheckpointStore.DeleteAsync(projection.Name, conn, tx, ct);
        await ParkedEventStore.DeleteAllAsync(projection.Name, conn, tx, ct);
        await tx.CommitAsync(ct);
        Checkpoint = null;
    }

    /// <summary>
    /// Starts running in the background, restarting the subscription from the checkpoint
    /// if it fails. Cancel the token to stop it.
    /// </summary>
    public Task StartAsync(CancellationToken ct)
    {
        // Reset here, before returning, so a caller that reads CaughtUp straight
        // after this call gets the signal for this run, not a stale one.
        _caughtUp = NewSignal();
        return Task.Run(async () =>
        {
            var failures = 0;
            while (true)
            {
                var processedBefore = EventsProcessed;
                try
                {
                    await RunAsync(ct);
                    return;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    failures = EventsProcessed > processedBefore ? 1 : failures + 1;
                    if (failures > MaxRestarts)
                    {
                        // Anyone waiting for CaughtUp sees the failure instead of a timeout.
                        _caughtUp.TrySetException(ex);
                        throw;
                    }

                    var delay = Retry.DelayFor(failures);
                    Interlocked.Increment(ref _restarts);
                    Telemetry.SubscriptionRestarts.Add(1, _tag);
                    OnWarning?.Invoke($"{projection.Name}: subscription failed ({Describe(ex)}); restarting from checkpoint {Checkpoint?.ToString() ?? "start"} in {delay.TotalMilliseconds:0} ms");
                    try { await Task.Delay(delay, ct); }
                    catch (OperationCanceledException) { return; }
                }
            }
        }, CancellationToken.None);
    }

    /// <summary>Runs one subscription until it fails or is cancelled. No restarts: see <see cref="StartAsync"/>.</summary>
    public async Task RunAsync(CancellationToken ct)
    {
        Checkpoint = await _checkpoints.GetAsync(projection.Name, ct);
        var start = Checkpoint is { } c ? FromStream.After(new StreamPosition(c)) : FromStream.Start;

        await using var subscription = client.SubscribeToStream(sourceStream, start, resolveLinkTos: true, cancellationToken: ct);
        await foreach (var message in subscription.Messages.WithCancellation(ct))
        {
            switch (message)
            {
                case StreamMessage.Event e:
                    await HandleAsync(e.ResolvedEvent, ct);
                    break;
                case StreamMessage.CaughtUp:
                    _caughtUp.TrySetResult();
                    break;
            }
        }
    }

    /// <summary>
    /// Tries every parked event again, oldest first: after fixing the bug that parked them.
    /// Each one that now succeeds is applied and removed in one transaction.
    /// <para>
    /// Careful: a replayed event is applied <i>after</i> later events from the same stream.
    /// That's fine for order-independent read models (counters), but not for ones that need
    /// strict per-stream order; those should be rebuilt instead (lesson 05).
    /// </para>
    /// </summary>
    /// <returns>How many were replayed, and how many still fail.</returns>
    public async Task<(int Replayed, int StillFailing)> ReplayParkedAsync(CancellationToken ct = default)
    {
        int replayed = 0, failing = 0;
        foreach (var p in await _parked.ListAsync(projection.Name, ct))
        {
            try
            {
                var @event = CartEventSerializer.Deserialize(p.EventType, p.Data)
                             ?? throw new InvalidOperationException($"Unknown event type {p.EventType}");
                var context = new EventContext(p.StreamId, p.StreamRevision, p.SourcePosition, p.Created);

                await using var conn = await db.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                await projection.ApplyAsync(@event, context, conn, tx, ct);
                await ParkedEventStore.DeleteAsync(p.Id, conn, tx, ct);
                await tx.CommitAsync(ct);
                replayed++;
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                await _parked.RecordFailedReplayAsync(p.Id, ex, ct);
                failing++;
            }
        }
        return (replayed, failing);
    }

    /// <summary>
    /// Waits until this runner has handled everything currently in the source stream.
    /// <c>$ce-cart</c> is itself filled in the background by KurrentDB's $by_category
    /// projection, so this waits until the stream's end has stopped moving too.
    /// </summary>
    public async Task WaitUntilIdleAsync(TimeSpan? timeout = null, CancellationToken ct = default)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout ?? TimeSpan.FromSeconds(30));

        ulong? lastSeenHead = null;
        while (true)
        {
            var head = await ReadHeadAsync(cts.Token);
            if (head is null || (Checkpoint >= head && head == lastSeenHead))
                return;
            lastSeenHead = Checkpoint >= head ? head : null;
            await Task.Delay(Checkpoint >= head ? 300 : 50, cts.Token);
        }
    }

    /// <summary>How many events the projection is behind the end of its source stream.</summary>
    public async Task<ulong> LagInEventsAsync(CancellationToken ct = default)
    {
        var head = await ReadHeadAsync(ct);
        if (head is null) return 0;
        return Checkpoint is { } c ? (head.Value > c ? head.Value - c : 0) : head.Value + 1;
    }

    private async Task<ulong?> ReadHeadAsync(CancellationToken ct)
    {
        var read = client.ReadStreamAsync(Direction.Backwards, sourceStream, StreamPosition.End, maxCount: 1, cancellationToken: ct);
        if (await read.ReadState == ReadState.StreamNotFound)
            return null;
        await foreach (var e in read)
            return e.OriginalEventNumber.ToUInt64();
        return null;
    }

    private async Task HandleAsync(ResolvedEvent resolved, CancellationToken ct)
    {
        // In $ce-cart each entry is a link to the real event. OriginalEventNumber is the
        // link's position in $ce-cart (our checkpoint); Event is the cart event it points to.
        var position = resolved.OriginalEventNumber.ToUInt64();
        var record = resolved.Event;

        if (record is null || record.EventType.StartsWith('$'))
        {
            await SaveCheckpointOnlyAsync(position, ct); // A link to a deleted event, or a system event.
            return;
        }

        var context = new EventContext(
            record.EventStreamId,
            record.EventNumber.ToUInt64(),
            position,
            new DateTimeOffset(DateTime.SpecifyKind(record.Created, DateTimeKind.Utc)));

        ICartEvent? @event;
        try
        {
            @event = CartEventSerializer.Deserialize(record.EventType, record.Data.Span);
        }
        catch (JsonException ex)
        {
            await ParkAsync(record, context, ex, attempts: 1, ct); // Retrying won't make bad JSON readable.
            return;
        }

        if (@event is null)
        {
            await SaveCheckpointOnlyAsync(position, ct); // An event type this code doesn't know: skip it.
            return;
        }

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var conn = await db.OpenConnectionAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(ct);
                await projection.ApplyAsync(@event, context, conn, tx, ct);
                await CheckpointStore.SaveAsync(projection.Name, position, conn, tx, ct);
                await tx.CommitAsync(ct);
                break;
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                if (!IsTransient(ex) || attempt >= Retry.MaxAttempts)
                {
                    await ParkAsync(record, context, ex, attempt, ct);
                    return;
                }

                var delay = Retry.DelayFor(attempt);
                Interlocked.Increment(ref _retries);
                Telemetry.ProjectionRetries.Add(1, _tag);
                OnWarning?.Invoke($"{projection.Name}: {record.EventType} {record.EventStreamId}@{record.EventNumber} failed ({Describe(ex)}); attempt {attempt} of {Retry.MaxAttempts}, retrying in {delay.TotalMilliseconds:0} ms");
                await Task.Delay(delay, ct);
            }
        }

        Telemetry.EventsProjected.Add(1, _tag);
        Telemetry.ProjectionLag.Record(Math.Max(0, (DateTimeOffset.UtcNow - context.Created).TotalMilliseconds), _tag);
        Advance(position);
    }

    private async Task ParkAsync(EventRecord record, EventContext context, Exception ex, int attempts, CancellationToken ct)
    {
        // Park and advance the checkpoint together, so the event is neither lost nor handled twice.
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await ParkedEventStore.ParkAsync(projection.Name, context, record.EventType, record.Data, ex, attempts, conn, tx, ct);
        await CheckpointStore.SaveAsync(projection.Name, context.SourcePosition, conn, tx, ct);
        await tx.CommitAsync(ct);

        Interlocked.Increment(ref _parkedCount);
        Telemetry.EventsParked.Add(1, _tag);
        OnWarning?.Invoke($"{projection.Name}: PARKED {record.EventType} {record.EventStreamId}@{record.EventNumber} after {attempts} attempt(s): {Describe(ex)}");
        Advance(context.SourcePosition);
    }

    private async Task SaveCheckpointOnlyAsync(ulong position, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await CheckpointStore.SaveAsync(projection.Name, position, conn, null, ct);
        Advance(position);
    }

    private void Advance(ulong position)
    {
        Checkpoint = position;
        Interlocked.Increment(ref _processed);
    }

    private static string Describe(Exception ex)
    {
        var message = ex is Grpc.Core.RpcException rpc ? $"{rpc.StatusCode}: {rpc.Status.Detail}" : ex.Message;
        message = message.Split('\n')[0];
        return $"{ex.GetType().Name}: {(message.Length > 100 ? message[..100] + "…" : message)}";
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
