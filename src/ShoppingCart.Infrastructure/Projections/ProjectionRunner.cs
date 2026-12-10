using System.Text.Json;
using KurrentDB.Client;
using Npgsql;

namespace ShoppingCart.Infrastructure.Projections;

/// <summary>
/// Feeds one projection from a KurrentDB stream (by default <c>$ce-cart</c>, every
/// cart's events). For each event it opens a transaction, applies the event, saves
/// the checkpoint and commits, so a crash at any point either keeps both changes or
/// neither. On restart it subscribes from the saved checkpoint.
/// </summary>
public sealed class ProjectionRunner(KurrentDBClient client, NpgsqlDataSource db, IProjection projection, string sourceStream = "$ce-cart")
{
    private readonly CheckpointStore _checkpoints = new(db);
    private TaskCompletionSource _caughtUp = NewSignal();
    private long _processed;

    public IProjection Projection => projection;

    /// <summary>Position in the source stream of the last event handled, or null before the first.</summary>
    public ulong? Checkpoint { get; private set; }

    /// <summary>Events handled since this runner started.</summary>
    public long EventsProcessed => Interlocked.Read(ref _processed);

    /// <summary>Completes the first time the subscription reaches the end of the stream.</summary>
    public Task CaughtUp => _caughtUp.Task;

    /// <summary>Called when an event can't be read, instead of stopping the projection.</summary>
    public Action<string>? OnWarning { get; set; }

    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        await _checkpoints.EnsureSchemaAsync(ct);
        await using var conn = await db.OpenConnectionAsync(ct);
        await conn.ExecAsync(null, projection.Schema, ct);
    }

    /// <summary>Empties the read model and forgets the checkpoint, so the next run replays from the start.</summary>
    public async Task ResetAsync(CancellationToken ct = default)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await conn.ExecAsync(tx, projection.ResetSql, ct);
        await CheckpointStore.DeleteAsync(projection.Name, conn, tx, ct);
        await tx.CommitAsync(ct);
        Checkpoint = null;
    }

    /// <summary>Starts running in the background. Cancel the token to stop it.</summary>
    public Task StartAsync(CancellationToken ct)
    {
        // Reset here, before returning, so a caller that reads CaughtUp straight
        // after this call gets the signal for this run, not a stale one.
        _caughtUp = NewSignal();
        return Task.Run(async () =>
        {
            try
            {
                await RunAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
            }
            catch (Exception ex)
            {
                // Anyone waiting for CaughtUp sees the failure instead of a timeout.
                _caughtUp.TrySetException(ex);
                throw;
            }
        }, CancellationToken.None);
    }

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

        var @event = default(Domain.ICartEvent);
        if (record is not null && !record.EventType.StartsWith('$'))
        {
            try
            {
                @event = CartEventSerializer.Deserialize(record.EventType, record.Data.Span);
            }
            catch (JsonException ex)
            {
                OnWarning?.Invoke($"{projection.Name}: skipped unreadable {record.EventType} in {record.EventStreamId}: {ex.Message}");
            }
        }

        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        if (@event is not null && record is not null)
        {
            var context = new EventContext(
                record.EventStreamId,
                record.EventNumber.ToUInt64(),
                position,
                new DateTimeOffset(DateTime.SpecifyKind(record.Created, DateTimeKind.Utc)));
            await projection.ApplyAsync(@event, context, conn, tx, ct);
        }
        // Unknown or unreadable events still advance the checkpoint, so they're not retried forever.
        await CheckpointStore.SaveAsync(projection.Name, position, conn, tx, ct);
        await tx.CommitAsync(ct);

        Checkpoint = position;
        Interlocked.Increment(ref _processed);
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
