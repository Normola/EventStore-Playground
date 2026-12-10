using System.Diagnostics;
using KurrentDB.Client;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure;

/// <summary>What a handled command wrote.</summary>
/// <param name="Events">The new events; empty if the command changed nothing. For a duplicate, the events the original wrote.</param>
/// <param name="Revision">The stream's revision afterwards (null if the stream still doesn't exist).
/// A caller can wait for read models to reach this revision to read its own write.</param>
/// <param name="AlreadyProcessed">True if this command ID had already been handled, so nothing new was written.</param>
public sealed record CommandResult(IReadOnlyList<ICartEvent> Events, ulong? Revision, bool AlreadyProcessed = false);

/// <summary>
/// The write side of CQRS for carts: load history → rebuild state → decide → append.
/// The append checks the revision that was read, so two writers can never both
/// succeed on the same version of a cart.
/// </summary>
public sealed class CartCommandHandler(CartEventStore store, TimeProvider? clock = null)
{
    private readonly TimeProvider _clock = clock ?? TimeProvider.System;

    /// <summary>Handles a command once. A concurrent change surfaces as <see cref="WrongExpectedVersionException"/>.</summary>
    public Task<CommandResult> HandleAsync(ICartCommand command, CancellationToken ct = default) =>
        HandleAsync(command, commandId: null, ct);

    /// <summary>
    /// Handles a command once. With a <paramref name="commandId"/> (chosen by the caller,
    /// and reused when the caller retries), a command that was already handled is not
    /// handled again: the result reports <see cref="CommandResult.AlreadyProcessed"/>.
    /// </summary>
    public async Task<CommandResult> HandleAsync(ICartCommand command, Guid? commandId, CancellationToken ct = default)
    {
        var started = Stopwatch.GetTimestamp();
        var outcome = "error";
        try
        {
            var history = await store.ReadAsync(command.CartId, ct);

            // The command ID is recorded in the metadata of the events it wrote.
            if (commandId is { } id && history.CommandIds.Contains(id))
            {
                outcome = "duplicate";
                return new CommandResult(history.WrittenBy(id), history.Revision, AlreadyProcessed: true);
            }

            var state = CartDecider.Fold(history.Events);
            IReadOnlyList<ICartEvent> newEvents;
            try
            {
                newEvents = CartDecider.Decide(command, state, _clock.GetUtcNow());
            }
            catch (CartRuleViolation)
            {
                outcome = "rejected";
                throw;
            }

            if (newEvents.Count == 0)
            {
                outcome = "unchanged";
                return new CommandResult(newEvents, history.Revision);
            }

            try
            {
                var revision = await store.AppendAsync(command.CartId, history.Revision, newEvents, commandId, ct);
                outcome = "ok";
                return new CommandResult(newEvents, revision);
            }
            catch (WrongExpectedVersionException)
            {
                outcome = "conflict";
                throw;
            }
        }
        finally
        {
            Telemetry.CommandDuration.Record(
                Stopwatch.GetElapsedTime(started).TotalMilliseconds,
                new KeyValuePair<string, object?>("command", command.GetType().Name),
                new KeyValuePair<string, object?>("outcome", outcome));
        }
    }

    /// <summary>Backoff between retries after a timeout or an unreachable server.</summary>
    public RetryPolicy TransientRetry { get; set; } = new(5, TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(2));

    /// <summary>
    /// Handles a command, retrying when that is safe:
    /// <list type="bullet">
    ///   <item>On a concurrency conflict it re-reads the cart and decides again against the
    ///   fresh state. The rules run again, so a retry can still be rejected (for example,
    ///   if the other writer checked the cart out).</item>
    ///   <item>On a timeout or an unreachable server, only if there is a <paramref name="commandId"/>.
    ///   A timeout means "it may or may not have been written", and only the command ID
    ///   makes trying again harmless.</item>
    /// </list>
    /// </summary>
    public async Task<CommandResult> HandleWithRetryAsync(ICartCommand command, Guid? commandId = null, int maxAttempts = 3,
        CancellationToken ct = default)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await HandleAsync(command, commandId, ct);
            }
            catch (WrongExpectedVersionException) when (attempt < maxAttempts)
            {
                // Someone else appended first: loop round, read again and re-decide.
            }
            catch (Exception ex) when (commandId is not null && IsTransient(ex) && attempt < Math.Max(maxAttempts, TransientRetry.MaxAttempts))
            {
                await Task.Delay(TransientRetry.DelayFor(attempt), ct);
            }
        }
    }

    /// <summary>Failures where the write may or may not have happened, and trying again later may work.</summary>
    public static bool IsTransient(Exception ex) => ex switch
    {
        Grpc.Core.RpcException { StatusCode: Grpc.Core.StatusCode.DeadlineExceeded or Grpc.Core.StatusCode.Unavailable } => true,
        TimeoutException => true,
        _ when ex.InnerException is { } inner => IsTransient(inner),
        _ => false,
    };
}
