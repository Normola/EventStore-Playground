using KurrentDB.Client;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure;

/// <summary>What a handled command wrote.</summary>
/// <param name="Events">The new events; empty if the command changed nothing.</param>
/// <param name="Revision">The stream's revision afterwards (null if the stream still doesn't exist).
/// A caller can wait for read models to reach this revision to read its own write.</param>
public sealed record CommandResult(IReadOnlyList<ICartEvent> Events, ulong? Revision);

/// <summary>
/// The write side of CQRS for carts: load history → rebuild state → decide → append.
/// The append checks the revision that was read, so two writers can never both
/// succeed on the same version of a cart.
/// </summary>
public sealed class CartCommandHandler(CartEventStore store, TimeProvider? clock = null)
{
    private readonly TimeProvider _clock = clock ?? TimeProvider.System;

    /// <summary>Handles a command once. A concurrent change surfaces as <see cref="WrongExpectedVersionException"/>.</summary>
    public async Task<CommandResult> HandleAsync(ICartCommand command, CancellationToken ct = default)
    {
        var history = await store.ReadAsync(command.CartId, ct);
        var state = CartDecider.Fold(history.Events);
        var newEvents = CartDecider.Decide(command, state, _clock.GetUtcNow());

        if (newEvents.Count == 0)
            return new CommandResult(newEvents, history.Revision);

        var revision = await store.AppendAsync(command.CartId, history.Revision, newEvents, ct);
        return new CommandResult(newEvents, revision);
    }

    /// <summary>
    /// Handles a command, and on a concurrency conflict re-reads the cart and decides
    /// again against the fresh state. The rules run again, so a retry can still be
    /// rejected (for example, if the other writer checked the cart out).
    /// </summary>
    public async Task<CommandResult> HandleWithRetryAsync(ICartCommand command, int maxAttempts = 3, CancellationToken ct = default)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await HandleAsync(command, ct);
            }
            catch (WrongExpectedVersionException) when (attempt < maxAttempts)
            {
                // Someone else appended first: loop round, read again and re-decide.
            }
        }
    }
}
