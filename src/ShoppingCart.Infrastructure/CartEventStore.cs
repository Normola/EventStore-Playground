using KurrentDB.Client;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure;

/// <summary>A cart's history as read from the store, with the revision it was read at.</summary>
/// <param name="Revision">The last event's position in the stream, or null if the stream does not exist.</param>
public sealed record CartHistory(IReadOnlyList<ICartEvent> Events, ulong? Revision);

/// <summary>
/// Stores each cart as its own stream, named <c>cart-{id}</c>. The "cart-" prefix
/// puts every cart in the "cart" category, which KurrentDB's $by_category
/// projection turns into a single <c>$ce-cart</c> stream.
/// </summary>
public sealed class CartEventStore(KurrentDBClient client)
{
    public const string Category = "cart";

    public static string StreamName(Guid cartId) => $"{Category}-{cartId:N}";

    public async Task<CartHistory> ReadAsync(Guid cartId, CancellationToken ct = default)
    {
        var result = client.ReadStreamAsync(Direction.Forwards, StreamName(cartId), StreamPosition.Start, cancellationToken: ct);
        if (await result.ReadState == ReadState.StreamNotFound)
            return new CartHistory([], null);

        var events = new List<ICartEvent>();
        ulong? revision = null;
        await foreach (var resolved in result.WithCancellation(ct))
        {
            revision = resolved.Event.EventNumber.ToUInt64();
            if (CartEventSerializer.Deserialize(resolved.Event.EventType, resolved.Event.Data.Span) is { } e)
                events.Add(e);
        }
        return new CartHistory(events, revision);
    }

    /// <summary>
    /// Appends events only if the stream is still at <paramref name="expectedRevision"/>
    /// (null = the stream must not exist yet). Otherwise KurrentDB throws
    /// <see cref="WrongExpectedVersionException"/>: someone else changed the cart first.
    /// </summary>
    /// <returns>The stream's new revision.</returns>
    public async Task<ulong> AppendAsync(Guid cartId, ulong? expectedRevision, IReadOnlyList<ICartEvent> events, CancellationToken ct = default)
    {
        if (events.Count == 0)
            throw new ArgumentException("Nothing to append.", nameof(events));

        var expected = expectedRevision is { } r ? StreamState.StreamRevision(r) : StreamState.NoStream;
        var data = events.Select(e =>
        {
            var (type, json) = CartEventSerializer.Serialize(e);
            return new EventData(Uuid.NewUuid(), type, json);
        });

        await client.AppendToStreamAsync(StreamName(cartId), expected, data, cancellationToken: ct);

        // Revisions are zero-based and the append was all-or-nothing, so the new
        // revision is the old one plus the number of events written.
        return expectedRevision is { } before ? before + (ulong)events.Count : (ulong)events.Count - 1;
    }
}
