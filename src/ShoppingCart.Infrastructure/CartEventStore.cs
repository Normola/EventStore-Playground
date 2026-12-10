using System.Text.Json;
using KurrentDB.Client;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure;

/// <summary>A cart's history as read from the store, with the revision it was read at.</summary>
/// <param name="Events">The events this code understands, oldest first.</param>
/// <param name="Revision">The last event's position in the stream, or null if the stream does not exist.</param>
/// <param name="CommandIds">For each entry in <paramref name="Events"/>, the ID of the command that wrote it (if one was given).</param>
public sealed record CartHistory(IReadOnlyList<ICartEvent> Events, ulong? Revision, IReadOnlyList<Guid?> CommandIds)
{
    public static readonly CartHistory Empty = new([], null, []);

    /// <summary>The events a given command wrote; empty if that command never wrote anything here.</summary>
    public IReadOnlyList<ICartEvent> WrittenBy(Guid commandId) =>
        Events.Where((_, i) => CommandIds[i] == commandId).ToList();
}

/// <summary>
/// Stores each cart as its own stream, named <c>cart-{id}</c>. The "cart-" prefix
/// puts every cart in the "cart" category, which KurrentDB's $by_category
/// projection turns into a single <c>$ce-cart</c> stream.
/// </summary>
public sealed class CartEventStore(KurrentDBClient client)
{
    public const string Category = "cart";

    public static string StreamName(Guid cartId) => $"{Category}-{cartId:N}";

    public Task<CartHistory> ReadAsync(Guid cartId, CancellationToken ct = default) => ReadAsync(cartId, 0, ct);

    /// <summary>
    /// Reads the events from <paramref name="fromRevision"/> on (used after a snapshot).
    /// <see cref="CartHistory.Revision"/> is null when there are no events at or after it.
    /// </summary>
    public async Task<CartHistory> ReadAsync(Guid cartId, ulong fromRevision, CancellationToken ct = default)
    {
        var result = client.ReadStreamAsync(Direction.Forwards, StreamName(cartId), new StreamPosition(fromRevision), cancellationToken: ct);
        if (await result.ReadState == ReadState.StreamNotFound)
            return CartHistory.Empty;

        var events = new List<ICartEvent>();
        var commandIds = new List<Guid?>();
        ulong? revision = null;
        await foreach (var resolved in result.WithCancellation(ct))
        {
            revision = resolved.Event.EventNumber.ToUInt64();
            if (CartEventSerializer.Deserialize(resolved.Event.EventType, resolved.Event.Data.Span) is { } e)
            {
                events.Add(e);
                commandIds.Add(ReadCommandId(resolved.Event.Metadata.Span));
            }
        }
        return new CartHistory(events, revision, commandIds);
    }

    /// <summary>
    /// Appends events only if the stream is still at <paramref name="expectedRevision"/>
    /// (null = the stream must not exist yet). Otherwise KurrentDB throws
    /// <see cref="WrongExpectedVersionException"/>: someone else changed the cart first.
    /// <para>
    /// With a <paramref name="commandId"/>, each event records it in its metadata, and the
    /// event IDs are derived from it. Retrying exactly the same append (same events, same
    /// expected revision) is then a no-op in KurrentDB rather than a duplicate.
    /// </para>
    /// </summary>
    /// <returns>The stream's new revision.</returns>
    public async Task<ulong> AppendAsync(Guid cartId, ulong? expectedRevision, IReadOnlyList<ICartEvent> events,
        Guid? commandId = null, CancellationToken ct = default)
    {
        if (events.Count == 0)
            throw new ArgumentException("Nothing to append.", nameof(events));

        var expected = expectedRevision is { } r ? StreamState.StreamRevision(r) : StreamState.NoStream;
        var metadata = commandId is { } id ? JsonSerializer.SerializeToUtf8Bytes(new { commandId = id }) : null;
        var data = events.Select((e, i) =>
        {
            var (type, json) = CartEventSerializer.Serialize(e);
            var eventId = commandId is { } cid ? Uuid.FromGuid(DeterministicId.ForEvent(cid, i)) : Uuid.NewUuid();
            return new EventData(eventId, type, json, metadata);
        });

        await client.AppendToStreamAsync(StreamName(cartId), expected, data, cancellationToken: ct);

        // Revisions are zero-based and the append was all-or-nothing, so the new
        // revision is the old one plus the number of events written.
        return expectedRevision is { } before ? before + (ulong)events.Count : (ulong)events.Count - 1;
    }

    private static Guid? ReadCommandId(ReadOnlySpan<byte> metadata)
    {
        if (metadata.IsEmpty)
            return null;
        try
        {
            var reader = new Utf8JsonReader(metadata);
            using var doc = JsonDocument.ParseValue(ref reader);
            return doc.RootElement.ValueKind == JsonValueKind.Object &&
                   doc.RootElement.TryGetProperty("commandId", out var p) && p.TryGetGuid(out var id)
                ? id
                : null;
        }
        catch (JsonException)
        {
            return null; // Metadata someone else wrote, in a shape we don't use.
        }
    }
}
