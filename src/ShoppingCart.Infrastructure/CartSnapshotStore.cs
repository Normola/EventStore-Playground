using System.Text.Json;
using System.Text.Json.Serialization;
using KurrentDB.Client;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure;

/// <summary>A cart's state as of <paramref name="Revision"/>: the result of folding events 0..Revision.</summary>
/// <param name="SchemaVersion">The shape of <paramref name="State"/>. A snapshot of another version is ignored.</param>
public sealed record CartSnapshot(int SchemaVersion, ulong Revision, Cart State);

/// <summary>
/// Keeps the latest snapshot of each cart in its own stream, <c>cartsnapshot-{id}</c>.
/// <list type="bullet">
///   <item>A snapshot is a cache, not a fact: the cart stream stays the source of truth, and
///   any snapshot can be deleted or ignored without losing anything.</item>
///   <item>The stream's metadata sets <c>$maxCount = 1</c>, so KurrentDB keeps only the latest.</item>
///   <item>The "cartsnapshot" category is not "cart", so snapshots never appear in <c>$ce-cart</c>
///   and projections never see them.</item>
/// </list>
/// </summary>
public sealed class CartSnapshotStore(KurrentDBClient client)
{
    /// <summary>Bump this when <see cref="Cart"/> changes shape: old snapshots are then ignored and rebuilt.</summary>
    public const int CurrentSchemaVersion = 1;

    public const string EventType = "CartSnapshot";

    public static string StreamName(Guid cartId) => $"cartsnapshot-{cartId:N}";

    internal static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        Converters = { new JsonStringEnumConverter() },
    };

    /// <summary>The latest snapshot, or null if there is none or it has another schema version.</summary>
    public async Task<CartSnapshot?> ReadAsync(Guid cartId, CancellationToken ct = default)
    {
        var result = client.ReadStreamAsync(Direction.Backwards, StreamName(cartId), StreamPosition.End, maxCount: 1, cancellationToken: ct);
        if (await result.ReadState == ReadState.StreamNotFound)
            return null;

        await foreach (var e in result.WithCancellation(ct))
        {
            var snapshot = Deserialize(e.Event.Data.Span);
            return snapshot?.SchemaVersion == CurrentSchemaVersion ? snapshot : null;
        }
        return null;
    }

    /// <summary>Saves a snapshot. Last write wins: a snapshot is only ever a shortcut.</summary>
    public async Task WriteAsync(Guid cartId, Cart state, ulong revision, CancellationToken ct = default) =>
        await WriteAsync(cartId, new CartSnapshot(CurrentSchemaVersion, revision, state), ct);

    public async Task WriteAsync(Guid cartId, CartSnapshot snapshot, CancellationToken ct = default)
    {
        var stream = StreamName(cartId);
        var data = new EventData(Uuid.NewUuid(), EventType, Serialize(snapshot));
        var written = await client.AppendToStreamAsync(stream, StreamState.Any, [data], cancellationToken: ct);

        // On the first snapshot, tell KurrentDB to keep only the latest one.
        if (written.NextExpectedStreamState == StreamState.StreamRevision(0))
            await client.SetStreamMetadataAsync(stream, StreamState.Any, new StreamMetadata(maxCount: 1), cancellationToken: ct);
    }

    public static byte[] Serialize(CartSnapshot snapshot) => JsonSerializer.SerializeToUtf8Bytes(snapshot, Json);

    public static CartSnapshot? Deserialize(ReadOnlySpan<byte> data)
    {
        try
        {
            return JsonSerializer.Deserialize<CartSnapshot>(data, Json);
        }
        catch (JsonException)
        {
            return null; // An unreadable snapshot is no snapshot: fall back to the full stream.
        }
    }
}
