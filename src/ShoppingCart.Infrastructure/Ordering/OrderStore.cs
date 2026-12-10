using System.Text.Json;
using KurrentDB.Client;
using ShoppingCart.Domain.Ordering;

namespace ShoppingCart.Infrastructure.Ordering;

public sealed record OrderHistory(IReadOnlyList<IOrderEvent> Events, ulong? Revision);

/// <summary>Each order's checkout progress, as its own stream: <c>order-{id}</c>.</summary>
public sealed class OrderStore(KurrentDBClient client)
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private static readonly Dictionary<string, Type> ByName = new[]
    {
        typeof(OrderPlaced), typeof(StockReserved), typeof(StockReservationFailed), typeof(PaymentTaken),
        typeof(PaymentFailed), typeof(StockReleased), typeof(OrderConfirmed), typeof(OrderCancelled),
    }.ToDictionary(t => t.Name);

    public static string StreamName(Guid orderId) => $"order-{orderId:N}";

    public async Task<OrderHistory> ReadAsync(Guid orderId, CancellationToken ct = default)
    {
        var result = client.ReadStreamAsync(Direction.Forwards, StreamName(orderId), StreamPosition.Start, cancellationToken: ct);
        if (await result.ReadState == ReadState.StreamNotFound)
            return new OrderHistory([], null);

        var events = new List<IOrderEvent>();
        ulong? revision = null;
        await foreach (var e in result.WithCancellation(ct))
        {
            revision = e.Event.EventNumber.ToUInt64();
            if (ByName.TryGetValue(e.Event.EventType, out var type))
                events.Add((IOrderEvent)JsonSerializer.Deserialize(e.Event.Data.Span, type, Json)!);
        }
        return new OrderHistory(events, revision);
    }

    /// <summary>Appends one event if the stream is still at <paramref name="expectedRevision"/> (null = must not exist).</summary>
    public Task AppendAsync(Guid orderId, ulong? expectedRevision, IOrderEvent @event, CancellationToken ct = default) =>
        client.AppendToStreamAsync(
            StreamName(orderId),
            expectedRevision is { } r ? StreamState.StreamRevision(r) : StreamState.NoStream,
            [new EventData(Uuid.NewUuid(), @event.GetType().Name, JsonSerializer.SerializeToUtf8Bytes(@event, @event.GetType(), Json))],
            cancellationToken: ct);
}
