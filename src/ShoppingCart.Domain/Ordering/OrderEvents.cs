namespace ShoppingCart.Domain.Ordering;

/// <summary>
/// What happened during checkout, recorded in the order's own stream (<c>order-{id}</c>).
/// The order ID is the cart ID: one cart is checked out at most once, so it is a
/// natural key that makes starting the process idempotent.
/// </summary>
public interface IOrderEvent
{
    Guid OrderId { get; }
}

public sealed record OrderLine(string Sku, string Name, int Quantity, decimal UnitPrice);

public sealed record OrderPlaced(Guid OrderId, Guid CustomerId, OrderLine[] Lines, decimal Total, DateTimeOffset PlacedAt) : IOrderEvent;

public sealed record StockReserved(Guid OrderId) : IOrderEvent;

public sealed record StockReservationFailed(Guid OrderId, string Reason) : IOrderEvent;

public sealed record PaymentTaken(Guid OrderId, string PaymentReference, decimal Amount) : IOrderEvent;

public sealed record PaymentFailed(Guid OrderId, string Reason) : IOrderEvent;

/// <summary>Compensation: undoes <see cref="StockReserved"/> after a later step failed.</summary>
public sealed record StockReleased(Guid OrderId) : IOrderEvent;

public sealed record OrderConfirmed(Guid OrderId, DateTimeOffset ConfirmedAt) : IOrderEvent;

public sealed record OrderCancelled(Guid OrderId, string Reason, DateTimeOffset CancelledAt) : IOrderEvent;
