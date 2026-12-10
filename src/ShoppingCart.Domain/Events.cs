namespace ShoppingCart.Domain;

/// <summary>
/// Facts that have happened to a cart. Events are named in the past tense,
/// are immutable, and are never deleted: the cart's state is derived from them.
/// </summary>
public interface ICartEvent
{
    Guid CartId { get; }
}

public sealed record CartOpened(Guid CartId, Guid CustomerId, DateTimeOffset OpenedAt) : ICartEvent;

public sealed record ItemAdded(Guid CartId, string Sku, string Name, decimal UnitPrice, int Quantity) : ICartEvent;

public sealed record ItemQuantityChanged(Guid CartId, string Sku, int NewQuantity) : ICartEvent;

public sealed record ItemRemoved(Guid CartId, string Sku) : ICartEvent;

public sealed record DiscountApplied(Guid CartId, string Code, decimal Percent) : ICartEvent;

public sealed record CartCheckedOut(Guid CartId, decimal Total, DateTimeOffset CheckedOutAt) : ICartEvent;

public sealed record CartAbandoned(Guid CartId, DateTimeOffset AbandonedAt) : ICartEvent;
