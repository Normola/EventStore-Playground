namespace ShoppingCart.Domain;

/// <summary>
/// Requests to change a cart. Commands are named in the imperative and can be
/// rejected: the decider checks them against the current state first.
/// </summary>
public interface ICartCommand
{
    Guid CartId { get; }
}

public sealed record OpenCart(Guid CartId, Guid CustomerId) : ICartCommand;

public sealed record AddItem(Guid CartId, string Sku, string Name, decimal UnitPrice, int Quantity) : ICartCommand;

public sealed record ChangeQuantity(Guid CartId, string Sku, int Quantity) : ICartCommand;

public sealed record RemoveItem(Guid CartId, string Sku) : ICartCommand;

public sealed record ApplyDiscount(Guid CartId, string Code, decimal Percent) : ICartCommand;

public sealed record Checkout(Guid CartId) : ICartCommand;

public sealed record AbandonCart(Guid CartId) : ICartCommand;
