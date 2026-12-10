using System.Collections.Immutable;

namespace ShoppingCart.Domain;

public enum CartStatus
{
    /// <summary>No events yet: the stream does not exist.</summary>
    NotOpened,
    Open,
    CheckedOut,
    Abandoned,
}

public sealed record CartLine(string Sku, string Name, decimal UnitPrice, int Quantity)
{
    public decimal LineTotal => UnitPrice * Quantity;
}

public sealed record Discount(string Code, decimal Percent);

/// <summary>
/// The write-side state of a cart. It holds only what the decider needs to
/// enforce the rules; read models (the "Q" in CQRS) are built separately.
/// </summary>
public sealed record Cart(
    Guid Id,
    Guid CustomerId,
    CartStatus Status,
    ImmutableDictionary<string, CartLine> Lines,
    Discount? Discount)
{
    public static readonly Cart Empty =
        new(Guid.Empty, Guid.Empty, CartStatus.NotOpened, ImmutableDictionary<string, CartLine>.Empty, null);

    public decimal Subtotal => Lines.Values.Sum(l => l.LineTotal);

    public decimal Total =>
        Discount is null ? Subtotal : Math.Round(Subtotal * (1 - Discount.Percent / 100m), 2, MidpointRounding.AwayFromZero);
}
