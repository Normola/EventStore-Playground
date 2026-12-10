using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure.Demo;

public sealed record Product(string Sku, string Name, decimal Price);

public static class Catalog
{
    public static readonly IReadOnlyList<Product> Products =
    [
        new("MUG", "Coffee mug", 8.50m),
        new("BEANS", "Coffee beans 1kg", 24.00m),
        new("GRINDER", "Hand grinder", 45.00m),
        new("FILTERS", "Paper filters", 4.00m),
        new("KETTLE", "Gooseneck kettle", 39.00m),
        new("SCALE", "Brewing scale", 19.50m),
    ];
}

/// <summary>
/// Generates believable shopping sessions so the read models have something to show.
/// Each cart opens, adds a few products, sometimes changes its mind, sometimes uses a
/// discount, then is checked out, abandoned, or left open. Rejected commands (for
/// example, going over the quantity cap) are simply ignored, as a UI would.
/// </summary>
public sealed class ShoppingSimulator(CartCommandHandler handler, int seed = 42)
{
    private readonly Random _random = new(seed);

    public int CheckedOut { get; private set; }
    public int Abandoned { get; private set; }
    public int LeftOpen { get; private set; }

    public async Task<IReadOnlyList<Guid>> RunAsync(int carts, CancellationToken ct = default)
    {
        var ids = new List<Guid>(carts);
        for (var i = 0; i < carts; i++)
            ids.Add(await OneSessionAsync(ct));
        return ids;
    }

    private async Task<Guid> OneSessionAsync(CancellationToken ct)
    {
        var cartId = Guid.NewGuid();
        var added = new List<Product>();

        await TryAsync(new OpenCart(cartId, Guid.NewGuid()));

        for (var n = _random.Next(1, 5); n > 0; n--)
        {
            var p = Catalog.Products[_random.Next(Catalog.Products.Count)];
            await TryAsync(new AddItem(cartId, p.Sku, p.Name, p.Price, _random.Next(1, 4)));
            added.Add(p);
        }

        if (added.Count > 1 && _random.NextDouble() < 0.3)
            await TryAsync(new RemoveItem(cartId, added[_random.Next(added.Count)].Sku));

        if (_random.NextDouble() < 0.2)
            await TryAsync(new ChangeQuantity(cartId, added[0].Sku, _random.Next(1, 6)));

        if (_random.NextDouble() < 0.25)
            await TryAsync(_random.NextDouble() < 0.5
                ? new ApplyDiscount(cartId, "WELCOME10", 10)
                : new ApplyDiscount(cartId, "XMAS20", 20));

        var outcome = _random.NextDouble();
        if (outcome < 0.6 && await TryAsync(new Checkout(cartId))) CheckedOut++;
        else if (outcome < 0.85 && await TryAsync(new AbandonCart(cartId))) Abandoned++;
        else LeftOpen++;

        return cartId;

        async Task<bool> TryAsync(ICartCommand command)
        {
            try
            {
                await handler.HandleAsync(command, ct);
                return true;
            }
            catch (CartRuleViolation)
            {
                return false;
            }
        }
    }
}
