namespace ShoppingCart.Domain;

/// <summary>A command was rejected because it breaks a business rule.</summary>
public sealed class CartRuleViolation(string message) : Exception(message);

/// <summary>
/// The cart's behavior as two pure functions (the "decider" pattern):
/// <list type="bullet">
///   <item><see cref="Decide"/>: command + current state → new events (or a rule violation)</item>
///   <item><see cref="Evolve"/>: state + event → next state</item>
/// </list>
/// There is no I/O here, so the rules can be tested with Given/When/Then and no database.
/// </summary>
public static class CartDecider
{
    public const int MaxQuantityPerLine = 10;
    public const int MaxDistinctLines = 20;
    public const decimal MaxDiscountPercent = 50m;

    public static Cart Initial => Cart.Empty;

    /// <summary>Rebuilds state by replaying events from the beginning.</summary>
    public static Cart Fold(IEnumerable<ICartEvent> events) => events.Aggregate(Initial, Evolve);

    public static IReadOnlyList<ICartEvent> Decide(ICartCommand command, Cart state, DateTimeOffset now) =>
        command switch
        {
            OpenCart c => Open(c, state, now),
            AddItem c => Add(c, state),
            ChangeQuantity c => Change(c, state),
            RemoveItem c => Remove(c, state),
            ApplyDiscount c => Discount(c, state),
            Checkout c => DoCheckout(c, state, now),
            AbandonCart c => Abandon(c, state, now),
            _ => throw new ArgumentOutOfRangeException(nameof(command), command.GetType().Name, "Unknown command"),
        };

    public static Cart Evolve(Cart state, ICartEvent @event) =>
        @event switch
        {
            CartOpened e => state with { Id = e.CartId, CustomerId = e.CustomerId, Status = CartStatus.Open },
            ItemAdded e => state with { Lines = state.Lines.SetItem(e.Sku, new CartLine(e.Sku, e.Name, e.UnitPrice, e.Quantity)) },
            ItemQuantityChanged e => state with { Lines = state.Lines.SetItem(e.Sku, state.Lines[e.Sku] with { Quantity = e.NewQuantity }) },
            ItemRemoved e => state with { Lines = state.Lines.Remove(e.Sku) },
            DiscountApplied e => state with { Discount = new Discount(e.Code, e.Percent) },
            CartCheckedOut => state with { Status = CartStatus.CheckedOut },
            CartAbandoned => state with { Status = CartStatus.Abandoned },
            // Unknown events are ignored, so old code can still read streams written by newer code.
            _ => state,
        };

    private static ICartEvent[] Open(OpenCart c, Cart state, DateTimeOffset now)
    {
        if (state.Status != CartStatus.NotOpened)
            throw new CartRuleViolation("The cart is already open.");
        return [new CartOpened(c.CartId, c.CustomerId, now)];
    }

    private static ICartEvent[] Add(AddItem c, Cart state)
    {
        EnsureOpen(state);
        if (string.IsNullOrWhiteSpace(c.Sku))
            throw new CartRuleViolation("A SKU is required.");
        if (c.Quantity <= 0)
            throw new CartRuleViolation("The quantity must be at least 1.");
        if (c.UnitPrice < 0)
            throw new CartRuleViolation("The price cannot be negative.");

        // Adding a product that is already in the cart increases its quantity.
        if (state.Lines.TryGetValue(c.Sku, out var line))
        {
            var newQuantity = line.Quantity + c.Quantity;
            EnsureQuantity(newQuantity);
            return [new ItemQuantityChanged(c.CartId, c.Sku, newQuantity)];
        }

        EnsureQuantity(c.Quantity);
        if (state.Lines.Count >= MaxDistinctLines)
            throw new CartRuleViolation($"A cart can hold at most {MaxDistinctLines} different products.");
        return [new ItemAdded(c.CartId, c.Sku, c.Name, c.UnitPrice, c.Quantity)];
    }

    private static ICartEvent[] Change(ChangeQuantity c, Cart state)
    {
        EnsureOpen(state);
        var line = EnsureLine(state, c.Sku);
        if (c.Quantity < 0)
            throw new CartRuleViolation("The quantity cannot be negative.");
        if (c.Quantity == 0)
            return [new ItemRemoved(c.CartId, c.Sku)];
        if (c.Quantity == line.Quantity)
            return []; // Nothing changed: record no event.
        EnsureQuantity(c.Quantity);
        return [new ItemQuantityChanged(c.CartId, c.Sku, c.Quantity)];
    }

    private static ICartEvent[] Remove(RemoveItem c, Cart state)
    {
        EnsureOpen(state);
        EnsureLine(state, c.Sku);
        return [new ItemRemoved(c.CartId, c.Sku)];
    }

    private static ICartEvent[] Discount(ApplyDiscount c, Cart state)
    {
        EnsureOpen(state);
        if (state.Discount is not null)
            throw new CartRuleViolation($"Discount '{state.Discount.Code}' is already applied; only one is allowed.");
        if (c.Percent is <= 0 or > MaxDiscountPercent)
            throw new CartRuleViolation($"A discount must be more than 0% and at most {MaxDiscountPercent}%.");
        return [new DiscountApplied(c.CartId, c.Code, c.Percent)];
    }

    private static ICartEvent[] DoCheckout(Checkout c, Cart state, DateTimeOffset now)
    {
        EnsureOpen(state);
        if (state.Lines.IsEmpty)
            throw new CartRuleViolation("An empty cart cannot be checked out.");
        return [new CartCheckedOut(c.CartId, state.Total, now)];
    }

    private static ICartEvent[] Abandon(AbandonCart c, Cart state, DateTimeOffset now)
    {
        EnsureOpen(state);
        return [new CartAbandoned(c.CartId, now)];
    }

    private static void EnsureOpen(Cart state)
    {
        switch (state.Status)
        {
            case CartStatus.NotOpened: throw new CartRuleViolation("The cart has not been opened.");
            case CartStatus.CheckedOut: throw new CartRuleViolation("The cart has been checked out and can no longer change.");
            case CartStatus.Abandoned: throw new CartRuleViolation("The cart was abandoned and can no longer change.");
        }
    }

    private static CartLine EnsureLine(Cart state, string sku) =>
        state.Lines.TryGetValue(sku, out var line)
            ? line
            : throw new CartRuleViolation($"Product '{sku}' is not in the cart.");

    private static void EnsureQuantity(int quantity)
    {
        if (quantity > MaxQuantityPerLine)
            throw new CartRuleViolation($"At most {MaxQuantityPerLine} of one product per cart.");
    }
}
