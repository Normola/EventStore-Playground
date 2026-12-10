#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 07: a process manager for checkout
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/07-checkout-process-manager.cs
//
// Checking out a cart isn't the end: stock must be reserved and payment taken,
// in other systems, any of which can fail. No single transaction spans them.
// A process manager (a.k.a. saga) coordinates the steps and, when a later step
// fails, undoes the earlier ones (compensation).
//
//   cart-<id>: CartCheckedOut ──▶ CheckoutProcessManager ──▶ order-<id> stream
//                                   │  ▲                      OrderPlaced
//                                   ▼  │                      StockReserved / StockReservationFailed
//                             IInventory, IPayments            PaymentTaken / PaymentFailed
//                                                              StockReleased (compensation)
//                                                              OrderConfirmed / OrderCancelled
//
// Code: src/ShoppingCart.Domain/Ordering/CheckoutProcess.cs (the state machine)
//       src/ShoppingCart.Infrastructure/Ordering/CheckoutProcessManager.cs (the loop)
//       FakeInventory and FakePayments at the bottom of this file.
//
// Covered:
//   1. Happy path
//   2. Out of stock: cancelled before any money moves
//   3. Card declined: reserved stock is released (compensation)
//   4. A crash between charging the card and recording it, then recovery
//   5. A duplicate CartCheckedOut: no second order, no second charge
// ─────────────────────────────────────────────────────────────────────────────

using Npgsql;
using ShoppingCart.Domain;
using ShoppingCart.Domain.Ordering;
using ShoppingCart.Infrastructure;
using ShoppingCart.Infrastructure.Ordering;
using ShoppingCart.Infrastructure.Projections;

await using var kurrent = Playground.CreateKurrentDbClient();
await using var db = NpgsqlDataSource.Create(Playground.PostgresConnectionString);
var carts = new CartEventStore(kurrent);
var orders = new OrderStore(kurrent);
var checkpoints = new CheckpointStore(db);
var handler = new CartCommandHandler(carts);

var inventory = new FakeInventory(new() { ["MUG"] = 10, ["BEANS"] = 5, ["GRINDER"] = 1, ["FILTERS"] = 20, ["KETTLE"] = 5 });
var payments = new FakePayments(cardLimit: 100m);

// A fresh manager only cares about checkouts from now on.
await NewManager().StartFromEndAsync();
var (manager, managerTask, stopManager) = StartManager();

Console.WriteLine($"  Stock: {inventory}");
Console.WriteLine($"  Payments: card limit {payments.CardLimit:0.00}");

// ── 1. Happy path ───────────────────────────────────────────────────────────
Section("1. Happy path: 2 mugs and a bag of beans");

var happyCart = await CheckOutCartAsync(("MUG", "Coffee mug", 8.50m, 2), ("BEANS", "Coffee beans 1kg", 24.00m, 1));
await WaitForOrderAsync(happyCart);

// ── 2. Out of stock ─────────────────────────────────────────────────────────
Section("2. Out of stock: 2 grinders, 1 in the warehouse");

var noStockCart = await CheckOutCartAsync(("GRINDER", "Hand grinder", 45.00m, 2));
await WaitForOrderAsync(noStockCart);
Console.WriteLine($"  Charges so far: {payments.ChargeCount}. Nothing was charged for this order.");

// ── 3. Payment declined ─────────────────────────────────────────────────────
Section("3. Card declined: 3 kettles is over the card limit");

var stockBefore = inventory.Stock("KETTLE");
var declinedCart = await CheckOutCartAsync(("KETTLE", "Gooseneck kettle", 39.00m, 3));
await WaitForOrderAsync(declinedCart);
Console.WriteLine($"  KETTLE stock: {stockBefore} before, {inventory.Stock("KETTLE")} after. The reservation was released.");

// ── 4. Crash and recover ────────────────────────────────────────────────────
Section("4. The process crashes right after the card is charged");

payments.CrashAfterNextCharge = true;
var crashCart = await CheckOutCartAsync(("FILTERS", "Paper filters", 4.00m, 5), ("MUG", "Coffee mug", 8.50m, 1));
try
{
    await managerTask.WaitAsync(TimeSpan.FromSeconds(30));
}
catch (SimulatedCrashException ex)
{
    Console.WriteLine($"  💥 {ex.Message}");
}

var stuck = CheckoutProcess.Fold((await orders.ReadAsync(crashCart)).Events);
Console.WriteLine($"  The order stream says: {stuck.Step}. The card WAS charged ({payments.ChargeCount} charges), but no PaymentTaken was recorded.");
Console.WriteLine("  Restarting the process manager...\n");

(manager, managerTask, stopManager) = StartManager();
await WaitForOrderAsync(crashCart);
Console.WriteLine($"  On restart, CartCheckedOut was delivered again (its checkpoint was never saved).");
Console.WriteLine($"  OrderPlaced already existed, so it resumed at {stuck.Step} and charged again; the payment");
Console.WriteLine($"  provider recognised the order ID and returned the original charge. Charges: {payments.ChargeCount}.");

// ── 5. Duplicate delivery ───────────────────────────────────────────────────
Section("5. CartCheckedOut for the first cart arrives a second time");

var chargesBefore = payments.ChargeCount;
var eventsBefore = (await orders.ReadAsync(happyCart)).Events.Count;
await manager.HandleCheckedOutAsync(happyCart);
Console.WriteLine($"  Order events: {eventsBefore} → {(await orders.ReadAsync(happyCart)).Events.Count}. Charges: {chargesBefore} → {payments.ChargeCount}.");
Console.WriteLine("  OrderPlaced is appended with \"stream must not exist\", so the duplicate couldn't start a new order.");

stopManager.Cancel();
await managerTask;

// ── Summary ─────────────────────────────────────────────────────────────────
Section("Summary");

foreach (var (label, id) in new[] { ("happy", happyCart), ("no stock", noStockCart), ("declined", declinedCart), ("crash", crashCart) })
{
    var state = CheckoutProcess.Fold((await orders.ReadAsync(id)).Events);
    Console.WriteLine($"  {label,-9} {state.Step,-10} {state.Order?.Total,7:0.00}  {state.FailureReason}");
    Console.WriteLine($"            {Playground.StreamUrl(OrderStore.StreamName(id))}");
}
Console.WriteLine($"\n  Every order's events together: {Playground.StreamUrl("$ce-order")}");
Console.WriteLine($"\n  Stock now: {inventory}");
Console.WriteLine($"  Charges:   {payments}");

Console.WriteLine("""

  The order streams are a complete audit trail: every step, every failure, and
  every compensation, in order. A projection could turn them into an "orders"
  screen exactly as lesson 04 did for carts.

  That's the end of the planned lessons. Ideas for more: snapshots for long
  streams, subscribing to $all with a filter instead of $ce-cart, persistent
  subscriptions (competing consumers), or a minimal API on top of all this.
""");

// ── helpers ─────────────────────────────────────────────────────────────────

CheckoutProcessManager NewManager() => new(kurrent, carts, orders, checkpoints, inventory, payments)
{
    OnEvent = e => Console.WriteLine($"    {Short(e.OrderId)}  {Describe(e)}"),
};

(CheckoutProcessManager, Task, CancellationTokenSource) StartManager()
{
    var m = NewManager();
    var cts = new CancellationTokenSource();
    var task = Task.Run(async () =>
    {
        try { await m.RunAsync(cts.Token); }
        catch (OperationCanceledException) when (cts.IsCancellationRequested) { }
    });
    return (m, task, cts);
}

async Task<Guid> CheckOutCartAsync(params (string Sku, string Name, decimal Price, int Qty)[] items)
{
    var cartId = Guid.NewGuid();
    await handler.HandleAsync(new OpenCart(cartId, Guid.NewGuid()));
    foreach (var i in items)
        await handler.HandleAsync(new AddItem(cartId, i.Sku, i.Name, i.Price, i.Qty));
    await handler.HandleAsync(new Checkout(cartId));
    var total = CartDecider.Fold((await carts.ReadAsync(cartId)).Events).Total;
    Console.WriteLine($"  Cart {Short(cartId)} checked out, total {total:0.00}");
    return cartId;
}

async Task WaitForOrderAsync(Guid orderId)
{
    var deadline = DateTime.UtcNow.AddSeconds(30);
    while (!CheckoutProcess.Fold((await orders.ReadAsync(orderId)).Events).IsFinished)
    {
        if (DateTime.UtcNow > deadline) throw new TimeoutException($"Order {orderId:N} didn't finish.");
        await Task.Delay(50);
    }
}

static string Describe(IOrderEvent e) => e switch
{
    OrderPlaced p => $"OrderPlaced          {string.Join(", ", p.Lines.Select(l => $"{l.Quantity}×{l.Sku}"))}, total {p.Total:0.00}",
    StockReservationFailed f => $"StockReservationFailed  {f.Reason}",
    PaymentTaken t => $"PaymentTaken         {t.Amount:0.00} ({t.PaymentReference})",
    PaymentFailed f => $"PaymentFailed        {f.Reason}",
    StockReleased => "StockReleased        (compensation)",
    OrderCancelled c => $"OrderCancelled       {c.Reason}",
    _ => e.GetType().Name,
};

static string Short(Guid id) => id.ToString("N")[..8];

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");

/// <summary>A warehouse with fixed stock. Reservations are all-or-nothing and idempotent per order.</summary>
sealed class FakeInventory(Dictionary<string, int> stock) : IInventory
{
    private readonly Dictionary<Guid, OrderLine[]> _reservations = new();

    public int Stock(string sku) => stock.GetValueOrDefault(sku);

    public Task<ReservationResult> ReserveAsync(Guid orderId, IReadOnlyList<OrderLine> lines, CancellationToken ct)
    {
        if (_reservations.ContainsKey(orderId))
            return Task.FromResult(new ReservationResult(true)); // Already done: a retry.

        var missing = lines.Where(l => stock.GetValueOrDefault(l.Sku) < l.Quantity).ToList();
        if (missing.Count > 0)
            return Task.FromResult(new ReservationResult(false,
                "Out of stock: " + string.Join(", ", missing.Select(l => $"{l.Sku} (want {l.Quantity}, have {stock.GetValueOrDefault(l.Sku)})"))));

        foreach (var l in lines) stock[l.Sku] -= l.Quantity;
        _reservations[orderId] = [.. lines];
        return Task.FromResult(new ReservationResult(true));
    }

    public Task ReleaseAsync(Guid orderId, CancellationToken ct)
    {
        if (_reservations.Remove(orderId, out var lines)) // Already released → nothing to do.
            foreach (var l in lines) stock[l.Sku] += l.Quantity;
        return Task.CompletedTask;
    }

    public override string ToString() => string.Join(", ", stock.Select(kv => $"{kv.Key} {kv.Value}"));
}

/// <summary>A payment provider with a card limit. The order ID is the idempotency key.</summary>
sealed class FakePayments(decimal cardLimit) : IPayments
{
    private readonly Dictionary<Guid, (string Reference, decimal Amount)> _charges = new();

    public decimal CardLimit => cardLimit;
    public int ChargeCount => _charges.Count;

    /// <summary>Simulates the process dying after the provider charged the card but before the result was recorded.</summary>
    public bool CrashAfterNextCharge { get; set; }

    public Task<PaymentResult> ChargeAsync(Guid orderId, Guid customerId, decimal amount, CancellationToken ct)
    {
        if (_charges.TryGetValue(orderId, out var existing))
            return Task.FromResult(new PaymentResult(true, existing.Reference)); // Same key → same charge.

        if (amount > cardLimit)
            return Task.FromResult(new PaymentResult(false, Reason: $"Card declined: {amount:0.00} is over the {cardLimit:0.00} limit"));

        var reference = $"pay_{_charges.Count + 1:000}";
        _charges[orderId] = (reference, amount);

        if (CrashAfterNextCharge)
        {
            CrashAfterNextCharge = false;
            throw new SimulatedCrashException($"Process manager died after {reference} was charged, before recording it");
        }
        return Task.FromResult(new PaymentResult(true, reference));
    }

    public override string ToString() =>
        _charges.Count == 0 ? "none" : string.Join(", ", _charges.Values.Select(c => $"{c.Reference} {c.Amount:0.00}"));
}

sealed class SimulatedCrashException(string message) : Exception(message);
