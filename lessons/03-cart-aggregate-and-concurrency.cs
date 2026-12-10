#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 03: the write side of CQRS, end to end
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/03-cart-aggregate-and-concurrency.cs
//
// Lesson 01's pieces, now backed by KurrentDB:
//   CartDecider         (src/ShoppingCart.Domain)          pure rules: decide + evolve
//   CartEventStore      (src/ShoppingCart.Infrastructure)  typed events ⇄ cart-<id> streams
//   CartCommandHandler  (src/ShoppingCart.Infrastructure)  read → fold → decide → append
//
// Covered:
//   1. A customer's shopping session as a series of commands
//   2. Rejected commands: nothing is written
//   3. A real concurrency conflict between two writers, and retrying it
//   4. A retry that is still rejected, because the rules run again
// ─────────────────────────────────────────────────────────────────────────────

using KurrentDB.Client;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;

await using var client = Playground.CreateKurrentDbClient();
var store = new CartEventStore(client);
var handler = new CartCommandHandler(store);

// ── 1. A shopping session ───────────────────────────────────────────────────
Section("1. A shopping session, one command at a time");

var cartId = Guid.NewGuid();
Console.WriteLine($"  Stream: {CartEventStore.StreamName(cartId)}");
Console.WriteLine($"  Watch it in the web UI: {Playground.StreamUrl(CartEventStore.StreamName(cartId))}\n");

await Send(new OpenCart(cartId, CustomerId: Guid.NewGuid()));
await Send(new AddItem(cartId, "MUG", "Coffee mug", 8.50m, 1));
await Send(new AddItem(cartId, "BEANS", "Coffee beans 1kg", 24.00m, 1));
await Send(new AddItem(cartId, "MUG", "Coffee mug", 8.50m, 1));    // same SKU → ItemQuantityChanged
await Send(new ChangeQuantity(cartId, "MUG", 2));                  // already 2 → no event at all
await Send(new AddItem(cartId, "GRINDER", "Hand grinder", 45.00m, 1));
await Send(new ApplyDiscount(cartId, "WELCOME10", 10));

await ShowCart(cartId);

// ── 2. Rejections ───────────────────────────────────────────────────────────
Section("2. Rejected commands write nothing");

var before = (await store.ReadAsync(cartId)).Revision;
await Send(new ApplyDiscount(cartId, "XMAS20", 20));
await Send(new ChangeQuantity(cartId, "BEANS", 11));
await Send(new RemoveItem(cartId, "TEAPOT"));
Console.WriteLine($"\n  Stream revision before: {before}, after: {(await store.ReadAsync(cartId)).Revision}");

// ── 3. Concurrency conflict ─────────────────────────────────────────────────
Section("3. Two tabs, one cart");

// The customer has the cart open in two browser tabs. Both load it at the same
// revision. We do the steps by hand here so the interleaving is visible.
var tabA = await store.ReadAsync(cartId);
var tabB = await store.ReadAsync(cartId);
Console.WriteLine($"  Tab A and tab B both load the cart at revision {tabA.Revision}");

var aEvents = CartDecider.Decide(new RemoveItem(cartId, "GRINDER"), CartDecider.Fold(tabA.Events), DateTimeOffset.UtcNow);
await store.AppendAsync(cartId, tabA.Revision, aEvents);
Console.WriteLine($"  Tab A removes the grinder → append expecting revision {tabA.Revision}: ok");

var bCommand = new AddItem(cartId, "FILTERS", "Paper filters", 4.00m, 2);
var bEvents = CartDecider.Decide(bCommand, CartDecider.Fold(tabB.Events), DateTimeOffset.UtcNow);
try
{
    await store.AppendAsync(cartId, tabB.Revision, bEvents);
}
catch (WrongExpectedVersionException ex)
{
    Console.WriteLine($"  Tab B adds filters → expected revision {ex.ExpectedStreamState}, actual {ex.ActualStreamState}: CONFLICT");
}

// Adding filters doesn't depend on whether the grinder is there, so the right
// response is to re-read and decide again. HandleWithRetryAsync does exactly that.
var retried = await handler.HandleWithRetryAsync(bCommand);
Console.WriteLine($"  Tab B retries with fresh state → {Names(retried.Events)}: ok");

await ShowCart(cartId);

// ── 4. A retry the rules still reject ───────────────────────────────────────
Section("4. Retrying is not blindly re-applying");

tabA = await store.ReadAsync(cartId);
tabB = await store.ReadAsync(cartId);

await store.AppendAsync(cartId, tabA.Revision,
    CartDecider.Decide(new Checkout(cartId), CartDecider.Fold(tabA.Events), DateTimeOffset.UtcNow));
Console.WriteLine("  Tab A checks out: ok");

try
{
    // Tab B, holding the stale state, tries to add an item. The first attempt
    // conflicts; the retry re-reads, sees the checkout, and the rule rejects it.
    await store.AppendAsync(cartId, tabB.Revision,
        CartDecider.Decide(new AddItem(cartId, "MUG", "Coffee mug", 8.50m, 1), CartDecider.Fold(tabB.Events), DateTimeOffset.UtcNow));
}
catch (WrongExpectedVersionException)
{
    Console.WriteLine("  Tab B adds a mug: CONFLICT, so it retries...");
    try
    {
        await handler.HandleWithRetryAsync(new AddItem(cartId, "MUG", "Coffee mug", 8.50m, 1));
    }
    catch (CartRuleViolation ex)
    {
        Console.WriteLine($"  ...and the retry is rejected: {ex.Message}");
    }
}

await ShowCart(cartId);

Console.WriteLine("""

  The write side is complete: every change is an event, and the rules plus
  expected revisions keep the stream consistent. What it can't do cheaply is
  answer questions across carts ("which products get abandoned?"). That's the
  read side, next in lesson 04.

Next: dotnet run lessons/04-projections-to-postgres.cs
""");

// ── helpers ─────────────────────────────────────────────────────────────────

async Task Send(ICartCommand command)
{
    try
    {
        var events = (await handler.HandleAsync(command)).Events;
        Console.WriteLine($"  {Label(command),-34} ✓ {(events.Count == 0 ? "(no change, nothing written)" : Names(events))}");
    }
    catch (CartRuleViolation ex)
    {
        Console.WriteLine($"  {Label(command),-34} ✗ {ex.Message}");
    }
}

async Task ShowCart(Guid id)
{
    var history = await store.ReadAsync(id);
    var cart = CartDecider.Fold(history.Events);
    Console.WriteLine($"\n  Cart (rebuilt from {history.Events.Count} events, revision {history.Revision}): {cart.Status}");
    foreach (var line in cart.Lines.Values)
        Console.WriteLine($"    {line.Quantity} × {line.Name,-18} {line.UnitPrice,7:0.00} = {line.LineTotal,7:0.00}");
    if (cart.Discount is not null)
        Console.WriteLine($"    discount {cart.Discount.Code} (-{cart.Discount.Percent}%)");
    Console.WriteLine($"    total {cart.Total,33:0.00}");
}

static string Label(ICartCommand c) => c switch
{
    AddItem a => $"AddItem({a.Sku} ×{a.Quantity})",
    ChangeQuantity q => $"ChangeQuantity({q.Sku} → {q.Quantity})",
    RemoveItem r => $"RemoveItem({r.Sku})",
    ApplyDiscount d => $"ApplyDiscount({d.Code})",
    _ => c.GetType().Name,
};

static string Names(IEnumerable<ICartEvent> events) => string.Join(", ", events.Select(e => e.GetType().Name));

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");
