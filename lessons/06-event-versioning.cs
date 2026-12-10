#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 06: changing events you can never change
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/06-event-versioning.cs
//
// Events are stored forever and are never edited. But the code that reads them
// keeps changing: fields get added, events get renamed, shapes get reworked.
// The answer is to make reading tolerant and translate old shapes on the way
// in ("upcasting"), so the domain only ever sees current events.
//
// All of this lives in src/ShoppingCart.Infrastructure/CartEventSerializer.cs.
//
// Covered:
//   1. The schema's history: the registered upcasters
//   2. A cart whose stream mixes three generations of events
//   3. Raw stored JSON vs. what the domain receives
//   4. The domain carries on: new commands on top of legacy history
//   5. Projections get the same translation for free
// ─────────────────────────────────────────────────────────────────────────────

using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using KurrentDB.Client;
using Npgsql;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;
using ShoppingCart.Infrastructure.Projections;

await using var kurrent = Playground.CreateKurrentDbClient();
var store = new CartEventStore(kurrent);
var handler = new CartCommandHandler(store);

// ── 1. Upcasters ────────────────────────────────────────────────────────────
Section("1. The event schema's history, as upcasters");

foreach (var u in CartEventSerializer.Upcasters)
    Console.WriteLine($"  {u.FromType,-20} {u.Description}");
Console.WriteLine("\n  Plus two tolerant-reader rules: unknown JSON fields are ignored, and unknown event types are skipped.");

// ── 2. A stream with history ────────────────────────────────────────────────
Section("2. A cart written by three generations of the code");

// We write these events raw, exactly as older (and newer) versions of the
// shop would have stored them. Nothing here goes through today's serializer.
var cartId = Guid.NewGuid();
var stream = CartEventStore.StreamName(cartId);
(string Type, object Data)[] raw =
[
    ("CartOpened",           new { cartId, customerId = Guid.NewGuid(), openedAt = DateTimeOffset.UtcNow.AddDays(-400) }),
    // 2024: the original service's names and shapes
    ("ProductAddedToCart",   new { cart = cartId, product = new { sku = "BEANS", title = "Coffee beans 1kg", price = 24.00m }, qty = 1 }),
    ("CouponApplied",        new { cartId, coupon = "SPRING15", percentOff = 15m }),
    // 2025: ItemAdded v1, before product names were stored
    ("ItemAdded",            new { cartId, sku = "MUG", unitPrice = 8.50m, quantity = 2 }),
    // Today's shape, from a newer deployment that also records gift wrapping
    ("ItemAdded",            new { cartId, sku = "FILTERS", name = "Paper filters", unitPrice = 4.00m, quantity = 1, giftWrap = true }),
    // An event type this code has never heard of (written by a future version)
    ("CartSharedWithFriend", new { cartId, email = "friend@example.com" }),
];
await kurrent.AppendToStreamAsync(stream, StreamState.NoStream,
    raw.Select(e => new EventData(Uuid.NewUuid(), e.Type, JsonSerializer.SerializeToUtf8Bytes(e.Data))));
Console.WriteLine($"  Wrote {raw.Length} raw events to {stream}");
Console.WriteLine($"  See them as stored, old names and all: {Playground.StreamUrl(stream)}");

// ── 3. Raw vs upcast ────────────────────────────────────────────────────────
Section("3. What's stored vs. what the domain receives");

await foreach (var e in kurrent.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start))
{
    var json = Encoding.UTF8.GetString(e.Event.Data.Span);
    var domainEvent = CartEventSerializer.Deserialize(e.Event.EventType, e.Event.Data.Span);
    var (upcastType, upcastData) = CartEventSerializer.Upcast(e.Event.EventType, JsonNode.Parse(json)!.AsObject());
    var wasUpcast = upcastType != e.Event.EventType || upcastData.ToJsonString() != JsonNode.Parse(json)!.ToJsonString();

    Console.WriteLine($"\n  #{e.Event.EventNumber} stored  {e.Event.EventType}  {Shorten(json)}");
    Console.WriteLine(domainEvent is null
        ? "     read    (skipped: unknown event type; Evolve and projections never see it)"
        : $"     read    {(wasUpcast ? "upcast → " : "")}{Shorten(domainEvent.ToString()!)}");
}

// ── 4. The domain carries on ────────────────────────────────────────────────
Section("4. Today's rules, on top of yesterday's events");

await Send(new AddItem(cartId, "MUG", "Coffee mug", 8.50m, 1));     // MUG came from ItemAdded v1
await Send(new ApplyDiscount(cartId, "WELCOME10", 10));             // SPRING15 came from CouponApplied
await Send(new ChangeQuantity(cartId, "BEANS", 2));                 // BEANS came from ProductAddedToCart
await Send(new Checkout(cartId));

var history = await store.ReadAsync(cartId);
var cart = CartDecider.Fold(history.Events);
Console.WriteLine($"\n  Cart: {cart.Status}, {string.Join(", ", cart.Lines.Values.Select(l => $"{l.Quantity}×{l.Name}"))}, " +
                  $"discount {cart.Discount?.Code} -{cart.Discount?.Percent}%, total {cart.Total:0.00}");
Console.WriteLine($"  The stream now has {history.Revision + 1} events: 6 written raw above and {history.Revision + 1 - 6} written by today's code. None were edited.");

// ── 5. Projections ──────────────────────────────────────────────────────────
Section("5. Read models see current events too");

await using var db = NpgsqlDataSource.Create(Playground.PostgresConnectionString);
var runner = new ProjectionRunner(kurrent, db, new CartSummaryProjection());
await runner.EnsureSchemaAsync();
using (var stop = new CancellationTokenSource())
{
    var run = runner.StartAsync(stop.Token);
    await runner.CaughtUp.WaitAsync(TimeSpan.FromSeconds(60));
    await runner.WaitUntilIdleAsync();
    stop.Cancel();
    await run;
}

await using (var conn = await db.OpenConnectionAsync())
{
    var row = (await conn.QueryAsync("SELECT status, discount_code, total, version FROM cart_summary WHERE cart_id = @id",
        r => (Status: r.GetString(0), Code: r.IsDBNull(1) ? null : r.GetString(1), Total: r.GetDecimal(2), Version: r.GetInt64(3)),
        default, ("id", cartId))).Single();
    var lines = await conn.QueryAsync("SELECT quantity || '×' || name FROM cart_line WHERE cart_id = @id ORDER BY name",
        r => r.GetString(0), default, ("id", cartId));
    Console.WriteLine($"  cart_summary: {row.Status}, code {row.Code}, total {row.Total:0.00}, revision {row.Version}");
    Console.WriteLine($"  cart_line:    {string.Join(", ", lines)}");
}
Console.WriteLine("  The projection code knows nothing about ProductAddedToCart or CouponApplied.");

Console.WriteLine("""

  Other tools for when upcasting isn't enough:
  • Version in the type name ("ItemAdded.v2") when a change is too big to translate silently.
  • Copy-and-transform: read an old stream, write a migrated copy to a new stream, and
    switch over. Reserved for big restructures; the original stays as an audit trail.
  • Never: editing or deleting stored events to "fix" them.

Next: dotnet run lessons/07-checkout-process-manager.cs
""");

// ── helpers ─────────────────────────────────────────────────────────────────

async Task Send(ICartCommand command)
{
    try
    {
        var result = await handler.HandleAsync(command);
        Console.WriteLine($"  {command.GetType().Name,-15} ✓ {string.Join(", ", result.Events.Select(e => e.GetType().Name))}");
    }
    catch (CartRuleViolation ex)
    {
        Console.WriteLine($"  {command.GetType().Name,-15} ✗ {ex.Message}");
    }
}

static string Shorten(string s)
{
    s = s.Replace(Guid.Empty.ToString(), "…");
    // Long GUIDs make the comparison hard to read; trim them to 8 characters.
    s = System.Text.RegularExpressions.Regex.Replace(s, @"([0-9a-f]{8})-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "$1…");
    return s;
}

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");
