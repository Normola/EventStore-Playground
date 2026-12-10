#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 04: the read side, built by projections
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/04-projections-to-postgres.cs
//
// The write side (lesson 03) is great at "may this cart change?" and terrible at
// "which products get abandoned most?". Answering that from streams would mean
// replaying every cart on every request. Instead, projections subscribe to the
// events and keep query-shaped tables up to date in PostgreSQL.
//
//   KurrentDB  cart-<id> streams ─($by_category)─▶ $ce-cart ─(subscription)─▶ projection ─▶ Postgres tables
//
// Two projections, in src/ShoppingCart.Infrastructure/Projections/:
//   CartSummaryProjection      cart_summary + cart_line    one row per cart
//   ProductActivityProjection  product_activity            counters per product, across all carts
//
// Covered:
//   1. Starting projections: they first catch up on all existing history
//   2. Live updates while new carts are being shopped
//   3. Querying the read models with plain SQL
//   4. Stopping and restarting: projections resume from their checkpoint
// ─────────────────────────────────────────────────────────────────────────────

using System.Diagnostics;
using Npgsql;
using ShoppingCart.Infrastructure;
using ShoppingCart.Infrastructure.Demo;
using ShoppingCart.Infrastructure.Projections;

await using var kurrent = Playground.CreateKurrentDbClient();
await using var db = NpgsqlDataSource.Create(Playground.PostgresConnectionString);
var handler = new CartCommandHandler(new CartEventStore(kurrent));

ProjectionRunner[] runners =
[
    new(kurrent, db, new CartSummaryProjection()),
    new(kurrent, db, new ProductActivityProjection()),
];
foreach (var r in runners)
{
    await r.EnsureSchemaAsync();
    r.OnWarning = msg => Console.WriteLine($"  ! {msg}");
}

// ── 1. Catch up on history ──────────────────────────────────────────────────
Section("1. Start the projections: first they catch up on history");

using var stop = new CancellationTokenSource();
var sw = Stopwatch.StartNew();
var running = runners.Select(r => r.StartAsync(stop.Token)).ToArray();
await Task.WhenAll(runners.Select(r => r.CaughtUp.WaitAsync(TimeSpan.FromSeconds(30))));

foreach (var r in runners)
    Console.WriteLine($"  {r.Projection.Name,-17} handled {r.EventsProcessed,4} events from earlier runs in {sw.ElapsedMilliseconds} ms (checkpoint {Show(r.Checkpoint)})");
Console.WriteLine("  (On a second run of this lesson that number is small: they resume where they stopped.)");

// ── 2. Live ─────────────────────────────────────────────────────────────────
Section("2. Shop 40 carts while the projections run");

var simulator = new ShoppingSimulator(handler, seed: Random.Shared.Next());
var carts = await simulator.RunAsync(40);
Console.WriteLine($"  Wrote 40 carts: {simulator.CheckedOut} checked out, {simulator.Abandoned} abandoned, {simulator.LeftOpen} still open");

foreach (var r in runners)
    await r.WaitUntilIdleAsync();
Console.WriteLine($"  Projections are idle again: {string.Join(", ", runners.Select(r => $"{r.Projection.Name} at {Show(r.Checkpoint)}"))}");

// ── 3. Query ────────────────────────────────────────────────────────────────
Section("3. The read models are just tables: query them with SQL");

await using (var conn = await db.OpenConnectionAsync())
{
    Console.WriteLine("  Carts by status (cart_summary):\n");
    Console.WriteLine($"    {"status",-11} {"carts",6} {"avg total",10} {"sum total",10}");
    foreach (var row in await conn.QueryAsync("""
        SELECT status, COUNT(*), COALESCE(ROUND(AVG(total), 2), 0), COALESCE(SUM(total), 0)
        FROM cart_summary GROUP BY status ORDER BY COUNT(*) DESC
        """, r => (Status: r.GetString(0), Count: r.GetInt64(1), Avg: r.GetDecimal(2), Sum: r.GetDecimal(3))))
        Console.WriteLine($"    {row.Status,-11} {row.Count,6} {row.Avg,10:0.00} {row.Sum,10:0.00}");

    Console.WriteLine("\n  Products (product_activity), most abandoned first:\n");
    Console.WriteLine($"    {"product",-17} {"added",6} {"removed",8} {"bought",7} {"abandoned",10} {"abandon %",10} {"revenue",9}");
    foreach (var p in await conn.QueryAsync("""
        SELECT name, times_added, times_removed, units_checked_out, units_abandoned, gross_revenue,
               CASE WHEN units_checked_out + units_abandoned = 0 THEN 0
                    ELSE ROUND(100.0 * units_abandoned / (units_checked_out + units_abandoned), 1) END
        FROM product_activity ORDER BY 7 DESC, name
        """, r => (Name: r.GetString(0), Added: r.GetInt32(1), Removed: r.GetInt32(2), Bought: r.GetInt32(3),
                  Abandoned: r.GetInt32(4), Revenue: r.GetDecimal(5), Rate: r.GetDecimal(6))))
        Console.WriteLine($"    {p.Name,-17} {p.Added,6} {p.Removed,8} {p.Bought,7} {p.Abandoned,10} {p.Rate,9:0.0}% {p.Revenue,9:0.00}");

    // One cart, as a "my cart" page would load it: two cheap indexed reads, no replay.
    var cartId = carts[0];
    Console.WriteLine($"\n  One cart page (cart_summary + cart_line for {cartId:N}):\n");
    var summary = (await conn.QueryAsync(
        "SELECT status, item_count, subtotal, discount_code, total, version FROM cart_summary WHERE cart_id = @id",
        r => (Status: r.GetString(0), Items: r.GetInt32(1), Subtotal: r.GetDecimal(2),
              Discount: r.IsDBNull(3) ? null : r.GetString(3), Total: r.GetDecimal(4), Version: r.GetInt64(5)),
        default, ("id", cartId))).Single();
    foreach (var l in await conn.QueryAsync("SELECT name, quantity, unit_price FROM cart_line WHERE cart_id = @id ORDER BY name",
                 r => (Name: r.GetString(0), Qty: r.GetInt32(1), Price: r.GetDecimal(2)), default, ("id", cartId)))
        Console.WriteLine($"    {l.Qty} × {l.Name,-18} {l.Price,7:0.00}");
    Console.WriteLine($"    {summary.Items} items, subtotal {summary.Subtotal:0.00}{(summary.Discount is null ? "" : $", code {summary.Discount}")}, total {summary.Total:0.00}");
    Console.WriteLine($"    status {summary.Status}, reflects stream revision {summary.Version}");
    Console.WriteLine($"\n  The events this row was built from: {Playground.StreamUrl(CartEventStore.StreamName(cartId))}");
}

// ── 4. Restart ──────────────────────────────────────────────────────────────
Section("4. Stop, write more, start again: resume from the checkpoint");

stop.Cancel();
await Task.WhenAll(running);
Console.WriteLine($"  Stopped. Checkpoints saved in subscription_checkpoint: {string.Join(", ", runners.Select(r => $"{r.Projection.Name} = {Show(r.Checkpoint)}"))}");

await new ShoppingSimulator(handler, seed: 7).RunAsync(3);
Console.WriteLine("  While they were stopped, 3 more carts were shopped. The read side is now behind; the write side doesn't care.");

ProjectionRunner[] restarted = [new(kurrent, db, new CartSummaryProjection()), new(kurrent, db, new ProductActivityProjection())];
using var stop2 = new CancellationTokenSource();
var running2 = restarted.Select(r => r.StartAsync(stop2.Token)).ToArray();
foreach (var r in restarted)
    await r.WaitUntilIdleAsync();
foreach (var r in restarted)
    Console.WriteLine($"  {r.Projection.Name,-17} restarted and handled only {r.EventsProcessed} new events (now at {Show(r.Checkpoint)})");
stop2.Cancel();
await Task.WhenAll(running2);

Console.WriteLine($"""

  Things to try:
  • Browse $ce-cart, the stream the projections read, in the web UI. Its event numbers
    are the checkpoints above: {Playground.StreamUrl("$ce-cart")}
  • Run this lesson again: step 1 handles only what's new.

{Playground.AdminerHint("cart_summary", "cart_line", "product_activity", "subscription_checkpoint")}

Next: dotnet run lessons/05-rebuilding-read-models.cs
""");

// ── helpers ─────────────────────────────────────────────────────────────────

static string Show(ulong? checkpoint) => checkpoint is { } c ? $"$ce-cart #{c}" : "start";

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");
