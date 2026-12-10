#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 05: living with a read side that is (briefly) behind
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/04-projections-to-postgres.cs (first, so there's data)
//   dotnet run lessons/05-rebuilding-read-models.cs
//
// The read models are derived data. That has consequences, some awkward and
// some very useful:
//   1. Eventual consistency: right after a write, the read model may not show it
//      yet. "Read your own writes" by waiting for the revision you wrote.
//   2. Duplicate delivery: an event can arrive twice. Either make the update
//      idempotent, or commit the checkpoint with the update (or both).
//   3. Rebuilds: throw a read model away and replay it from the events. You get
//      exactly the same result, because the events are the source of truth.
//   4. New questions about old data: a projection written today can be run over
//      every event ever stored.
// ─────────────────────────────────────────────────────────────────────────────

using System.Diagnostics;
using Npgsql;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;
using ShoppingCart.Infrastructure.Projections;

await using var kurrent = Playground.CreateKurrentDbClient();
await using var db = NpgsqlDataSource.Create(Playground.PostgresConnectionString);
var store = new CartEventStore(kurrent);
var handler = new CartCommandHandler(store);

var summary = new CartSummaryProjection();
var activity = new ProductActivityProjection();
ProjectionRunner[] runners = [new(kurrent, db, summary), new(kurrent, db, activity)];
foreach (var r in runners) await r.EnsureSchemaAsync();

var stop = new CancellationTokenSource();
var running = runners.Select(r => r.StartAsync(stop.Token)).ToArray();
await Task.WhenAll(runners.Select(r => r.CaughtUp.WaitAsync(TimeSpan.FromSeconds(60))));

// ── 1. Eventual consistency ─────────────────────────────────────────────────
Section("1. Write, then read straight away");

var cartId = Guid.NewGuid();
await handler.HandleAsync(new OpenCart(cartId, Guid.NewGuid()));
var write = await handler.HandleAsync(new AddItem(cartId, "KETTLE", "Gooseneck kettle", 39.00m, 1));
var sw = Stopwatch.StartNew();
var immediately = await CartVersionAsync(cartId);
Console.WriteLine($"  The command wrote revision {write.Revision}. Reading cart_summary immediately: " +
                  (immediately is null ? "no row yet" : $"row at revision {immediately}"));

await WaitForCartVersionAsync(cartId, write.Revision!.Value);
Console.WriteLine($"  Waiting until cart_summary.version >= {write.Revision}: visible after {sw.ElapsedMilliseconds} ms");
Console.WriteLine("""

  A UI usually handles this one of three ways:
   • wait for the revision it just wrote, as above (read your own writes)
   • show the result from the command itself and refresh the read model later
   • accept the lag: a dashboard can be a second behind
""");

// ── 2. Duplicate delivery ───────────────────────────────────────────────────
Section("2. The same event delivered twice");

// Pretend the subscription re-sends the ItemAdded at revision 1, as can happen if
// a process crashes after updating the read model but before recording progress.
var history = await store.ReadAsync(cartId);
var itemAdded = (ItemAdded)history.Events[1];
var ctx = new EventContext(CartEventStore.StreamName(cartId), StreamRevision: 1, SourcePosition: 0, DateTimeOffset.UtcNow);

await using (var conn = await db.OpenConnectionAsync())
await using (var tx = await conn.BeginTransactionAsync())
{
    var itemsBefore = await conn.ScalarAsync<int>(tx, "SELECT item_count FROM cart_summary WHERE cart_id = @id", default, ("id", cartId));
    var addedBefore = await conn.ScalarAsync<int>(tx, "SELECT times_added FROM product_activity WHERE sku = 'KETTLE'");

    await summary.ApplyAsync(itemAdded, ctx, conn, tx, default);
    await activity.ApplyAsync(itemAdded, ctx, conn, tx, default);

    var itemsAfter = await conn.ScalarAsync<int>(tx, "SELECT item_count FROM cart_summary WHERE cart_id = @id", default, ("id", cartId));
    var addedAfter = await conn.ScalarAsync<int>(tx, "SELECT times_added FROM product_activity WHERE sku = 'KETTLE'");

    Console.WriteLine($"  cart_summary.item_count:      {itemsBefore} → {itemsAfter}   " +
                      "(ignored: the row already reflects revision 1)");
    Console.WriteLine($"  product_activity.times_added: {addedBefore} → {addedAfter}   " +
                      "(counted twice: counters aren't idempotent)");
    await tx.RollbackAsync(); // Undo the experiment.
}
Console.WriteLine("""

  That's why ProjectionRunner saves the checkpoint in the same transaction as the
  update: the change and the "I've handled it" marker commit together. After a
  crash an event is either fully handled (and skipped on restart) or not handled
  at all, so it's never counted twice. cart_summary also has the version check,
  as a second line of defence (and for read-your-writes).
""");

// ── 3. Rebuild ──────────────────────────────────────────────────────────────
Section("3. Delete the read models and rebuild them from events");

stop.Cancel();
await Task.WhenAll(running);

var before = await FingerprintAsync();
Console.WriteLine($"  Before: {before.Carts} carts, {before.Products} products   fingerprint {before.Hash[..12]}");

foreach (var r in runners) await r.ResetAsync();
await using (var conn = await db.OpenConnectionAsync())
    Console.WriteLine($"  Reset:  cart_summary has {await conn.ScalarAsync<long>(null, "SELECT COUNT(*) FROM cart_summary")} rows, checkpoints deleted");

stop = new CancellationTokenSource();
sw.Restart();
running = runners.Select(r => r.StartAsync(stop.Token)).ToArray();
foreach (var r in runners) await r.CaughtUp.WaitAsync(TimeSpan.FromSeconds(120));
foreach (var r in runners) await r.WaitUntilIdleAsync(TimeSpan.FromSeconds(120));
Console.WriteLine($"  Replayed {runners[0].EventsProcessed} events into each projection in {sw.ElapsedMilliseconds} ms");

var after = await FingerprintAsync();
Console.WriteLine($"  After:  {after.Carts} carts, {after.Products} products   fingerprint {after.Hash[..12]}");
Console.WriteLine(before == after
    ? "  Identical. The read models hold nothing that isn't derivable from the events."
    : "  DIFFERENT! Something non-deterministic crept into a projection (e.g. using the clock instead of the event's time).");
Console.WriteLine("""

  Rebuilding is how you fix a projection bug, change a table's shape, or move a
  read model to a different database. With a lot of history you'd build the new
  version into new tables alongside the old one, then switch reads over
  (blue/green), instead of emptying the live tables.
""");

// ── 4. A new question about old data ────────────────────────────────────────
Section("4. A projection written today, run over all of history");

// Marketing asks: "how do our discount codes perform?" Nobody planned for that,
// but every DiscountApplied, checkout and abandonment is already stored.
var discounts = new ProjectionRunner(kurrent, db, new DiscountUsageProjection());
await discounts.EnsureSchemaAsync();
await discounts.ResetAsync(); // Always from the beginning, for the lesson.
var discountsRun = discounts.StartAsync(stop.Token);
await discounts.CaughtUp.WaitAsync(TimeSpan.FromSeconds(120));
await discounts.WaitUntilIdleAsync();

await using (var conn = await db.OpenConnectionAsync())
{
    Console.WriteLine($"  {"code",-10} {"applied",8} {"bought",7} {"abandoned",10} {"conversion",11} {"revenue",9}");
    foreach (var d in await conn.QueryAsync("""
        SELECT code, times_applied, carts_checked_out, carts_abandoned, revenue,
               CASE WHEN times_applied = 0 THEN 0 ELSE ROUND(100.0 * carts_checked_out / times_applied, 1) END
        FROM discount_usage ORDER BY code
        """, r => (Code: r.GetString(0), Applied: r.GetInt32(1), Bought: r.GetInt32(2), Abandoned: r.GetInt32(3),
                  Revenue: r.GetDecimal(4), Conversion: r.GetDecimal(5))))
        Console.WriteLine($"  {d.Code,-10} {d.Applied,8} {d.Bought,7} {d.Abandoned,10} {d.Conversion,10:0.0}% {d.Revenue,9:0.00}");
}
Console.WriteLine("""

  In a CRUD system that only stored each cart's current state, carts that applied
  a code and were then abandoned would leave no trace. Here the answer covers every
  cart since the very first event.
""");

stop.Cancel();
await Task.WhenAll([.. running, discountsRun]);

Console.WriteLine($"\n{Playground.AdminerHint("discount_usage", "cart_summary")}");
Console.WriteLine("\nNext: dotnet run lessons/06-event-versioning.cs");

// ── helpers ─────────────────────────────────────────────────────────────────

async Task<long?> CartVersionAsync(Guid id)
{
    await using var conn = await db.OpenConnectionAsync();
    return await conn.ScalarAsync<long?>(null, "SELECT version FROM cart_summary WHERE cart_id = @id", default, ("id", id));
}

async Task WaitForCartVersionAsync(Guid id, ulong revision)
{
    var deadline = DateTime.UtcNow.AddSeconds(10);
    while (await CartVersionAsync(id) is not { } v || (ulong)v < revision)
    {
        if (DateTime.UtcNow > deadline) throw new TimeoutException($"cart_summary never reached revision {revision}");
        await Task.Delay(10);
    }
}

async Task<(long Carts, long Products, string Hash)> FingerprintAsync()
{
    await using var conn = await db.OpenConnectionAsync();
    var carts = await conn.ScalarAsync<long>(null, "SELECT COUNT(*) FROM cart_summary");
    var products = await conn.ScalarAsync<long>(null, "SELECT COUNT(*) FROM product_activity");
    var hash = await conn.ScalarAsync<string>(null, """
        SELECT md5(
          COALESCE((SELECT string_agg(concat_ws('|', cart_id, status, item_count, subtotal, discount_code, total, updated_at, version), ',' ORDER BY cart_id) FROM cart_summary), '') ||
          COALESCE((SELECT string_agg(concat_ws('|', cart_id, sku, quantity, unit_price), ',' ORDER BY cart_id, sku) FROM cart_line), '') ||
          COALESCE((SELECT string_agg(concat_ws('|', sku, times_added, times_removed, units_checked_out, units_abandoned, gross_revenue), ',' ORDER BY sku) FROM product_activity), ''))
        """);
    return (carts, products, hash!);
}

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");

/// <summary>
/// Discount code performance. Defined right here in the lesson to show how little a
/// new read model takes: a table, a reset, and an Apply method.
/// </summary>
sealed class DiscountUsageProjection : IProjection
{
    public string Name => "discount_usage";

    public string Schema => """
        CREATE TABLE IF NOT EXISTS discount_usage (
            code              text PRIMARY KEY,
            times_applied     int NOT NULL DEFAULT 0,
            carts_checked_out int NOT NULL DEFAULT 0,
            carts_abandoned   int NOT NULL DEFAULT 0,
            revenue           numeric(12,2) NOT NULL DEFAULT 0
        );
        -- Which open cart uses which code: this projection's own private lookup.
        CREATE TABLE IF NOT EXISTS discount_usage_cart (
            cart_id uuid PRIMARY KEY,
            code    text NOT NULL
        );
        """;

    public string ResetSql => "TRUNCATE discount_usage, discount_usage_cart;";

    public async Task ApplyAsync(ICartEvent @event, EventContext ctx, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        switch (@event)
        {
            case DiscountApplied e:
                await conn.ExecAsync(tx, """
                    INSERT INTO discount_usage (code, times_applied) VALUES (@code, 1)
                    ON CONFLICT (code) DO UPDATE SET times_applied = discount_usage.times_applied + 1
                    """, ct, ("code", e.Code));
                await conn.ExecAsync(tx, "INSERT INTO discount_usage_cart (cart_id, code) VALUES (@id, @code) ON CONFLICT DO NOTHING",
                    ct, ("id", e.CartId), ("code", e.Code));
                break;

            case CartCheckedOut e:
                await conn.ExecAsync(tx, """
                    UPDATE discount_usage d SET carts_checked_out = carts_checked_out + 1, revenue = revenue + @total
                    FROM discount_usage_cart c WHERE c.cart_id = @id AND c.code = d.code
                    """, ct, ("id", e.CartId), ("total", e.Total));
                await conn.ExecAsync(tx, "DELETE FROM discount_usage_cart WHERE cart_id = @id", ct, ("id", e.CartId));
                break;

            case CartAbandoned e:
                await conn.ExecAsync(tx, """
                    UPDATE discount_usage d SET carts_abandoned = carts_abandoned + 1
                    FROM discount_usage_cart c WHERE c.cart_id = @id AND c.code = d.code
                    """, ct, ("id", e.CartId));
                await conn.ExecAsync(tx, "DELETE FROM discount_usage_cart WHERE cart_id = @id", ct, ("id", e.CartId));
                break;
        }
    }
}
