#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 11: snapshots for long streams
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/11-snapshots.cs
//
// Every command reads the cart's whole stream and folds it into state. For a
// cart with 20 events that's nothing. But some streams grow without limit: a
// customer who tweaks quantities all year, a bank account, an IoT sensor.
//
// A snapshot is the folded state at some revision, stored so the next load can
// start there and read only the events after it.
//
//   without:  read events 0 … 5001, fold all of them
//   with:     read snapshot @5000, read events 5001 … 5001, fold 1
//
// Code: CartSnapshotStore (snapshot streams), CartCommandHandler.Snapshots
// ─────────────────────────────────────────────────────────────────────────────

using System.Diagnostics;
using System.Text;
using KurrentDB.Client;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;

await using var kurrent = Playground.CreateKurrentDbClient();
var store = new CartEventStore(kurrent);
var snapshots = new CartSnapshotStore(kurrent);
var plain = new CartCommandHandler(store);
var snapshotting = new CartCommandHandler(store) { Snapshots = snapshots, SnapshotEvery = 100 };

// ── 1. A long stream ────────────────────────────────────────────────────────
Section("1. A cart with a very long history");

const int Changes = 5000;
var cartId = Guid.NewGuid();
await plain.HandleAsync(new OpenCart(cartId, Guid.NewGuid()));
await plain.HandleAsync(new AddItem(cartId, "MUG", "Coffee mug", 8.50m, 1));
// Append the changes directly, 500 per write, to build the stream quickly.
var revision = 1ul;
for (var written = 0; written < Changes; written += 500)
{
    var batch = Enumerable.Range(written, 500).Select(i => (ICartEvent)new ItemQuantityChanged(cartId, "MUG", i % 10 + 1)).ToList();
    revision = await store.AppendAsync(cartId, revision, batch);
}
Console.WriteLine($"  {CartEventStore.StreamName(cartId)} now has {revision + 1:N0} events.");
Console.WriteLine($"  {Playground.StreamUrl(CartEventStore.StreamName(cartId))}");

// ── 2. Without a snapshot ───────────────────────────────────────────────────
Section("2. Handling commands by replaying the whole stream");

var full = await TimeCommandsAsync(plain, 5);
Console.WriteLine($"  5 commands, average {full:0.0} ms each: every one reads and folds {revision + 1:N0}+ events.");

// ── 3. With snapshots ───────────────────────────────────────────────────────
Section("3. The same commands with snapshots");

Console.WriteLine($"  Snapshot stream before: {await DescribeSnapshotAsync()}");
var first = await TimeCommandsAsync(snapshotting, 1);
Console.WriteLine($"  1st command: {first:0.0} ms. No snapshot yet, so it read everything, then saved one.");
Console.WriteLine($"  Snapshot stream after:  {await DescribeSnapshotAsync()}");
var withSnapshot = await TimeCommandsAsync(snapshotting, 5);
Console.WriteLine($"  Next 5 commands: average {withSnapshot:0.0} ms each ({full / withSnapshot:0}× faster). Each reads the");
Console.WriteLine("  snapshot plus the few events after it.");
Console.WriteLine($"  {Playground.StreamUrl(CartSnapshotStore.StreamName(cartId))}");

Console.WriteLine("\n  The snapshot, as stored:");
var stored = await snapshots.ReadAsync(cartId);
Console.WriteLine("    " + Encoding.UTF8.GetString(CartSnapshotStore.Serialize(stored!)));

// Many more commands: a new snapshot every 100 events, and only the latest is kept.
for (var i = 0; i < 250; i++)
    await snapshotting.HandleAsync(new ChangeQuantity(cartId, "MUG", i % 10 + 1));
var readable = 0;
await foreach (var _ in kurrent.ReadStreamAsync(Direction.Forwards, CartSnapshotStore.StreamName(cartId), StreamPosition.Start))
    readable++;
Console.WriteLine($"\n  After 250 more commands: {await DescribeSnapshotAsync()}.");
Console.WriteLine($"  Readable events in the snapshot stream: {readable}. Its $maxCount = 1 hides older snapshots,");
Console.WriteLine("  and KurrentDB's scavenge eventually deletes them from disk.");

// ── 4. Only a cache ─────────────────────────────────────────────────────────
Section("4. A snapshot is a cache: the events are still the truth");

var fromEvents = CartDecider.Fold((await store.ReadAsync(cartId)).Events);
var snap = (await snapshots.ReadAsync(cartId))!;
var tail = await store.ReadAsync(cartId, snap.Revision + 1);
var fromSnapshot = tail.Events.Aggregate(snap.State, CartDecider.Evolve);
Console.WriteLine($"  Full replay:           {Describe(fromEvents)}");
Console.WriteLine($"  Snapshot @{snap.Revision} + {tail.Events.Count} event(s): {Describe(fromSnapshot)}");
Console.WriteLine($"  Same state: {Describe(fromEvents) == Describe(fromSnapshot)}");

// Simulate a deploy that changed the Cart record: old snapshots have the old schema version.
await snapshots.WriteAsync(cartId, snap with { SchemaVersion = CartSnapshotStore.CurrentSchemaVersion - 1 });
Console.WriteLine($"\n  Now the latest snapshot has schema version {CartSnapshotStore.CurrentSchemaVersion - 1}; the code expects {CartSnapshotStore.CurrentSchemaVersion}.");
Console.WriteLine($"  ReadAsync returns: {(await snapshots.ReadAsync(cartId) is null ? "null, so it's ignored" : "a snapshot?!")}");
var afterUpgrade = await TimeCommandsAsync(snapshotting, 1);
Console.WriteLine($"  The next command replayed the whole stream ({afterUpgrade:0.0} ms) and saved a fresh snapshot:");
Console.WriteLine($"  {await DescribeSnapshotAsync()}");
Console.WriteLine("""

  No migration was needed. Because snapshots can always be rebuilt from events,
  "change the shape" is just "bump the version and let them rebuild".
""");

// ── 5. When to snapshot ─────────────────────────────────────────────────────
Section("5. When (not) to use snapshots");

var normalCart = Guid.NewGuid();
await plain.HandleAsync(new OpenCart(normalCart, Guid.NewGuid()));
for (var i = 0; i < 10; i++)
    await plain.HandleAsync(new AddItem(normalCart, $"SKU{i}", $"Product {i}", 5m, 1));
var sw = Stopwatch.StartNew();
for (var i = 0; i < 5; i++)
    await plain.HandleAsync(new ChangeQuantity(normalCart, "SKU0", i + 2));
Console.WriteLine($"  A typical 11-event cart, no snapshot: {sw.Elapsed.TotalMilliseconds / 5:0.0} ms per command.");

Console.WriteLine("""

  Snapshots add moving parts (a second stream, schema versions, a cache that can
  be stale), so use them only where loads are measurably slow. Most carts never
  get near that.

  • Prefer short streams by design. A cart ends at checkout; a bank account can
    "close the books" each year: a new stream starts with an opening balance.
  • Snapshot every N events (here 100), after the append, and never fail a
    command because the snapshot couldn't be saved.
  • Trade-off with lesson 08: duplicate detection only sees command IDs in the
    events after the snapshot. Keep N well above how far behind a retry can be,
    or keep recent command IDs in the snapshot too.
  • Some event stores keep snapshots in a database table instead. A stream with
    $maxCount = 1 keeps everything in one place and needs no extra table.

Next: dotnet run lessons/12-subscribe-to-all.cs
""");

// ── helpers ─────────────────────────────────────────────────────────────────

async Task<double> TimeCommandsAsync(CartCommandHandler handler, int count)
{
    var sw = Stopwatch.StartNew();
    for (var i = 0; i < count; i++)
        await handler.HandleAsync(new ChangeQuantity(cartId, "MUG", Random.Shared.Next(1, 11)));
    return sw.Elapsed.TotalMilliseconds / count;
}

async Task<string> DescribeSnapshotAsync() =>
    await snapshots.ReadAsync(cartId) is { } s ? $"a snapshot at revision {s.Revision:N0}" : "no snapshot";

static string Describe(Cart cart) =>
    $"{cart.Status}, {string.Join(", ", cart.Lines.Values.OrderBy(l => l.Sku).Select(l => $"{l.Sku} ×{l.Quantity}"))}, total {cart.Total:0.00}";

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");
