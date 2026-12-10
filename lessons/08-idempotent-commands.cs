#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 08: idempotent commands
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/08-idempotent-commands.cs
//
// A client sends "add 1 mug". The server handles it, but the response is lost
// (timeout, dropped connection, app killed). The client can't tell whether it
// worked, so it sends the command again. Without care, the cart now has 2 mugs.
//
// The fix: the client gives each command an ID and reuses it when retrying.
// Two layers then make a retry harmless:
//   1. The handler records the command ID in the metadata of the events it
//      writes, and skips a command whose ID is already in the stream.
//   2. Event IDs are derived from the command ID. KurrentDB treats an append of
//      events it already has, at the same expected revision, as a no-op. That
//      covers two copies of a command racing each other.
//
// Code: CartCommandHandler.HandleAsync(command, commandId)
//       CartEventStore.AppendAsync(..., commandId)  and  DeterministicId
// ─────────────────────────────────────────────────────────────────────────────

using System.Text;
using KurrentDB.Client;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;

await using var kurrent = Playground.CreateKurrentDbClient();
var store = new CartEventStore(kurrent);
var handler = new CartCommandHandler(store);

// ── 1. The problem ──────────────────────────────────────────────────────────
Section("1. A retried command without an ID");

var cart1 = await NewCartAsync();
await handler.HandleAsync(new AddItem(cart1, "MUG", "Coffee mug", 8.50m, 1));
Console.WriteLine("  Client: AddItem(MUG ×1) ... the response never arrives. Retrying.");
await handler.HandleAsync(new AddItem(cart1, "MUG", "Coffee mug", 8.50m, 1));
Console.WriteLine($"  Cart: {await LinesAsync(cart1)}   ← the customer asked for 1");

// ── 2. Command IDs ──────────────────────────────────────────────────────────
Section("2. The same retry, with a command ID");

var cart2 = await NewCartAsync();
var addMug = new AddItem(cart2, "MUG", "Coffee mug", 8.50m, 1);
var commandId = Guid.NewGuid(); // Chosen by the client, once per user action.

var first = await handler.HandleAsync(addMug, commandId);
Console.WriteLine($"  Attempt 1 (command {Short(commandId)}): {Describe(first)}");
Console.WriteLine("  ... the response never arrives. Retrying with the SAME command ID.");
var retry = await handler.HandleAsync(addMug, commandId);
Console.WriteLine($"  Attempt 2 (command {Short(commandId)}): {Describe(retry)}");
Console.WriteLine($"  Cart: {await LinesAsync(cart2)}");

Console.WriteLine("\n  How the handler knew: the command ID is in each event's metadata.");
await foreach (var e in kurrent.ReadStreamAsync(Direction.Forwards, CartEventStore.StreamName(cart2), StreamPosition.Start))
    Console.WriteLine($"    #{e.Event.EventNumber} {e.Event.EventType,-12} id {Short(e.Event.EventId.ToGuid())}  metadata {Shorten(Encoding.UTF8.GetString(e.Event.Metadata.Span))}");
Console.WriteLine($"  (In the web UI: {Playground.StreamUrl(CartEventStore.StreamName(cart2))})");

Console.WriteLine("""

  A retry gets back the events the original wrote, so the client can show the
  same result as if the first response had arrived.
""");

// ── 3. What KurrentDB does on its own ───────────────────────────────────────
Section("3. KurrentDB's own duplicate check, and its limit");

// Event IDs derived from the command ID: the same command always produces the same IDs.
var stream = $"idempotency-demo-{Guid.NewGuid():N}";
var cmd = Guid.NewGuid();
EventData[] Batch() => [new(Uuid.FromGuid(DeterministicId.ForEvent(cmd, 0)), "Demo", "{}"u8.ToArray())];

await kurrent.AppendToStreamAsync(stream, StreamState.NoStream, Batch());
Console.WriteLine($"  Append event {Short(DeterministicId.ForEvent(cmd, 0))} expecting NoStream:      written. Stream length {await CountAsync(stream)}");
await kurrent.AppendToStreamAsync(stream, StreamState.NoStream, Batch());
Console.WriteLine($"  Exactly the same append again:                     accepted, nothing written. Length {await CountAsync(stream)}");
await kurrent.AppendToStreamAsync(stream, StreamState.StreamRevision(0), Batch());
Console.WriteLine($"  Same event, but expecting the CURRENT revision (0): written again! Length {await CountAsync(stream)}");

Console.WriteLine("""

  KurrentDB recognises a replay of the exact same append. But a handler that
  re-reads the stream before retrying appends at a newer revision, and KurrentDB
  sees a new write. That's why the handler's own check (layer 1) is needed.
""");

// ── 4. Racing duplicates ────────────────────────────────────────────────────
Section("4. Five copies of one command, all at once");

// A client with an aggressive timeout fires the same command 5 times in parallel.
// They can all read the cart before any of them writes, so layer 1 sees nothing.
var cart4 = await NewCartAsync();
var burstId = Guid.NewGuid();
var sw = System.Diagnostics.Stopwatch.StartNew();
var burst = await Task.WhenAll(Enumerable.Range(0, 5).Select(async i =>
{
    try
    {
        // A single attempt each, to see what KurrentDB answers.
        return Describe(await handler.HandleAsync(new AddItem(cart4, "BEANS", "Coffee beans 1kg", 24.00m, 1), burstId));
    }
    catch (Exception ex) when (CartCommandHandler.IsTransient(ex))
    {
        return $"TIMEOUT after {sw.ElapsedMilliseconds} ms";
    }
}));
Console.WriteLine("  With a shared command ID, one attempt each:");
foreach (var r in burst) Console.WriteLine($"    {r}");
Console.WriteLine($"  Cart: {await LinesAsync(cart4)}");
Console.WriteLine("""

  Only one copy was written (layer 2). But KurrentDB answers an identical append
  that arrives while the original is still in flight with a timeout, not success.
  To those clients it looks like a failure, though nothing is wrong.

  A timeout means "it may or may not have been written": exactly what command IDs
  are for. HandleWithRetryAsync retries timeouts, but only when there's a command
  ID. The retry re-reads, finds the ID (layer 1), and reports the original result:
""");

var cart4b = await NewCartAsync();
var burstId2 = Guid.NewGuid();
sw.Restart();
var retried = await Task.WhenAll(Enumerable.Range(0, 5).Select(_ =>
    handler.HandleWithRetryAsync(new AddItem(cart4b, "BEANS", "Coffee beans 1kg", 24.00m, 1), burstId2)));
foreach (var r in retried) Console.WriteLine($"    {Describe(r)}");
Console.WriteLine($"  Cart: {await LinesAsync(cart4b)}   (all answered within {sw.ElapsedMilliseconds} ms)");

var cart5 = await NewCartAsync();
var noIds = await Task.WhenAll(Enumerable.Range(0, 5).Select(_ =>
    handler.HandleWithRetryAsync(new AddItem(cart5, "BEANS", "Coffee beans 1kg", 24.00m, 1), commandId: null, maxAttempts: 10)));
Console.WriteLine($"\n  Without command IDs:       {string.Join(", ", noIds.Select(Describe))}");
Console.WriteLine($"  Cart: {await LinesAsync(cart5)}");

Console.WriteLine("""

  Without IDs, the five appends conflict instead (different event IDs, same
  revision), and the conflict retry from lesson 03 makes things worse: every copy
  eventually succeeds. And a timeout couldn't safely be retried at all.

  Limits worth knowing:
  • A command that changed nothing writes no event, so it leaves no ID behind. A
    retry is decided afresh, which is fine: it changed nothing the first time either.
  • IDs are only checked within one cart's stream. A command that creates a stream
    with a new random ID (e.g. "open a cart") should take that ID from the client too.
  • The check reads the whole stream. For very long streams, keep recent command IDs
    in a dedupe table with an expiry instead.

Next: dotnet run lessons/09-resilient-subscriptions.cs
""");

// ── helpers ─────────────────────────────────────────────────────────────────

async Task<Guid> NewCartAsync()
{
    var id = Guid.NewGuid();
    await handler.HandleAsync(new OpenCart(id, Guid.NewGuid()));
    return id;
}

async Task<string> LinesAsync(Guid cartId)
{
    var cart = CartDecider.Fold((await store.ReadAsync(cartId)).Events);
    return string.Join(", ", cart.Lines.Values.Select(l => $"{l.Quantity}×{l.Sku}"));
}

async Task<int> CountAsync(string s) =>
    (await kurrent.ReadStreamAsync(Direction.Forwards, s, StreamPosition.Start).ToListAsync()).Count;

static string Describe(CommandResult r) => r.AlreadyProcessed
    ? $"already processed (returned original {string.Join(", ", r.Events.Select(e => e.GetType().Name))})"
    : $"wrote {string.Join(", ", r.Events.Select(e => e.GetType().Name))}";

static string Short(Guid id) => id.ToString("N")[..8];

static string Shorten(string s) =>
    System.Text.RegularExpressions.Regex.Replace(s, @"([0-9a-f]{8})-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "$1…");

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");
