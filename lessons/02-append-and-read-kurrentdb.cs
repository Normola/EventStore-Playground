#:package KurrentDB.Client@1.6.1
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 02: the same ideas, in a real event store
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/02-append-and-read-kurrentdb.cs
//
// This lesson uses the raw KurrentDB client, with no domain code, so you can
// see exactly what is stored: an event is a type name, a JSON body, optional
// JSON metadata, an ID and a position in its stream.
//
// Covered:
//   1. Appending events to a new stream (expected state: NoStream)
//   2. Reading a stream forwards, and backwards for "the latest event"
//   3. Appending with an expected revision, and what a conflict looks like
//   4. Metadata: correlation and causation IDs
//   5. Category streams: $ce-cart contains every cart's events
// ─────────────────────────────────────────────────────────────────────────────

using System.Text;
using System.Text.Json;
using KurrentDB.Client;

await using var client = new KurrentDBClient(KurrentDBClientSettings.Create("kurrentdb://localhost:2113?tls=false"));

var cartId = Guid.NewGuid();
var stream = $"cart-{cartId:N}";
var correlationId = Guid.NewGuid();

// ── 1. Append to a new stream ───────────────────────────────────────────────
Section("1. Append three events to a new stream");

var first = await client.AppendToStreamAsync(stream, StreamState.NoStream, [
    Event("CartOpened",  new { cartId, customerId = Guid.NewGuid(), openedAt = DateTimeOffset.UtcNow }),
    Event("ItemAdded",   new { cartId, sku = "MUG", name = "Coffee mug", unitPrice = 8.50m, quantity = 1 }),
    Event("ItemAdded",   new { cartId, sku = "BEANS", name = "Coffee beans 1kg", unitPrice = 24.00m, quantity = 1 }),
]);
Console.WriteLine($"  Wrote to {stream}");
Console.WriteLine($"  Next expected state: {first.NextExpectedStreamState}   (revisions are zero-based: 0, 1, 2)");
Console.WriteLine($"  Global log position: {first.LogPosition}   (every event in the database has one)");

// ── 2. Read it back ─────────────────────────────────────────────────────────
Section("2. Read the stream forwards");

await foreach (var e in client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start))
    Print(e);

Console.WriteLine("\n  ...and backwards, 1 event: the cheapest way to get the latest one");
await foreach (var e in client.ReadStreamAsync(Direction.Backwards, stream, StreamPosition.End, maxCount: 1))
    Print(e);

var missing = client.ReadStreamAsync(Direction.Forwards, $"cart-{Guid.NewGuid():N}", StreamPosition.Start);
Console.WriteLine($"\n  Reading a stream that doesn't exist gives ReadState = {await missing.ReadState} (not an exception)");

// ── 3. Expected revision ────────────────────────────────────────────────────
Section("3. Optimistic concurrency with expected revision");

await client.AppendToStreamAsync(stream, StreamState.StreamRevision(2), [
    Event("ItemQuantityChanged", new { cartId, sku = "MUG", newQuantity = 3 }),
]);
Console.WriteLine("  Append expecting revision 2: ok (the stream is now at 3)");

try
{
    // Someone who read the cart before that last write still thinks it's at 2.
    await client.AppendToStreamAsync(stream, StreamState.StreamRevision(2), [
        Event("CartCheckedOut", new { cartId, total = 32.50m, checkedOutAt = DateTimeOffset.UtcNow }),
    ]);
}
catch (WrongExpectedVersionException ex)
{
    Console.WriteLine($"  Append expecting revision 2 again: WrongExpectedVersionException");
    Console.WriteLine($"    expected {ex.ExpectedStreamState}, actual {ex.ActualStreamState}");
}

try
{
    await client.AppendToStreamAsync(stream, StreamState.NoStream, [Event("CartOpened", new { cartId })]);
}
catch (WrongExpectedVersionException)
{
    Console.WriteLine("  Append expecting NoStream: refused too, because the cart already exists");
}

// ── 4. Metadata ─────────────────────────────────────────────────────────────
Section("4. Metadata: who caused this, and as part of what?");

var addEventId = Uuid.NewUuid();
await client.AppendToStreamAsync(stream, StreamState.StreamRevision(3), [
    Event("DiscountApplied", new { cartId, code = "WELCOME10", percent = 10m },
          metadata: new { correlationId, causationId = correlationId, userAgent = "lesson-02" }, id: addEventId),
]);

await foreach (var e in client.ReadStreamAsync(Direction.Backwards, stream, StreamPosition.End, maxCount: 1))
{
    Print(e);
    Console.WriteLine($"         metadata {Encoding.UTF8.GetString(e.Event.Metadata.Span)}");
}
Console.WriteLine("  Domain data goes in the body; tracing and audit details go in metadata.");

// ── 5. Category stream ──────────────────────────────────────────────────────
Section("5. $ce-cart: every event from every cart-* stream");

// The standard $by_category projection links each event in "cart-<id>" into
// "$ce-cart". It runs in the background, so give it a moment to catch up.
var seen = 0;
for (var attempt = 0; attempt < 10 && seen < 5; attempt++)
{
    seen = 0;
    var category = client.ReadStreamAsync(Direction.Forwards, "$ce-cart", StreamPosition.Start, resolveLinkTos: true);
    if (await category.ReadState == ReadState.Ok)
        await foreach (var e in category)
            if (e.Event.EventStreamId == stream) seen++;
    if (seen < 5) await Task.Delay(500);
}

var totalCarts = 0;
var all = client.ReadStreamAsync(Direction.Forwards, "$ce-cart", StreamPosition.Start, resolveLinkTos: true);
if (await all.ReadState == ReadState.Ok)
    totalCarts = await all.Select(e => e.Event.EventStreamId).Distinct().CountAsync();

Console.WriteLine($"  $ce-cart holds {seen} events from this run's cart, and events from {totalCarts} cart stream(s) in total.");
Console.WriteLine("  A read model can subscribe to that one stream instead of finding every cart (lesson 04).");

Console.WriteLine($"""

  Look at them in the web UI (click an event to see its data and metadata):
    this cart   {StreamUrl(stream)}
    all carts   {StreamUrl("$ce-cart")}

Next: dotnet run lessons/03-cart-aggregate-and-concurrency.cs
""");

// ── helpers ─────────────────────────────────────────────────────────────────

// Opens a stream in the web UI's Stream Browser. (Lessons 03+ use Playground.StreamUrl.)
static string StreamUrl(string stream) => $"http://localhost:2113/web/index.html#/streams/{stream}";

static EventData Event(string type, object data, object? metadata = null, Uuid? id = null) =>
    new(id ?? Uuid.NewUuid(),
        type,
        JsonSerializer.SerializeToUtf8Bytes(data),
        metadata is null ? null : JsonSerializer.SerializeToUtf8Bytes(metadata));

static void Print(ResolvedEvent e) =>
    Console.WriteLine($"  #{e.Event.EventNumber,-3} {e.Event.EventType,-20} {Encoding.UTF8.GetString(e.Event.Data.Span)}");

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");
