#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 12: subscribing to $all with a server-side filter
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/12-subscribe-to-all.cs
//
// The projections so far read $ce-cart. That stream is built by a system
// projection ($by_category): for every cart event, KurrentDB writes a second,
// link event into $ce-cart. It works, but:
//   • it needs the projection engine running (--run-projections=All)
//   • every event is written twice (the event, then its link)
//   • the link is written a moment later, so subscribers see events later
//
// $all is the whole log, every event in every stream, in commit order. A
// subscription to $all can carry a filter that the server applies, by stream
// name or event type, so only matching events cross the network.
// ─────────────────────────────────────────────────────────────────────────────

using System.Collections.Concurrent;
using System.Diagnostics;
using KurrentDB.Client;
using EventTypeFilter = KurrentDB.Client.EventTypeFilter;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;
using ShoppingCart.Infrastructure.Demo;

await using var kurrent = Playground.CreateKurrentDbClient();
var store = new CartEventStore(kurrent);
var handler = new CartCommandHandler(store);

// ── 1. Delivery delay ───────────────────────────────────────────────────────
Section("1. How soon each subscription sees a new event");

var written = new ConcurrentDictionary<(string Stream, ulong Revision), long>();
var seenViaCategory = new ConcurrentBag<double>();
var seenViaAll = new ConcurrentBag<double>();
using var stopLive = new CancellationTokenSource();

var categoryReady = new TaskCompletionSource();
var categoryTask = Task.Run(async () =>
{
    await using var sub = kurrent.SubscribeToStream("$ce-cart", FromStream.End, resolveLinkTos: true, cancellationToken: stopLive.Token);
    await foreach (var message in sub.Messages)
    {
        if (message is StreamMessage.SubscriptionConfirmation) categoryReady.TrySetResult();
        if (message is StreamMessage.Event(var e)) Record(seenViaCategory, e);
    }
});

var allReady = new TaskCompletionSource();
var allTask = Task.Run(async () =>
{
    // "cart-", not "cart": the prefix "cart" would also match lesson 11's cartsnapshot-… streams.
    var filter = new SubscriptionFilterOptions(StreamFilter.Prefix("cart-"));
    await using var sub = kurrent.SubscribeToAll(FromAll.End, filterOptions: filter, cancellationToken: stopLive.Token);
    await foreach (var message in sub.Messages)
    {
        if (message is StreamMessage.SubscriptionConfirmation) allReady.TrySetResult();
        if (message is StreamMessage.Event(var e)) Record(seenViaAll, e);
    }
});

await Task.WhenAll(categoryReady.Task, allReady.Task).WaitAsync(TimeSpan.FromSeconds(10));
var warmUp = Guid.NewGuid(); // The first append pays for connection setup; leave it out of the numbers.
await store.AppendAsync(warmUp, null, [new CartOpened(warmUp, Guid.NewGuid(), DateTimeOffset.UtcNow)]);
await Task.Delay(200);

// One append at a time, with a pause, so each event's delay is measured on its own. The clock
// starts before the append is sent: $all can deliver the event before the append call returns.
for (var i = 0; i < 40; i++)
{
    var cartId = Guid.NewGuid();
    written[(CartEventStore.StreamName(cartId), 0)] = Stopwatch.GetTimestamp();
    await store.AppendAsync(cartId, null, [new CartOpened(cartId, Guid.NewGuid(), DateTimeOffset.UtcNow)]);
    await Task.Delay(25);
}
var deadline = DateTime.UtcNow.AddSeconds(10);
while ((seenViaCategory.Count < 40 || seenViaAll.Count < 40) && DateTime.UtcNow < deadline)
    await Task.Delay(50);
stopLive.Cancel();
await Task.WhenAll(categoryTask, allTask).ContinueWith(_ => { });

Console.WriteLine($"  40 new carts, time from sending the append to the subscriber receiving the event:");
Console.WriteLine($"    $ce-cart (link events)    {Stats(seenViaCategory)}");
Console.WriteLine($"    $all, prefix \"cart-\"      {Stats(seenViaAll)}");
Console.WriteLine("""

  $ce-cart has an extra hop: $by_category reads the event, then writes a link to
  it. Under heavy write load that hop can fall seconds behind. $all delivers the
  event itself, as soon as it's committed.
""");

// ── 2. Filters ──────────────────────────────────────────────────────────────
Section("2. Server-side filters over the whole log");

await new ShoppingSimulator(handler, seed: 1200).RunAsync(30); // Make sure there's something to find.

Console.WriteLine("  Reading every event ever written, from the start of $all, through different filters:\n");
await CountAsync("no filter (system events excluded)", EventTypeFilter.ExcludeSystemEvents());
await CountAsync("stream prefix \"cart-\"", StreamFilter.Prefix("cart-"));
await CountAsync("stream prefix \"cart\"  (oops: snapshots too)", StreamFilter.Prefix("cart"));
await CountAsync("stream prefixes \"cart-\", \"order-\"", StreamFilter.Prefix("cart-", "order-"));
await CountAsync("event type \"DiscountApplied\"", EventTypeFilter.Prefix("DiscountApplied"));
await CountAsync("event type regex ^Cart(CheckedOut|Abandoned)$", EventTypeFilter.RegularExpression("^Cart(CheckedOut|Abandoned)$"));
Console.WriteLine("""

  The filter runs on the server: events that don't match never cross the network.
  The server still scans the log, so a filter saves bandwidth and client work,
  not disk reads.
""");

// ── 3. Checkpoints ──────────────────────────────────────────────────────────
Section("3. Checkpoints when matches are rare");

Console.WriteLine("""
  Suppose a projection only wants an event type that is almost never written. It
  could scan millions of events between matches. If it only saved its position
  after handling an event, a restart would scan all of them again.

  So a filtered subscription also sends "checkpoint reached" messages with the
  current position in $all, matches or not. Save that position, and a restart
  resumes from there.
""");
var (matches, checkpoints, lastCheckpoint, elapsed) = await ScanAsync(FromAll.Start, EventTypeFilter.Prefix("GiftWrapAdded"), checkpointInterval: 1);
Console.WriteLine($"  Filter event type \"GiftWrapAdded\" (never written), from the start:");
Console.WriteLine($"    {matches} matches, {checkpoints} checkpoints, last at {lastCheckpoint}, {elapsed.TotalMilliseconds:0} ms");

if (lastCheckpoint is { } resumeAt)
{
    var resumed = await ScanAsync(FromAll.After(resumeAt), EventTypeFilter.Prefix("GiftWrapAdded"), checkpointInterval: 1);
    Console.WriteLine($"  Restarted from that checkpoint: {resumed.Elapsed.TotalMilliseconds:0} ms, nothing rescanned.");
}

Console.WriteLine("""

  A checkpoint in $all is a Position: (commit, prepare), two numbers. It's global,
  where a $ce-cart checkpoint is a number in one stream. Store both numbers.
""");

// ── 4. Which to use ─────────────────────────────────────────────────────────
Section("4. $ce-cart or $all?");
Console.WriteLine("""
                        $ce-cart                       $all + filter
  needs                 the projection engine          nothing extra
  extra writes          one link per event             none
  delivery              after $by_category catches up  as soon as committed
  checkpoint            one number                     a Position (two numbers)
  can mix categories    no (one stream per category)   yes: cart- and order- together
  event types           all of them                    filter by type too

  KurrentDB's own guidance is to prefer $all with a filter for new code. The
  playground uses $ce-cart because it's easy to see in the web UI, and because
  "subscribe to one stream" is the simplest model to learn first.

  To switch ProjectionRunner over, change SubscribeToStream to SubscribeToAll
  with StreamFilter.Prefix("cart-"), store Position instead of a stream number,
  and save the position on AllStreamCheckpointReached as well as on events.

Next: dotnet run lessons/13-persistent-subscriptions.cs
""");

// ── helpers ─────────────────────────────────────────────────────────────────

void Record(ConcurrentBag<double> into, ResolvedEvent e)
{
    if (written.TryGetValue((e.Event.EventStreamId, e.Event.EventNumber.ToUInt64()), out var at))
        into.Add(Stopwatch.GetElapsedTime(at).TotalMilliseconds);
}

static string Stats(ConcurrentBag<double> values)
{
    if (values.IsEmpty) return "nothing received";
    var v = values.Order().ToArray();
    return $"p50 {v[v.Length / 2],6:0.0} ms   max {v[^1],6:0.0} ms   ({v.Length} received)";
}

async Task CountAsync(string label, IEventFilter filter)
{
    var (count, _, _, elapsed) = await ScanAsync(FromAll.Start, filter, checkpointInterval: 1);
    Console.WriteLine($"    {label,-48} {count,8:N0} events  {elapsed.TotalMilliseconds,6:0} ms");
}

// Catches up from `start` through `filter` and stops at the end of the log.
async Task<(long Matches, int Checkpoints, Position? Last, TimeSpan Elapsed)> ScanAsync(FromAll start, IEventFilter filter, uint checkpointInterval)
{
    var sw = Stopwatch.StartNew();
    long matches = 0;
    var checkpointsSeen = 0;
    Position? last = null;
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(120));
    await using var sub = kurrent.SubscribeToAll(start, filterOptions: new SubscriptionFilterOptions(filter, checkpointInterval),
        cancellationToken: timeout.Token);
    await foreach (var message in sub.Messages)
    {
        switch (message)
        {
            case StreamMessage.Event:
                matches++;
                break;
            case StreamMessage.AllStreamCheckpointReached(var position):
                checkpointsSeen++;
                last = position;
                break;
            case StreamMessage.CaughtUp or StreamMessage.AllStreamCaughtUp:
                return (matches, checkpointsSeen, last, sw.Elapsed);
        }
    }
    return (matches, checkpointsSeen, last, sw.Elapsed);
}

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");
