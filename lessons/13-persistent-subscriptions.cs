#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 13: persistent subscriptions (competing consumers)
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/13-persistent-subscriptions.cs
//
// Every subscription so far was a catch-up subscription: the client keeps its
// own checkpoint and gets every event, in order. Run two copies of a projection
// and both handle every event.
//
// A persistent subscription is a consumer group that lives on the server:
//   • the server keeps the checkpoint
//   • events are shared out among the group's consumers, so you scale by adding
//     consumers, like a message queue
//   • each event must be acknowledged; a failed one is retried, then parked
//
// The price: order is no longer guaranteed. That suits work such as sending
// emails or calling webhooks. It doesn't suit read models (lessons 04-05).
// ─────────────────────────────────────────────────────────────────────────────

using System.Collections.Concurrent;
using KurrentDB.Client;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;
using ShoppingCart.Infrastructure.Demo;

const string Source = "$ce-cart";

await using var kurrent = Playground.CreateKurrentDbClient();
await using var persistent = Playground.CreatePersistentSubscriptionsClient();
var store = new CartEventStore(kurrent);
var handler = new CartCommandHandler(store);

Console.WriteLine($"""
  Consumer groups in the web UI: {Playground.KurrentDbUiUrl}/web/index.html#/subscriptions
""");

// ── 1. Round robin ──────────────────────────────────────────────────────────
Section("1. Three consumers share the work (round robin)");

var rr = await RunGroupAsync("lesson13-round-robin", SystemConsumerStrategies.RoundRobin, carts: 30);
rr.Print();
Console.WriteLine("""

  Each event went to exactly one consumer, so three consumers did the work of one
  three times as fast. But one cart's events were spread over several consumers,
  and because each takes a different time per event, a later event was sometimes
  finished before an earlier one: "CartCheckedOut" handled before "ItemAdded".
""");

// ── 2. Pinned ───────────────────────────────────────────────────────────────
Section("2. The same, with the pinned strategy");

var pinned = await RunGroupAsync("lesson13-pinned", SystemConsumerStrategies.Pinned, carts: 30);
pinned.Print();
Console.WriteLine("""

  Pinned hashes each event's stream to choose a consumer, so all of a cart's events
  go to the same consumer, which handles them one at a time, in order. It's
  "mostly ordered": when a consumer leaves or an event is retried, its events move
  or repeat. Treat order as likely, never guaranteed.
""");

// ── 3. Failures: retry, then park ───────────────────────────────────────────
Section("3. A failing event is retried, then parked");

var templateFixed = false;
var parkGroup = "lesson13-parking";
await RecreateGroupAsync(parkGroup, SystemConsumerStrategies.RoundRobin, maxRetryCount: 3);
var attempts = new ConcurrentDictionary<string, int>();
var handled = new ConcurrentBag<string>();
using var stopPark = new CancellationTokenSource();
var parkConsumer = ConsumeAsync(parkGroup, "worker", stopPark.Token, async (e, retryCount) =>
{
    var key = $"{e.Event.EventStreamId}@{e.Event.EventNumber}";
    attempts.AddOrUpdate(key, 1, (_, n) => n + 1);
    if (!templateFixed && e.Event.EventType == "ItemAdded" && CartEventSerializer.Deserialize(e.Event.EventType, e.Event.Data.Span) is ItemAdded { Sku: "GIFT-CARD" })
        throw new InvalidOperationException("no email template for gift cards");
    handled.Add(key);
    await Task.CompletedTask;
});
await WaitForConfirmationAsync();

var giftCart = Guid.NewGuid();
await handler.HandleAsync(new OpenCart(giftCart, Guid.NewGuid()));
await handler.HandleAsync(new AddItem(giftCart, "MUG", "Coffee mug", 8.50m, 1));
await handler.HandleAsync(new AddItem(giftCart, "GIFT-CARD", "Gift card", 25m, 1));
await handler.HandleAsync(new Checkout(giftCart));
var giftStream = CartEventStore.StreamName(giftCart);
var poisonKey = $"{giftStream}@2";

await WaitUntilAsync(() => handled.Count(k => k.StartsWith(giftStream)) >= 3 && attempts.GetValueOrDefault(poisonKey) >= 4);
await Task.Delay(500); // Let the server write the parked message.
var parkedStream = $"$persistentsubscription-{Source}::{parkGroup}-parked";
Console.WriteLine($"  ItemAdded(GIFT-CARD) failed {attempts.GetValueOrDefault(poisonKey)} times: the first try plus 3 retries (maxRetryCount: 3).");
Console.WriteLine($"  The other 3 events of the cart were handled. The failing one is now parked:");
Console.WriteLine($"    {parkedStream}: {await CountAsync(parkedStream)} event(s)");
Console.WriteLine($"    {Playground.StreamUrl(parkedStream)}");

templateFixed = true;
Console.WriteLine("\n  Deploying a fix (the template exists now), then replaying the parked messages...");
await persistent.ReplayParkedMessagesToStreamAsync(Source, parkGroup);
await WaitUntilAsync(() => handled.Contains(poisonKey));
Console.WriteLine($"  Handled after replay: {handled.Contains(poisonKey)}. Total attempts for it: {attempts[poisonKey]}.");
stopPark.Cancel();
await parkConsumer;

Console.WriteLine("""

  This is lesson 09's parked_event table, done by the server: Nack(Retry) until
  maxRetryCount, then the event is moved aside so it can't block the group. Code
  can also Nack(Park) at once for errors that retrying won't fix.
""");

// ── 4. A consumer dies mid-message ──────────────────────────────────────────
Section("4. A consumer dies without acknowledging");

var crashGroup = "lesson13-crash";
await RecreateGroupAsync(crashGroup, SystemConsumerStrategies.RoundRobin, maxRetryCount: 10);
var deliveries = new ConcurrentBag<(string Consumer, string Key, int? RetryCount)>();
using var stopA = new CancellationTokenSource();
using var stopB = new CancellationTokenSource();
var aGotOne = new TaskCompletionSource();

var consumerA = ConsumeAsync(crashGroup, "A", stopA.Token, async (e, retryCount) =>
{
    deliveries.Add(("A", $"{e.Event.EventStreamId}@{e.Event.EventNumber}", retryCount));
    aGotOne.TrySetResult();
    await Task.Delay(Timeout.Infinite, stopA.Token); // Hangs, then "crashes": never acks.
});
await WaitForConfirmationAsync();
var crashCart = Guid.NewGuid();
await handler.HandleAsync(new OpenCart(crashCart, Guid.NewGuid()));
await aGotOne.Task.WaitAsync(TimeSpan.FromSeconds(10));
var stuckKey = deliveries.First(d => d.Consumer == "A").Key;
Console.WriteLine($"  Consumer A received {stuckKey} and hung. Killing A, starting B...");
stopA.Cancel();
await consumerA;

var consumerB = ConsumeAsync(crashGroup, "B", stopB.Token, async (e, retryCount) =>
{
    deliveries.Add(("B", $"{e.Event.EventStreamId}@{e.Event.EventNumber}", retryCount));
    await Task.CompletedTask;
});
await WaitUntilAsync(() => deliveries.Any(d => d.Consumer == "B" && d.Key == stuckKey), TimeSpan.FromSeconds(20));
var redelivery = deliveries.FirstOrDefault(d => d.Consumer == "B" && d.Key == stuckKey);
Console.WriteLine(redelivery.Key is null
    ? "  B never received it (unexpected)."
    : $"  B received the same event, retryCount {redelivery.RetryCount}: the server saw A go without acknowledging it.");
stopB.Cancel();
await consumerB;

Console.WriteLine("""

  Delivery is at least once. If A had actually sent the email before dying, the
  customer gets two: make handlers idempotent (lesson 08), for example by recording
  "email sent for cart X" and checking it first.
""");

// ── 5. Summary ──────────────────────────────────────────────────────────────
Section("5. Catch-up or persistent?");
Console.WriteLine("""
                        catch-up (lessons 04-12)       persistent (this lesson)
  checkpoint kept by    the client (e.g. Postgres)     the server
  each event goes to    every subscriber               one consumer in the group
  order                 guaranteed                     not guaranteed (pinned: usually)
  failures              the client decides             retry, then park, built in
  scale by              partitioning yourself          adding consumers
  good for              read models, process managers  emails, webhooks, other work

  Groups are created once (here, at the start of each section) and live on until
  deleted. The UI's "Competing Consumers" page shows each group's progress,
  in-flight and parked messages.

Next: dotnet run lessons/14-minimal-api.cs
""");

foreach (var g in new[] { "lesson13-round-robin", "lesson13-pinned", parkGroup, crashGroup })
    await DeleteGroupAsync(g);

// ── helpers ─────────────────────────────────────────────────────────────────

// Starts three consumers in a fresh group, shops `carts` carts, and records who handled what, when.
async Task<GroupRun> RunGroupAsync(string group, string strategy, int carts)
{
    await RecreateGroupAsync(group, strategy, maxRetryCount: 10);
    var log = new ConcurrentQueue<(string Consumer, string Stream, ulong Revision)>();
    using var stop = new CancellationTokenSource();
    var consumers = new[] { "c1", "c2", "c3" }.Select(name => ConsumeAsync(group, name, stop.Token, async (e, _) =>
    {
        await Task.Delay(Random.Shared.Next(2, 25)); // "Send an email": each takes a different time.
        log.Enqueue((name, e.Event.EventStreamId, e.Event.EventNumber.ToUInt64()));
    })).ToArray();
    await WaitForConfirmationAsync();

    var cartIds = await new ShoppingSimulator(handler, seed: strategy.Length).RunAsync(carts);
    var expected = 0;
    foreach (var id in cartIds)
        expected += (int)((await store.ReadAsync(id)).Revision ?? 0) + 1;
    var streams = cartIds.Select(CartEventStore.StreamName).ToHashSet();

    await WaitUntilAsync(() => log.Count(l => streams.Contains(l.Stream)) >= expected, TimeSpan.FromSeconds(60));
    stop.Cancel();
    await Task.WhenAll(consumers);
    return new GroupRun(log.Where(l => streams.Contains(l.Stream)).ToList(), expected);
}

Task ConsumeAsync(string group, string name, CancellationToken ct, Func<ResolvedEvent, int?, Task> handle) => Task.Run(async () =>
{
    try
    {
        await using var sub = persistent.SubscribeToStream(Source, group, bufferSize: 10, cancellationToken: ct);
        await foreach (var message in sub.Messages.WithCancellation(ct))
        {
            if (message is not PersistentSubscriptionMessage.Event(var e, var retryCount))
                continue;
            try
            {
                await handle(e, retryCount);
                await sub.Ack(e);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                await sub.Nack(PersistentSubscriptionNakEventAction.Retry, ex.Message, e);
            }
        }
    }
    catch (Exception) when (ct.IsCancellationRequested)
    {
        // The consumer is shutting down (or "crashing"): whatever it held is left unacknowledged.
    }
}, CancellationToken.None);

async Task RecreateGroupAsync(string group, string strategy, int maxRetryCount)
{
    await DeleteGroupAsync(group);
    // Start at the end: these consumers only want events written from now on. resolveLinkTos,
    // because $ce-cart holds links: the consumers want the cart events they point to.
    var settings = new PersistentSubscriptionSettings(
        resolveLinkTos: true,
        startFrom: StreamPosition.End,
        maxRetryCount: maxRetryCount,
        messageTimeout: TimeSpan.FromSeconds(30),
        consumerStrategyName: strategy);
    await persistent.CreateToStreamAsync(Source, group, settings);
}

async Task DeleteGroupAsync(string group)
{
    try { await persistent.DeleteToStreamAsync(Source, group); }
    catch (PersistentSubscriptionNotFoundException) { }
}

async Task<int> CountAsync(string stream)
{
    var result = kurrent.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start);
    if (await result.ReadState == ReadState.StreamNotFound) return 0;
    var n = 0;
    await foreach (var _ in result) n++;
    return n;
}

static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null)
{
    var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
    while (!condition())
    {
        if (DateTime.UtcNow > deadline) throw new TimeoutException("Gave up waiting.");
        await Task.Delay(50);
    }
}

// Give new consumers a moment to join the group before events flow.
static Task WaitForConfirmationAsync() => Task.Delay(1000);

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");

sealed record GroupRun(List<(string Consumer, string Stream, ulong Revision)> Log, int Expected)
{
    public void Print()
    {
        var byConsumer = Log.GroupBy(l => l.Consumer).OrderBy(g => g.Key).Select(g => $"{g.Key} {g.Count()}");
        var carts = Log.GroupBy(l => l.Stream).ToList();
        var split = carts.Count(c => c.Select(l => l.Consumer).Distinct().Count() > 1);
        // Out of order: within a cart, an event finished before one with a lower revision.
        var outOfOrder = carts.Count(c => c.Select(l => l.Revision).Zip(c.Select(l => l.Revision).Skip(1)).Any(p => p.Second < p.First));
        Console.WriteLine($"  {Log.Count} of {Expected} events handled: {string.Join(", ", byConsumer)}");
        Console.WriteLine($"  Carts whose events went to more than one consumer: {split} of {carts.Count}");
        Console.WriteLine($"  Carts whose events finished out of order:          {outOfOrder} of {carts.Count}");
    }
}
