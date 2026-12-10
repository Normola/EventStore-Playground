#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 09: subscriptions that survive failures, and events out of order
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/09-resilient-subscriptions.cs
//
// A projection runs for months. In that time a database will blip, a deploy will
// ship a bug, and the event store will restart. ProjectionRunner handles each
// one differently:
//
//   failure                          what the runner does
//   ─────────────────────────────    ──────────────────────────────────────────
//   transient (timeout, deadlock)    retry the event with exponential backoff
//   permanent (a bug, bad data)      park it in parked_event, carry on, replay later
//   subscription lost                resubscribe from the checkpoint with backoff
//
// Then a different problem: events arriving out of order. KurrentDB never does
// that within a stream, but queues and competing consumers can.
//
// Covered:
//   1. Transient failures: retried, nothing lost
//   2. Poison events: parked, then replayed after the "fix"
//   3. KurrentDB restarts under a running projection
//   4. Out-of-order delivery: how a version check gets it wrong, and a fix
// ─────────────────────────────────────────────────────────────────────────────

using System.Diagnostics;
using KurrentDB.Client;
using Npgsql;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;
using ShoppingCart.Infrastructure.Demo;
using ShoppingCart.Infrastructure.Projections;

await using var kurrent = Playground.CreateKurrentDbClient();
await using var db = NpgsqlDataSource.Create(Playground.PostgresConnectionString);
var store = new CartEventStore(kurrent);
var handler = new CartCommandHandler(store);

var counts = new EventTypeCountsProjection();
var runner = new ProjectionRunner(kurrent, db, counts)
{
    // Short delays so the lesson doesn't drag; production values would be larger.
    Retry = new RetryPolicy(MaxAttempts: 4, BaseDelay: TimeSpan.FromMilliseconds(20), MaxDelay: TimeSpan.FromSeconds(2)),
    IsTransient = ex => ex is SimulatedTransientException || ProjectionRunner.DefaultIsTransient(ex),
    OnWarning = msg => Console.WriteLine($"    ! {msg}"),
};
await runner.EnsureSchemaAsync();
await runner.ResetAsync();

// ── 1. Transient failures ───────────────────────────────────────────────────
Section("1. Transient failures are retried");

// Every 400th event fails twice (think: a deadlock, or a brief network drop) before succeeding.
counts.Fault = (_, ctx, attempt) =>
    ctx.SourcePosition % 400 == 0 && attempt <= 2 ? new SimulatedTransientException("connection reset") : null;

var stop = new CancellationTokenSource();
var run = runner.StartAsync(stop.Token);
await runner.CaughtUp.WaitAsync(TimeSpan.FromSeconds(120));
await runner.WaitUntilIdleAsync(TimeSpan.FromSeconds(120));

var expected = await CountKnownEventsAsync();
var projected = await TotalCountedAsync();
Console.WriteLine($"\n  Replayed all of $ce-cart: {runner.EventsProcessed} events, {runner.Retries} retries, {runner.ParkedCount} parked.");
Console.WriteLine($"  Events counted: {projected}; cart events in the store: {expected}. {(projected == expected ? "Nothing lost." : "MISMATCH")}");

// ── 2. Poison events ────────────────────────────────────────────────────────
Section("2. Poison events are parked, not allowed to stop everything");

// A deploy ships a bug: the projection crashes on any product whose SKU has a dash.
// And a dependency starts failing for good on discounts above 15%.
counts.Fault = (e, _, _) => e switch
{
    ItemAdded { Sku: var sku } when sku.Contains('-') => new InvalidOperationException($"Can't parse SKU '{sku}'"),
    DiscountApplied { Percent: > 15 } => new SimulatedTransientException("pricing service unavailable"),
    _ => null,
};

var poisonCart = Guid.NewGuid();
await handler.HandleAsync(new OpenCart(poisonCart, Guid.NewGuid()));
await handler.HandleAsync(new AddItem(poisonCart, "MUG-XL", "Coffee mug, extra large", 11.00m, 1));
await handler.HandleAsync(new ApplyDiscount(poisonCart, "XMAS20", 20));
await handler.HandleAsync(new AddItem(poisonCart, "BEANS", "Coffee beans 1kg", 24.00m, 1));
await runner.WaitUntilIdleAsync();

var parked = await new ParkedEventStore(db).ListAsync(counts.Name);
Console.WriteLine($"\n  parked_event now holds {parked.Count}:");
foreach (var p in parked)
    Console.WriteLine($"    {p.EventType,-16} {p.StreamId}@{p.StreamRevision}  attempts {p.Attempts}  {p.Error}");
Console.WriteLine("  The projection carried on: the ItemAdded(BEANS) after them was counted.");

Console.WriteLine("\n  The bug is fixed and redeployed. Replaying the parked events:");
counts.Fault = null;
var (replayed, stillFailing) = await runner.ReplayParkedAsync();
Console.WriteLine($"    replayed {replayed}, still failing {stillFailing}, parked_event now holds {(await new ParkedEventStore(db).ListAsync(counts.Name)).Count}");
Console.WriteLine($"    Events counted: {await TotalCountedAsync()}; cart events in the store: {await CountKnownEventsAsync()}.");
Console.WriteLine("""

  Replay applies a parked event after the later events of its stream. That's fine
  for counters like these, but not for read models that need strict order: rebuild
  those instead (lesson 05). Either way, alert on parked events: each one is a hole
  in the read model until someone deals with it.
""");

// ── 3. KurrentDB restarts ───────────────────────────────────────────────────
Section("3. KurrentDB restarts under a running projection");

if (!await TryRunAsync("wslc", "restart cart-kurrentdb"))
{
    Console.WriteLine("  (Skipped: couldn't restart the cart-kurrentdb container with wslc.)");
}
else
{
    Console.WriteLine("  Ran: wslc restart cart-kurrentdb");
    var sw = Stopwatch.StartNew();
    var back = await WaitForKurrentAsync(TimeSpan.FromSeconds(60));
    Console.WriteLine($"  KurrentDB {(back ? $"is back after {sw.Elapsed.TotalSeconds:0.0} s" : "did not come back within 60 s")}.");

    var after = await new ShoppingSimulator(handler, seed: 99).RunAsync(3);
    await runner.WaitUntilIdleAsync(TimeSpan.FromSeconds(60));
    Console.WriteLine($"  Wrote 3 carts after the restart. Subscription restarts so far: {runner.Restarts}.");
    Console.WriteLine($"  Events counted: {await TotalCountedAsync()}; cart events in the store: {await CountKnownEventsAsync()}.");
    Console.WriteLine("  The runner resubscribed from its checkpoint: no event was skipped or counted twice.");
}

stop.Cancel();
await run;

// ── 4. Out-of-order delivery ────────────────────────────────────────────────
Section("4. Events out of order");

Console.WriteLine("""
  KurrentDB delivers each stream's events in order, so ProjectionRunner never sees
  this. A message queue with several partitions, or competing consumers, can. We
  simulate such a transport: one cart's events, delivered in a different order.

""");

var cartId = Guid.NewGuid();
foreach (var c in new ICartCommand[]
{
    new OpenCart(cartId, Guid.NewGuid()),
    new AddItem(cartId, "MUG", "Coffee mug", 8.50m, 1),
    new AddItem(cartId, "BEANS", "Coffee beans 1kg", 24.00m, 1),
    new ChangeQuantity(cartId, "MUG", 3),
    new RemoveItem(cartId, "BEANS"),
    new ApplyDiscount(cartId, "WELCOME10", 10),
})
    await handler.HandleAsync(c);

var history = await store.ReadAsync(cartId);
var events = history.Events.Select((e, i) => (Revision: (ulong)i, Event: e)).ToList();
var truth = CartDecider.Fold(history.Events);
Console.WriteLine($"  The stream, in order:  {string.Join("  ", events.Select(x => $"#{x.Revision} {x.Event.GetType().Name}"))}");
Console.WriteLine($"  Correct read model:    {Describe(truth)}\n");

int[] swapped = [0, 1, 2, 4, 3, 5];
Console.WriteLine($"  Delivered as:          {string.Join(" ", swapped.Select(i => $"#{i}"))}   (#3 and #4 swapped)");
Console.WriteLine($"    version check:       {Describe(NaiveConsumer.Run(swapped.Select(i => events[i])))}   ← #3 skipped as 'already seen'");
var ordered = new GapAwareConsumer(store);
foreach (var i in swapped) await ordered.ReceiveAsync(cartId, events[i].Revision, events[i].Event);
Console.WriteLine($"    gap-aware:           {Describe(ordered.State)}   (held #4 until #3 arrived)");

int[] dropped = [0, 1, 2, 4, 5];
Console.WriteLine($"\n  Delivered as:          {string.Join(" ", dropped.Select(i => $"#{i}"))}   (#3 lost)");
var gapAware = new GapAwareConsumer(store);
foreach (var i in dropped) await gapAware.ReceiveAsync(cartId, events[i].Revision, events[i].Event);
Console.WriteLine($"    gap-aware, waiting:  {Describe(gapAware.State)}   (holding #4 and #5; #3 hasn't come)");
await gapAware.FillGapsAsync();
Console.WriteLine($"    after the timeout:   {Describe(gapAware.State)}   (re-read #3 onwards from KurrentDB)");

Console.WriteLine($"""

  "revision <= version, skip it" handles duplicates, but treats a late event as a
  duplicate. A consumer that can see disorder must expect exactly version + 1:
  hold anything later, and if the gap doesn't fill in time, re-read the stream from
  the event store, which is always the source of truth.

  CartSummaryProjection keeps the simple check on purpose: it reads $ce-cart, which
  is ordered, and it never sees events of unknown types, which would look like gaps.

{Playground.AdminerHint("parked_event", "event_type_count", "subscription_checkpoint")}
    (parked_event is empty after the replay above. To see rows in it, comment out the
    replay in section 2 and run again.)

Next: dotnet run lessons/10-slos-and-observability.cs
""");

// ── helpers ─────────────────────────────────────────────────────────────────

async Task<long> TotalCountedAsync()
{
    await using var conn = await db.OpenConnectionAsync();
    return await conn.ScalarAsync<long>(null, "SELECT COALESCE(SUM(events), 0) FROM event_type_count");
}

async Task<long> CountKnownEventsAsync()
{
    long n = 0;
    await foreach (var e in kurrent.ReadStreamAsync(Direction.Forwards, "$ce-cart", StreamPosition.Start, resolveLinkTos: true))
        if (e.Event is { } r && CartEventSerializer.Deserialize(r.EventType, r.Data.Span) is not null) n++;
    return n;
}

static async Task<bool> TryRunAsync(string file, string args)
{
    try
    {
        using var p = Process.Start(new ProcessStartInfo(file, args) { RedirectStandardOutput = true, RedirectStandardError = true })!;
        await p.WaitForExitAsync();
        return p.ExitCode == 0;
    }
    catch (Exception) { return false; }
}

async Task<bool> WaitForKurrentAsync(TimeSpan timeout)
{
    using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
    var deadline = DateTime.UtcNow + timeout;
    while (DateTime.UtcNow < deadline)
    {
        try { if ((await http.GetAsync($"{Playground.KurrentDbUiUrl}/health/live")).IsSuccessStatusCode) return true; }
        catch (Exception) { }
        await Task.Delay(500);
    }
    return false;
}

static string Describe(Cart c) =>
    (c.Lines.IsEmpty ? "no items" : string.Join(", ", c.Lines.Values.Select(l => $"{l.Quantity}×{l.Sku}"))) +
    (c.Discount is null ? "" : $", -{c.Discount.Percent}%") + $", total {c.Total:0.00}";

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");

sealed class SimulatedTransientException(string message) : Exception(message);

/// <summary>Counts events by type, with a hook for injecting failures.</summary>
sealed class EventTypeCountsProjection : IProjection
{
    private readonly Dictionary<ulong, int> _attempts = new();

    /// <summary>Given the event, its context and the attempt number, returns an exception to throw (or null).</summary>
    public Func<ICartEvent, EventContext, int, Exception?>? Fault { get; set; }

    public string Name => "event_type_count";
    public string Schema => "CREATE TABLE IF NOT EXISTS event_type_count (event_type text PRIMARY KEY, events bigint NOT NULL);";
    public string ResetSql => "TRUNCATE event_type_count;";

    public async Task ApplyAsync(ICartEvent e, EventContext ctx, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        var attempt = _attempts[ctx.SourcePosition] = _attempts.GetValueOrDefault(ctx.SourcePosition) + 1;
        if (Fault?.Invoke(e, ctx, attempt) is { } failure)
            throw failure;

        await conn.ExecAsync(tx, """
            INSERT INTO event_type_count (event_type, events) VALUES (@type, 1)
            ON CONFLICT (event_type) DO UPDATE SET events = event_type_count.events + 1
            """, ct, ("type", e.GetType().Name));
    }
}

/// <summary>The cart_summary approach: skip anything at or below the version already applied.</summary>
static class NaiveConsumer
{
    public static Cart Run(IEnumerable<(ulong Revision, ICartEvent Event)> delivered)
    {
        var state = Cart.Empty;
        long version = -1;
        foreach (var (revision, e) in delivered)
        {
            if ((long)revision <= version) continue; // "Already seen" — or just late.
            state = CartDecider.Evolve(state, e);
            version = (long)revision;
        }
        return state;
    }
}

/// <summary>Applies only version + 1; holds later events; re-reads from the store when a gap won't fill.</summary>
sealed class GapAwareConsumer(CartEventStore store)
{
    private readonly SortedDictionary<ulong, ICartEvent> _waiting = new();
    private long _version = -1;
    private Guid _cartId;

    public Cart State { get; private set; } = Cart.Empty;

    public Task ReceiveAsync(Guid cartId, ulong revision, ICartEvent e)
    {
        _cartId = cartId;
        if ((long)revision <= _version) return Task.CompletedTask; // A true duplicate.
        _waiting[revision] = e;
        while (_waiting.Remove((ulong)(_version + 1), out var next))
        {
            State = CartDecider.Evolve(State, next);
            _version++;
        }
        return Task.CompletedTask;
    }

    /// <summary>Called when held events have waited too long: fetch what's missing from the source of truth.</summary>
    public async Task FillGapsAsync()
    {
        if (_waiting.Count == 0) return;
        var history = await store.ReadAsync(_cartId);
        for (var r = _version + 1; r < history.Events.Count; r++)
            await ReceiveAsync(_cartId, (ulong)r, history.Events[(int)r]);
    }
}
