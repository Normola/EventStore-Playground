#:project ../src/ShoppingCart.Domain/ShoppingCart.Domain.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 01: an event store in 40 lines
//
//   dotnet run lessons/01-in-memory-event-store.cs
//
// No database yet. The whole idea of event sourcing fits in memory:
//   1. Instead of saving the cart's current state, we append the facts (events)
//      that happened to it, to a stream named after the cart.
//   2. Current state = replaying (folding) those events from the start.
//   3. Commands are checked against that state by a pure "decide" function.
//   4. Appends say which version they expect, so concurrent writers can't
//      silently overwrite each other (optimistic concurrency).
// ─────────────────────────────────────────────────────────────────────────────

using ShoppingCart.Domain;

var store = new InMemoryEventStore();
var cartId = Guid.NewGuid();
var stream = $"cart-{cartId:N}";
var now = DateTimeOffset.UtcNow;

// ── 1. Append events ────────────────────────────────────────────────────────
Section("1. Append facts to a stream");

store.Append(stream, expectedVersion: -1, [   // -1 = "the stream must not exist yet"
    new CartOpened(cartId, CustomerId: Guid.NewGuid(), now),
    new ItemAdded(cartId, "MUG", "Coffee mug", 8.50m, 1),
    new ItemAdded(cartId, "BEANS", "Coffee beans 1kg", 24.00m, 1),
]);
store.Append(stream, expectedVersion: 2, [new ItemQuantityChanged(cartId, "MUG", 3)]);

foreach (var (e, version) in store.Read(stream).Select((e, i) => (e, i)))
    Console.WriteLine($"  v{version}  {e}");

// ── 2. Fold events into state ───────────────────────────────────────────────
Section("2. Current state = fold(events)");

var state = CartDecider.Initial;
foreach (var e in store.Read(stream))
{
    state = CartDecider.Evolve(state, e);
    Console.WriteLine($"  after {e.GetType().Name,-20} → {Describe(state)}");
}

// Time travel comes for free: fold only part of the history.
var earlier = CartDecider.Fold(store.Read(stream).Take(2));
Console.WriteLine($"\n  The cart as it was at v1: {Describe(earlier)}");

// ── 3. Commands go through decide() ─────────────────────────────────────────
Section("3. Commands are decided against current state");

Handle(new ApplyDiscount(cartId, "WELCOME10", 10));
Handle(new ApplyDiscount(cartId, "XMAS20", 20));    // rejected: only one discount
Handle(new AddItem(cartId, "MUG", "Coffee mug", 8.50m, 9)); // rejected: 3 + 9 > 10
Handle(new Checkout(cartId));
Handle(new RemoveItem(cartId, "BEANS"));             // rejected: already checked out

Console.WriteLine($"\n  Final state: {Describe(CartDecider.Fold(store.Read(stream)))}");

// ── 4. Optimistic concurrency ───────────────────────────────────────────────
Section("4. Two writers, one version: the second append is refused");

var cart2 = Guid.NewGuid();
var stream2 = $"cart-{cart2:N}";
store.Append(stream2, -1, [new CartOpened(cart2, Guid.NewGuid(), now), new ItemAdded(cart2, "MUG", "Coffee mug", 8.50m, 1)]);

// Alice and Bob both read the cart at the same version...
var aliceVersion = store.Version(stream2);
var bobVersion = store.Version(stream2);
Console.WriteLine($"  Alice and Bob both read {stream2} at v{aliceVersion}");

// ...Alice writes first, and succeeds.
store.Append(stream2, aliceVersion, [new ItemAdded(cart2, "BEANS", "Coffee beans 1kg", 24.00m, 1)]);
Console.WriteLine($"  Alice appends ItemAdded(BEANS) expecting v{aliceVersion}: ok, stream is now v{store.Version(stream2)}");

// Bob's decision was based on a version that no longer exists.
try
{
    store.Append(stream2, bobVersion, [new CartCheckedOut(cart2, 8.50m, now)]);
}
catch (ConcurrencyException ex)
{
    Console.WriteLine($"  Bob appends CartCheckedOut expecting v{bobVersion}: REFUSED ({ex.Message})");
    Console.WriteLine("  Without this check Bob would have checked out a total that ignores Alice's beans.");
    Console.WriteLine("  The fix is to re-read, re-decide, and try again (lesson 03 does this against KurrentDB).");
}

Console.WriteLine("\nNext: dotnet run lessons/02-append-and-read-kurrentdb.cs");

// ── helpers ─────────────────────────────────────────────────────────────────

void Handle(ICartCommand command)
{
    var version = store.Version(stream);
    var current = CartDecider.Fold(store.Read(stream));
    try
    {
        var events = CartDecider.Decide(command, current, DateTimeOffset.UtcNow);
        store.Append(stream, version, events);
        Console.WriteLine($"  {command.GetType().Name,-15} ✓ {string.Join(", ", events.Select(e => e.GetType().Name))}");
    }
    catch (CartRuleViolation ex)
    {
        Console.WriteLine($"  {command.GetType().Name,-15} ✗ {ex.Message}");
    }
}

static string Describe(Cart c) =>
    $"{c.Status}, " +
    (c.Lines.IsEmpty ? "no items" : string.Join(", ", c.Lines.Values.Select(l => $"{l.Quantity}×{l.Sku}"))) +
    (c.Discount is null ? "" : $", -{c.Discount.Percent}%") +
    $", total {c.Total:0.00}";

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");

/// <summary>The whole event store: append-only lists of events, keyed by stream name.</summary>
sealed class InMemoryEventStore
{
    private readonly Dictionary<string, List<ICartEvent>> _streams = new();

    public IReadOnlyList<ICartEvent> Read(string stream) =>
        _streams.TryGetValue(stream, out var events) ? events : [];

    /// <summary>Zero-based version of the last event, or -1 if the stream doesn't exist.</summary>
    public int Version(string stream) => Read(stream).Count - 1;

    public void Append(string stream, int expectedVersion, IEnumerable<ICartEvent> events)
    {
        var actual = Version(stream);
        if (actual != expectedVersion)
            throw new ConcurrencyException($"expected v{expectedVersion}, but the stream is at v{actual}");

        if (!_streams.TryGetValue(stream, out var list))
            _streams[stream] = list = [];
        list.AddRange(events);
    }
}

sealed class ConcurrencyException(string message) : Exception(message);
