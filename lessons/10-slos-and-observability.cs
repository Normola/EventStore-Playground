#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 10: SLOs, measured
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/10-slos-and-observability.cs
//
// "Is the system healthy?" needs numbers users would care about, a target for
// each, and a way to measure them:
//
//   SLI  (indicator)  what you measure, e.g. "fraction of commands under 100 ms"
//   SLO  (objective)  the target for it, e.g. "99% over 30 days"
//   error budget      what the target allows to go wrong: 1% of commands may be slow
//
// The code is instrumented with System.Diagnostics.Metrics (src/.../Telemetry.cs):
//   cart.command.duration  per command, tagged with its outcome
//   projection.lag         write → read-model time per event (freshness)
//   projection.retries / .parked / .restarts
// This lesson listens to those with a MeterListener; a service would export them
// with OpenTelemetry instead (see the end).
//
// Covered:
//   1. The SLOs
//   2. Normal load: 8 shoppers in parallel
//   3. A bad day: a slow projection and a hot cart
//   4. Error budgets and burn rate
// ─────────────────────────────────────────────────────────────────────────────

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Npgsql;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;
using ShoppingCart.Infrastructure.Demo;
using ShoppingCart.Infrastructure.Projections;

await using var kurrent = Playground.CreateKurrentDbClient();
await using var db = NpgsqlDataSource.Create(Playground.PostgresConnectionString);
var store = new CartEventStore(kurrent);
var handler = new CartCommandHandler(store);
using var metrics = new MetricsRecorder();

// ── 1. SLOs ─────────────────────────────────────────────────────────────────
Section("1. The SLOs");

Slo[] slos =
[
    new("Command latency",   "commands answered within 100 ms",         0.99,
        m => Fraction(m.Values("cart.command.duration"), v => v <= 100)),
    new("Command success",   "user actions that don't fail",            0.999,
        m => m.Actions == 0 ? 1 : 1 - (double)m.FailedActions / m.Actions),
    new("Read-model freshness", "events in cart_summary within 1 s",    0.99,
        m => Fraction(m.Values("projection.lag", "projection", "cart_summary"), v => v <= 1000)),
];
Console.WriteLine($"  {"SLO",-22} {"SLI: fraction of...",-42} target");
foreach (var s in slos) Console.WriteLine($"  {s.Name,-22} {s.Indicator,-42} {s.Target:P1}");
Console.WriteLine("""

  Business-rule rejections ("cart is checked out") count as successes: the system
  answered correctly. A user action fails if it errors, or still conflicts after
  its retries.
""");

// Projections run throughout, starting caught up so lag measures new events only.
var stop = new CancellationTokenSource();
var runners = new List<(ProjectionRunner Runner, Task Task)>();
async Task StartProjectionsAsync(IProjection summary)
{
    foreach (var p in new[] { summary, new ProductActivityProjection() })
    {
        var r = new ProjectionRunner(kurrent, db, p);
        await r.EnsureSchemaAsync();
        runners.Add((r, r.StartAsync(stop.Token)));
        await r.CaughtUp.WaitAsync(TimeSpan.FromSeconds(120));
    }
    foreach (var (r, _) in runners) await r.WaitUntilIdleAsync(TimeSpan.FromSeconds(120));
}
async Task StopProjectionsAsync()
{
    stop.Cancel();
    await Task.WhenAll(runners.Select(r => r.Task));
    runners.Clear();
    stop = new CancellationTokenSource();
}

// ── 2. Normal load ──────────────────────────────────────────────────────────
Section("2. Normal load: 8 shoppers, 15 carts each");

await StartProjectionsAsync(new CartSummaryProjection());

// Warm up first (JIT compilation, connection pools), as a service would be before taking
// traffic. Otherwise the first few commands of the run dominate the p99.
await Task.WhenAll(Enumerable.Range(0, 8).Select(w => new ShoppingSimulator(handler, seed: 500 + w).RunAsync(2)));
foreach (var (r, _) in runners) await r.WaitUntilIdleAsync(TimeSpan.FromSeconds(120));
metrics.Reset();

var sw = Stopwatch.StartNew();
await Task.WhenAll(Enumerable.Range(0, 8).Select(worker => Task.Run(async () =>
{
    var sim = new ShoppingSimulator(handler, seed: 1000 + worker);
    for (var i = 0; i < 15; i++)
    {
        await metrics.TrackActionAsync(() => sim.RunAsync(1));
        await Task.Delay(Random.Shared.Next(50, 150)); // Think time: real shoppers pause.
    }
})));
var loadTime = sw.Elapsed;
foreach (var (r, _) in runners) await r.WaitUntilIdleAsync(TimeSpan.FromSeconds(120));
var normal = metrics.Snapshot();
Report(normal, loadTime);

// ── 3. A bad day ────────────────────────────────────────────────────────────
Section("3. A bad day: a slow projection and a hot cart");

Console.WriteLine("""
  Two things go wrong at once:
  • a deploy makes cart_summary 15 ms slower per event (say, a missing index)
  • a flash sale: 8 shoppers all hammer the same shared cart
""");

await StopProjectionsAsync();
await StartProjectionsAsync(new SlowProjection(new CartSummaryProjection(), TimeSpan.FromMilliseconds(15)));
metrics.Reset();

var hotCart = Guid.NewGuid();
await handler.HandleAsync(new OpenCart(hotCart, Guid.NewGuid()));
sw.Restart();
await Task.WhenAll(
    // Normal shoppers keep coming, producing events for the slow projection.
    Task.WhenAll(Enumerable.Range(0, 4).Select(worker => Task.Run(async () =>
    {
        var sim = new ShoppingSimulator(handler, seed: 2000 + worker);
        for (var i = 0; i < 15; i++)
        {
            await metrics.TrackActionAsync(() => sim.RunAsync(1));
            await Task.Delay(Random.Shared.Next(50, 150));
        }
    }))),
    // The hot cart: every shopper changes the same cart, so appends keep conflicting.
    Task.WhenAll(Enumerable.Range(0, 8).Select(worker => Task.Run(async () =>
    {
        var random = new Random(3000 + worker);
        for (var i = 0; i < 25; i++)
        {
            var p = Catalog.Products[random.Next(Catalog.Products.Count)];
            ICartCommand command = random.NextDouble() < 0.5
                ? new AddItem(hotCart, p.Sku, p.Name, p.Price, 1)
                : new ChangeQuantity(hotCart, p.Sku, random.Next(1, 10));
            await metrics.TrackActionAsync(async () =>
            {
                try { await handler.HandleWithRetryAsync(command, Guid.NewGuid(), maxAttempts: 5); }
                catch (CartRuleViolation) { } // A correct answer, not a failure.
            });
        }
    }))));
loadTime = sw.Elapsed;
foreach (var (r, _) in runners) await r.WaitUntilIdleAsync(TimeSpan.FromSeconds(300));
var bad = metrics.Snapshot();
Report(bad, loadTime);
Console.WriteLine("""

  Note which SLOs caught it. Each command attempt was still fast: a conflict is a
  quick "no". A latency dashboard would have looked fine all day. Users saw their
  changes fail (success SLO) and stale pages (freshness SLO): measure what users
  experience, not just what's easy to measure.
""");

await StopProjectionsAsync();
await StartProjectionsAsync(new CartSummaryProjection()); // Back to normal, and caught up.
await StopProjectionsAsync();

// ── 4. Error budgets ────────────────────────────────────────────────────────
Section("4. Error budgets and burn rate");

Console.WriteLine($"  {"SLO",-22} {"normal: SLI",12} {"budget used",12}   {"bad day: SLI",12} {"budget used",12}  {"30-day budget gone in"}");
foreach (var s in slos)
{
    var (n, b) = (s.Measure(normal), s.Measure(bad));
    Console.WriteLine($"  {s.Name,-22} {n,12:P2} {BudgetUsed(s, n),12:P0}   {b,12:P2} {BudgetUsed(s, b),12:P0}   {GoneIn(BudgetUsed(s, b))}");
}
Console.WriteLine($"""

  The error budget is what the SLO allows to go wrong: 99% means 1% of events may
  be stale. "Budget used" is the observed bad fraction divided by that allowance;
  over 100% means the SLO is breached for that period.

  Burn rate is how fast the budget is going: 1× uses it up exactly over the SLO
  window (say 30 days); 10× would use it up in 3 days. Alerting on burn rate over
  two windows (e.g. 14× over both 1 hour and 5 minutes: page someone; 1× over
  3 days: open a ticket) catches real incidents fast without paging for blips.

  To export these metrics from a real service, add the OpenTelemetry packages and:

    builder.Services.AddOpenTelemetry()
        .WithMetrics(m => m.AddMeter(Telemetry.MeterName).AddOtlpExporter());

  Then build the SLIs as queries in Prometheus/Grafana or your vendor's SLO feature.
  For alerts that need no SLI maths, also watch: projection.parked > 0, and
  projection.restarts climbing.

{Playground.AdminerHint("cart_summary")}

Next: dotnet run lessons/11-snapshots.cs
""");

// ── helpers ─────────────────────────────────────────────────────────────────

void Report(Snapshot m, TimeSpan duration)
{
    var latency = m.Values("cart.command.duration").ToArray();
    var lag = m.Values("projection.lag", "projection", "cart_summary").ToArray();
    Console.WriteLine($"\n  {m.Actions} user actions in {duration.TotalSeconds:0.0} s, {latency.Length} command attempts, {lag.Length} events projected into cart_summary");
    Console.WriteLine($"  Command latency      p50 {P(latency, 50),6:0.0} ms   p95 {P(latency, 95),6:0.0} ms   p99 {P(latency, 99),6:0.0} ms");
    Console.WriteLine($"  Freshness            p50 {P(lag, 50),6:0} ms   p95 {P(lag, 95),6:0} ms   p99 {P(lag, 99),6:0} ms   max {(lag.Length == 0 ? 0 : lag.Max()),6:0} ms");
    Console.WriteLine($"  Attempt outcomes     {string.Join(", ", m.Outcomes.OrderByDescending(o => o.Value).Select(o => $"{o.Key} {o.Value}"))}");
    Console.WriteLine($"  Failed user actions  {m.FailedActions}");
    Console.WriteLine();
    foreach (var s in slos)
    {
        var sli = s.Measure(m);
        Console.WriteLine($"  {(sli >= s.Target ? "  met   " : "BREACHED")}  {s.Name,-22} {sli,8:P2}  (target {s.Target:P1})");
    }
}

static double Fraction(IEnumerable<double> values, Func<double, bool> good)
{
    var all = values.ToArray();
    return all.Length == 0 ? 1 : (double)all.Count(good) / all.Length;
}

static double P(double[] values, double percentile)
{
    if (values.Length == 0) return 0;
    var sorted = values.Order().ToArray();
    return sorted[(int)Math.Clamp(Math.Ceiling(percentile / 100 * sorted.Length) - 1, 0, sorted.Length - 1)];
}

static double BudgetUsed(Slo s, double sli) => (1 - sli) / (1 - s.Target);

// Burn rate = budget used per unit of time, relative to the SLO window. For a sample like this
// one, it is the bad fraction divided by the allowed fraction: the same number as budget used.
static string GoneIn(double burnRate)
{
    if (burnRate <= 0) return "never";
    var hours = 30 * 24 / burnRate;
    return hours >= 48 ? $"{hours / 24:0} days ({burnRate:0.0}× burn)" : hours >= 1 ? $"{hours:0.0} hours ({burnRate:0}× burn)" : $"{hours * 60:0} minutes ({burnRate:0}× burn)";
}

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");

record Slo(string Name, string Indicator, double Target, Func<Snapshot, double> Measure);

record Snapshot(IReadOnlyList<(string Name, double Value, IReadOnlyDictionary<string, string?> Tags)> Measurements, int Actions, int FailedActions)
{
    public IEnumerable<double> Values(string name, string? tag = null, string? value = null) =>
        Measurements.Where(m => m.Name == name && (tag is null || m.Tags.GetValueOrDefault(tag) == value)).Select(m => m.Value);

    public IReadOnlyDictionary<string, int> Outcomes =>
        Measurements.Where(m => m.Name == "cart.command.duration")
            .GroupBy(m => m.Tags.GetValueOrDefault("outcome") ?? "?").ToDictionary(g => g.Key, g => g.Count());
}

/// <summary>Collects every measurement from the ShoppingCart meter, as an OpenTelemetry exporter would.</summary>
sealed class MetricsRecorder : IDisposable
{
    private readonly MeterListener _listener = new();
    private ConcurrentQueue<(string, double, IReadOnlyDictionary<string, string?>)> _measurements = new();
    private int _actions, _failed;

    public MetricsRecorder()
    {
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == Telemetry.MeterName) listener.EnableMeasurementEvents(instrument);
        };
        _listener.SetMeasurementEventCallback<double>(OnMeasurement);
        _listener.SetMeasurementEventCallback<long>((i, v, t, s) => OnMeasurement(i, v, t, s));
        _listener.Start();
    }

    private void OnMeasurement(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
    {
        var dict = new Dictionary<string, string?>();
        foreach (var t in tags) dict[t.Key] = t.Value?.ToString();
        _measurements.Enqueue((instrument.Name, value, dict));
    }

    /// <summary>Runs one user action and records whether it ultimately failed.</summary>
    public async Task TrackActionAsync(Func<Task> action)
    {
        Interlocked.Increment(ref _actions);
        try { await action(); }
        catch (Exception) { Interlocked.Increment(ref _failed); }
    }

    public void Reset()
    {
        _measurements = new();
        _actions = 0;
        _failed = 0;
    }

    public Snapshot Snapshot() => new([.. _measurements], _actions, _failed);

    public void Dispose() => _listener.Dispose();
}

/// <summary>Wraps a projection and makes every event slower, like a missing index would.</summary>
sealed class SlowProjection(IProjection inner, TimeSpan delay) : IProjection
{
    public string Name => inner.Name;
    public string Schema => inner.Schema;
    public string ResetSql => inner.ResetSql;

    public async Task ApplyAsync(ICartEvent e, EventContext ctx, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        await Task.Delay(delay, ct);
        await inner.ApplyAsync(e, ctx, conn, tx, ct);
    }
}
