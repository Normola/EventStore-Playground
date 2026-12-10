#:sdk Microsoft.NET.Sdk.Web
#:project ../src/ShoppingCart.Infrastructure/ShoppingCart.Infrastructure.csproj
#:property PublishAot=false

// ─────────────────────────────────────────────────────────────────────────────
// Lesson 14: a minimal API on top of it all
//
//   ./infra/up.ps1                                   (once)
//   dotnet run lessons/14-minimal-api.cs             (runs a demo against itself, then exits)
//   dotnet run lessons/14-minimal-api.cs -- --serve  (keeps serving on http://localhost:5080)
//
// The same pieces as before, behind HTTP:
//
//   POST   /carts                          OpenCart              ┐
//   POST   /carts/{id}/items               AddItem               │ write side:
//   PUT    /carts/{id}/items/{sku}         ChangeQuantity        │ CartCommandHandler
//   DELETE /carts/{id}/items/{sku}         RemoveItem            │ → KurrentDB
//   POST   /carts/{id}/discount            ApplyDiscount         │
//   POST   /carts/{id}/checkout            Checkout              ┘
//   GET    /carts/{id}                     cart_summary          ← read side: PostgreSQL
//   GET    /carts/{id}/events              the stream itself     ← for debugging
//
// And how each earlier lesson's idea maps to HTTP:
//   ETag: "<revision>"      the stream revision a write produced (lesson 03)
//   If-Match: "<revision>"  only apply if nobody changed the cart since: else 412 (lesson 03)
//   Idempotency-Key: <any>  a retried request is applied once (lesson 08)
//   ?minVersion=<revision>  wait until the read model has caught up: read your writes (lesson 05)
// ─────────────────────────────────────────────────────────────────────────────

using System.Diagnostics;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using KurrentDB.Client;
using Npgsql;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;
using ShoppingCart.Infrastructure.Projections;

const string BaseUrl = "http://localhost:5080";
var serve = args.Contains("--serve");

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls(BaseUrl);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddProblemDetails();
builder.Services.AddSingleton(_ => Playground.CreateKurrentDbClient());
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(Playground.PostgresConnectionString));
builder.Services.AddSingleton(sp => new CartEventStore(sp.GetRequiredService<KurrentDBClient>()));
builder.Services.AddSingleton(sp => new CartCommandHandler(sp.GetRequiredService<CartEventStore>()));
builder.Services.AddSingleton(sp => new ProjectionRunner(
    sp.GetRequiredService<KurrentDBClient>(), sp.GetRequiredService<NpgsqlDataSource>(), new CartSummaryProjection()));
builder.Services.AddHostedService<CartSummaryProjectionService>();

var app = builder.Build();

// ── Write side ──────────────────────────────────────────────────────────────

app.MapPost("/carts", (OpenCartRequest? body, CartCommandHandler handler, HttpContext http) =>
{
    var cartId = Guid.NewGuid();
    return Send(handler, http, new OpenCart(cartId, body?.CustomerId ?? Guid.NewGuid()), created: $"/carts/{cartId:N}");
});

app.MapPost("/carts/{id:guid}/items", (Guid id, AddItemRequest body, CartCommandHandler handler, HttpContext http) =>
    Send(handler, http, new AddItem(id, body.Sku, body.Name, body.UnitPrice, body.Quantity)));

app.MapPut("/carts/{id:guid}/items/{sku}", (Guid id, string sku, ChangeQuantityRequest body, CartCommandHandler handler, HttpContext http) =>
    Send(handler, http, new ChangeQuantity(id, sku, body.Quantity)));

app.MapDelete("/carts/{id:guid}/items/{sku}", (Guid id, string sku, CartCommandHandler handler, HttpContext http) =>
    Send(handler, http, new RemoveItem(id, sku)));

app.MapPost("/carts/{id:guid}/discount", (Guid id, ApplyDiscountRequest body, CartCommandHandler handler, HttpContext http) =>
    Send(handler, http, new ApplyDiscount(id, body.Code, body.Percent)));

app.MapPost("/carts/{id:guid}/checkout", (Guid id, CartCommandHandler handler, HttpContext http) =>
    Send(handler, http, new Checkout(id)));

// ── Read side ───────────────────────────────────────────────────────────────

app.MapGet("/carts/{id:guid}", async (Guid id, long? minVersion, NpgsqlDataSource db, HttpContext http) =>
{
    // Read your writes: the client passes the revision its write returned, and we wait (briefly)
    // for the projection to reach it. Without it, a read straight after a write can be stale.
    var waited = Stopwatch.StartNew();
    var cart = await ReadCartAsync(db, id);
    while (minVersion is { } min && (cart is null || cart.Version < min) && waited.Elapsed < TimeSpan.FromSeconds(3))
    {
        await Task.Delay(20);
        cart = await ReadCartAsync(db, id);
    }
    if (cart is null)
        return Results.Problem(statusCode: 404, title: "No such cart (or the read model hasn't seen it yet).");
    http.Response.Headers.ETag = $"\"{cart.Version}\"";
    if (minVersion is { } m && cart.Version < m)
        http.Response.Headers["X-Read-Model-Stale"] = "true";
    return Results.Ok(cart);
});

app.MapGet("/carts/{id:guid}/events", async (Guid id, KurrentDBClient kurrent) =>
{
    var result = kurrent.ReadStreamAsync(Direction.Forwards, CartEventStore.StreamName(id), StreamPosition.Start);
    if (await result.ReadState == ReadState.StreamNotFound)
        return Results.Problem(statusCode: 404, title: "No such cart.");
    var events = new List<object>();
    await foreach (var e in result)
        events.Add(new
        {
            revision = e.Event.EventNumber.ToUInt64(),
            type = e.Event.EventType,
            created = e.Event.Created,
            data = JsonDocument.Parse(e.Event.Data).RootElement,
            metadata = e.Event.Metadata.IsEmpty ? (JsonElement?)null : JsonDocument.Parse(e.Event.Metadata).RootElement,
        });
    return Results.Ok(events);
});

await app.StartAsync();
Console.WriteLine($"  Cart API listening on {BaseUrl}");

// If other lessons wrote events since cart_summary last ran, the projection has a backlog to
// work through first. Until it has, reads lag far behind writes. A real service would report
// "not ready" from a health check until this point, so the load balancer sends it no traffic.
var projection = app.Services.GetRequiredService<ProjectionRunner>();
var sw = Stopwatch.StartNew();
Console.Write("  Waiting for cart_summary to catch up with $ce-cart...");
await projection.WaitUntilIdleAsync(TimeSpan.FromMinutes(5));
Console.WriteLine($" done in {sw.Elapsed.TotalSeconds:0.0} s ({projection.EventsProcessed:N0} events handled).");

if (serve)
{
    PrintCurlExamples();
    Console.WriteLine("\n  Press Ctrl+C to stop.");
    await app.WaitForShutdownAsync();
    return;
}

await RunDemoAsync();
await app.StopAsync();
return;

// ── The command pipeline ────────────────────────────────────────────────────

// One place that turns HTTP into a command and the outcome back into HTTP.
static async Task<IResult> Send(CartCommandHandler handler, HttpContext http, ICartCommand command, string? created = null)
{
    // Idempotency-Key can be any string; the command ID is derived from it, so the same key
    // always gives the same ID. Scope it by cart, so one key can't collide across carts.
    var key = http.Request.Headers["Idempotency-Key"].ToString();
    Guid? commandId = key.Length > 0 ? DeterministicId.Create(IdempotencyNamespace, $"{command.CartId:N}/{key}") : null;

    StreamState? expected = null;
    if (http.Request.Headers.IfMatch.ToString() is { Length: > 0 } ifMatch)
    {
        if (!ulong.TryParse(ifMatch.Trim('"', 'W', '/'), out var rev))
            return Results.Problem(statusCode: 400, title: "If-Match must be an ETag this API returned, e.g. \"3\".");
        expected = StreamState.StreamRevision(rev);
    }

    try
    {
        // With If-Match the client wants "only if unchanged", so a conflict goes back to it.
        // Without, the handler retries conflicts itself: it re-reads and re-checks the rules.
        var result = expected is not null
            ? await handler.HandleAsync(command, commandId, expected, http.RequestAborted)
            : await handler.HandleWithRetryAsync(command, commandId, ct: http.RequestAborted);

        if (result.Revision is { } r)
            http.Response.Headers.ETag = $"\"{r}\"";
        if (result.AlreadyProcessed)
            http.Response.Headers["Idempotent-Replayed"] = "true";

        var body = new CommandResponse(command.CartId, result.Revision, result.Events.Select(e => e.GetType().Name).ToList(), result.AlreadyProcessed);
        return created is not null && !result.AlreadyProcessed ? Results.Created(created, body) : Results.Ok(body);
    }
    catch (CartRuleViolation ex)
    {
        return Results.Problem(statusCode: 422, title: "Rejected by the cart's rules", detail: ex.Message);
    }
    catch (RevisionMismatchException ex)
    {
        return Results.Problem(statusCode: 412, title: "The cart changed since you last read it", detail: ex.Message);
    }
    catch (WrongExpectedVersionException)
    {
        return Results.Problem(statusCode: 409, title: "The cart changed while this request was handled. Try again.");
    }
}

static async Task<CartView?> ReadCartAsync(NpgsqlDataSource db, Guid id)
{
    await using var conn = await db.OpenConnectionAsync();
    var carts = await conn.QueryAsync("""
        SELECT status, item_count, subtotal, discount_code, total, version FROM cart_summary WHERE cart_id = @id
        """, r => (Status: r.GetString(0), Items: r.GetInt32(1), Subtotal: r.GetDecimal(2),
                  Discount: r.IsDBNull(3) ? null : r.GetString(3), Total: r.GetDecimal(4), Version: r.GetInt64(5)),
        default, ("id", id));
    if (carts.Count == 0)
        return null;
    var lines = await conn.QueryAsync("SELECT sku, name, unit_price, quantity FROM cart_line WHERE cart_id = @id ORDER BY sku",
        r => new LineView(r.GetString(0), r.GetString(1), r.GetDecimal(2), r.GetInt32(3)), default, ("id", id));
    var c = carts[0];
    return new CartView(id, c.Status, c.Items, c.Subtotal, c.Discount, c.Total, c.Version, lines);
}

// ── The demo: a client using the API ────────────────────────────────────────

async Task RunDemoAsync()
{
    using var http = new HttpClient { BaseAddress = new Uri(BaseUrl) };

    Section("1. Open a cart and add an item");
    var open = await Call(http, HttpMethod.Post, "/carts", new { });
    var location = open.Headers.Location!.ToString();
    await Call(http, HttpMethod.Post, $"{location}/items", new { sku = "MUG", name = "Coffee mug", unitPrice = 8.50m, quantity = 1 });

    Section("2. A retried request with an Idempotency-Key");
    var beans = new { sku = "BEANS", name = "Coffee beans 1kg", unitPrice = 18.00m, quantity = 1 };
    await Call(http, HttpMethod.Post, $"{location}/items", beans, ("Idempotency-Key", "add-beans-7f3a"));
    Console.WriteLine("  (the response \"got lost\", so the client sends exactly the same request again)");
    var retry = await Call(http, HttpMethod.Post, $"{location}/items", beans, ("Idempotency-Key", "add-beans-7f3a"));

    Section("3. Read your own write");
    var etag = retry.Headers.ETag!.Tag.Trim('"');
    await Call(http, HttpMethod.Get, $"{location}?minVersion={etag}");
    Console.WriteLine("  BEANS ×1, not ×2. minVersion made the GET wait until cart_summary had the write.");

    Section("4. Optimistic concurrency with If-Match");
    var current = await Call(http, HttpMethod.Get, $"{location}?minVersion={etag}", quiet: true);
    var seen = current.Headers.ETag!.Tag;
    Console.WriteLine($"  Two browser tabs both show the cart at ETag {seen}.");
    await Call(http, HttpMethod.Put, $"{location}/items/MUG", new { quantity = 2 }, ("If-Match", seen));
    await Call(http, HttpMethod.Put, $"{location}/items/MUG", new { quantity = 5 }, ("If-Match", seen));
    Console.WriteLine("  The second tab is told to reload instead of silently overwriting the first tab's change.");

    Section("5. Business rules as HTTP errors");
    await Call(http, HttpMethod.Put, $"{location}/items/MUG", new { quantity = 11 });
    await Call(http, HttpMethod.Post, $"{location}/discount", new { code = "HALF", percent = 50 });
    await Call(http, HttpMethod.Post, $"{location}/discount", new { code = "AGAIN", percent = 10 });

    Section("6. Check out, then look at the stream");
    var checkout = await Call(http, HttpMethod.Post, $"{location}/checkout");
    await Call(http, HttpMethod.Post, $"{location}/items", new { sku = "FILTERS", name = "Paper filters", unitPrice = 4.00m, quantity = 1 });
    await Call(http, HttpMethod.Get, $"{location}?minVersion={checkout.Headers.ETag!.Tag.Trim('"')}");
    var events = await Call(http, HttpMethod.Get, $"{location}/events", quiet: true);
    Console.WriteLine($"  GET {location}/events");
    foreach (var e in (await events.Content.ReadFromJsonAsync<JsonElement>()).EnumerateArray())
        Console.WriteLine($"    #{e.GetProperty("revision")} {e.GetProperty("type").GetString(),-20} {(e.GetProperty("metadata").ValueKind == JsonValueKind.Object ? e.GetProperty("metadata").GetRawText() : "")}");
    Console.WriteLine("""
      commandId is there only on the request that sent an Idempotency-Key. $traceId and
      $spanId were added by the KurrentDB client, because ASP.NET Core traced each request:
      with OpenTelemetry you can follow one HTTP request through to the events it wrote.
    """);
    Console.WriteLine($"  {Playground.StreamUrl($"cart-{location.Split('/')[^1]}")}");

    Console.WriteLine("""

      The API layer is thin: parse the request, build a command, map the outcome to a
      status code. The rules stay in CartDecider, which knows nothing about HTTP.
      Writes go to KurrentDB and reads come from PostgreSQL; ETags carry the stream
      revision between them.
    """);
    PrintCurlExamples();
    Console.WriteLine("\nThat's the end of the lessons.");
}

async Task<HttpResponseMessage> Call(HttpClient http, HttpMethod method, string path, object? body = null,
    (string Name, string Value)? header = null, bool quiet = false)
{
    using var request = new HttpRequestMessage(method, path);
    if (body is not null)
        request.Content = JsonContent.Create(body);
    if (header is { } h)
        request.Headers.TryAddWithoutValidation(h.Name, h.Value);
    var response = await http.SendAsync(request);
    if (quiet)
        return response;

    var text = await response.Content.ReadAsStringAsync();
    var shown = new StringBuilder($"  {method,-6} {path}");
    if (header is { } hh) shown.Append($"   {hh.Name}: {hh.Value}");
    Console.WriteLine(shown);
    var extras = new List<string>();
    if (response.Headers.ETag is { } tag) extras.Add($"ETag {tag.Tag}");
    if (response.Headers.Location is { } loc) extras.Add($"Location {loc}");
    if (response.Headers.Contains("Idempotent-Replayed")) extras.Add("Idempotent-Replayed: true");
    Console.WriteLine($"    → {(int)response.StatusCode} {response.ReasonPhrase}   {string.Join("   ", extras)}".TrimEnd());
    Console.WriteLine($"      {Summarize(text)}");
    return response;
}

static string Summarize(string json)
{
    if (string.IsNullOrWhiteSpace(json)) return "";
    using var doc = JsonDocument.Parse(json);
    var root = doc.RootElement;
    if (root.TryGetProperty("title", out var title)) // Problem details
        return $"{title.GetString()}{(root.TryGetProperty("detail", out var d) ? $": {d.GetString()}" : "")}";
    if (root.TryGetProperty("lines", out var lines))
        return $"{root.GetProperty("status").GetString()}, " +
               string.Join(", ", lines.EnumerateArray().Select(l => $"{l.GetProperty("sku").GetString()} ×{l.GetProperty("quantity")}")) +
               $", total {root.GetProperty("total")}, version {root.GetProperty("version")}";
    if (root.TryGetProperty("events", out var events))
        return $"events [{string.Join(", ", events.EnumerateArray().Select(e => e.GetString()))}]";
    return json.Length > 120 ? json[..120] + "…" : json;
}

static void PrintCurlExamples() => Console.WriteLine($"""

  Try it yourself (bash; in PowerShell use curl.exe and escape the inner quotes):
    curl -i -X POST {BaseUrl}/carts -H 'Content-Type: application/json' -d '{"{}"}'
    curl -i -X POST {BaseUrl}/carts/<id>/items -H 'Content-Type: application/json' \
         -H 'Idempotency-Key: my-key-1' -d '{"{"}"sku":"MUG","name":"Coffee mug","unitPrice":8.5,"quantity":1{"}"}'
    curl -i '{BaseUrl}/carts/<id>?minVersion=1'
    curl -i -X PUT {BaseUrl}/carts/<id>/items/MUG -H 'Content-Type: application/json' \
         -H 'If-Match: "1"' -d '{"{"}"quantity":3{"}"}'
    curl -s {BaseUrl}/carts/<id>/events
""");

static void Section(string title) => Console.WriteLine($"\n── {title} {new string('─', Math.Max(0, 70 - title.Length))}");

// ── Types ───────────────────────────────────────────────────────────────────

partial class Program
{
    /// <summary>Namespace for deriving command IDs from Idempotency-Key headers.</summary>
    static readonly Guid IdempotencyNamespace = new("3f1c2b7e-5d64-4a8e-9b0f-6c2d8e1a7b45");
}

record OpenCartRequest(Guid? CustomerId);
record AddItemRequest(string Sku, string Name, decimal UnitPrice, int Quantity);
record ChangeQuantityRequest(int Quantity);
record ApplyDiscountRequest(string Code, decimal Percent);
record CommandResponse(Guid CartId, ulong? Revision, List<string> Events, bool AlreadyProcessed);
record LineView(string Sku, string Name, decimal UnitPrice, int Quantity);
record CartView(Guid CartId, string Status, int ItemCount, decimal Subtotal, string? DiscountCode, decimal Total, long Version, List<LineView> Lines);

/// <summary>Keeps cart_summary up to date while the API runs (the read side, in the same process).</summary>
sealed class CartSummaryProjectionService(ProjectionRunner runner) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await runner.EnsureSchemaAsync(stoppingToken);
        await runner.StartAsync(stoppingToken);
    }
}
