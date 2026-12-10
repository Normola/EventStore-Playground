using KurrentDB.Client;

namespace ShoppingCart.Infrastructure;

/// <summary>Connection defaults matching infra/up.ps1.</summary>
public static class Playground
{
    /// <summary>KurrentDB in insecure dev mode: no TLS, no authentication.</summary>
    public const string KurrentDbConnectionString = "kurrentdb://localhost:2113?tls=false";

    public const string PostgresConnectionString = "Host=127.0.0.1;Port=5432;Username=cart;Password=cart;Database=cart_read";

    /// <summary>The KurrentDB web UI.</summary>
    public const string KurrentDbUiUrl = "http://localhost:2113";

    /// <summary>
    /// A link that opens <paramref name="stream"/> in the web UI's Stream Browser (in the
    /// legacy admin UI: the new UI has no stream view of its own).
    /// </summary>
    public static string StreamUrl(string stream) => $"{KurrentDbUiUrl}/web/index.html#/streams/{stream}";

    public static KurrentDBClient CreateKurrentDbClient(string? connectionString = null) =>
        new(KurrentDBClientSettings.Create(
            connectionString ?? Environment.GetEnvironmentVariable("KURRENTDB_CONNECTION") ?? KurrentDbConnectionString));
}
