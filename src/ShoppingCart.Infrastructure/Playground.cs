using KurrentDB.Client;

namespace ShoppingCart.Infrastructure;

/// <summary>Connection defaults matching infra/up.ps1.</summary>
public static class Playground
{
    /// <summary>KurrentDB in insecure dev mode: no TLS, no authentication.</summary>
    public const string KurrentDbConnectionString = "kurrentdb://localhost:2113?tls=false";

    public const string PostgresConnectionString = "Host=localhost;Port=5432;Username=cart;Password=cart;Database=cart_read";

    public static KurrentDBClient CreateKurrentDbClient(string? connectionString = null) =>
        new(KurrentDBClientSettings.Create(
            connectionString ?? Environment.GetEnvironmentVariable("KURRENTDB_CONNECTION") ?? KurrentDbConnectionString));
}
