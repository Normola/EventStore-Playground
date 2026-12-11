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
    /// A link that opens <paramref name="stream"/> in the web UI's Stream Browser.
    /// (Up to KurrentDB 26.1 this was in the legacy UI, at /web/index.html#/streams/…;
    /// 26.2 removed that UI.)
    /// </summary>
    public static string StreamUrl(string stream) => $"{KurrentDbUiUrl}/ui/streams/{stream}";

    /// <summary>Adminer, a database UI (started by <c>./infra/up.ps1 -WithAdminer</c>).</summary>
    public const string AdminerUrl = "http://localhost:8080";

    /// <summary>
    /// What to type on Adminer's login page. Adminer has no account of its own: it signs in
    /// to PostgreSQL with the credentials set in infra/up.ps1. The server is the container's
    /// network alias, because Adminer connects from inside the container network.
    /// </summary>
    public const string AdminerLogin =
        "System: PostgreSQL   Server: postgres   Username: cart   Password: cart   Database: cart_read";

    /// <summary>
    /// A link that opens <paramref name="table"/> in Adminer. The first time, Adminer shows
    /// its login page with everything but the password filled in.
    /// </summary>
    public static string TableUrl(string table) =>
        $"{AdminerUrl}/?pgsql=postgres&username=cart&db=cart_read&ns=public&select={table}";

    /// <summary>A short, printable hint on browsing the read models in Adminer.</summary>
    public static string AdminerHint(params string[] tables) =>
        $"""
          Browse the tables in Adminer (start it with ./infra/up.ps1 -WithAdminer):
            login   {AdminerLogin}
        {string.Concat(tables.Select(t => $"    {t,-23} {TableUrl(t)}\n"))}
        """.TrimEnd();

    public static KurrentDBClient CreateKurrentDbClient(string? connectionString = null) =>
        new(Settings(connectionString));

    /// <summary>The client for persistent subscriptions (server-side consumer groups), lesson 13.</summary>
    public static KurrentDBPersistentSubscriptionsClient CreatePersistentSubscriptionsClient(string? connectionString = null) =>
        new(Settings(connectionString));

    private static KurrentDBClientSettings Settings(string? connectionString) =>
        KurrentDBClientSettings.Create(
            connectionString ?? Environment.GetEnvironmentVariable("KURRENTDB_CONNECTION") ?? KurrentDbConnectionString);
}
