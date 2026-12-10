using Npgsql;

namespace ShoppingCart.Infrastructure.Projections;

/// <summary>
/// Remembers how far each subscriber has read. Kept in the same database as the
/// read models so a checkpoint and the change it covers commit together.
/// </summary>
public sealed class CheckpointStore(NpgsqlDataSource db)
{
    public const string Schema = """
        CREATE TABLE IF NOT EXISTS subscription_checkpoint (
            name        text PRIMARY KEY,
            position    bigint NOT NULL,
            updated_at  timestamptz NOT NULL DEFAULT now()
        );
        """;

    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await conn.ExecAsync(null, Schema, ct);
    }

    public async Task<ulong?> GetAsync(string name, CancellationToken ct = default)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        var position = await conn.ScalarAsync<long?>(null,
            "SELECT position FROM subscription_checkpoint WHERE name = @name", ct, ("name", name));
        return position is { } p ? (ulong)p : null;
    }

    /// <summary>Saves on its own, for subscribers whose work isn't a Postgres transaction (e.g. a process manager).</summary>
    public async Task SaveAsync(string name, ulong position, CancellationToken ct = default)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await SaveAsync(name, position, conn, null, ct);
    }

    public static Task SaveAsync(string name, ulong position, NpgsqlConnection conn, NpgsqlTransaction? tx, CancellationToken ct) =>
        conn.ExecAsync(tx, """
            INSERT INTO subscription_checkpoint (name, position) VALUES (@name, @position)
            ON CONFLICT (name) DO UPDATE SET position = EXCLUDED.position, updated_at = now()
            """, ct, ("name", name), ("position", (long)position));

    public static Task DeleteAsync(string name, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct) =>
        conn.ExecAsync(tx, "DELETE FROM subscription_checkpoint WHERE name = @name", ct, ("name", name));
}
