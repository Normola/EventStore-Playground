using Npgsql;

namespace ShoppingCart.Infrastructure.Projections;

/// <summary>An event a projection gave up on, kept so it can be inspected and replayed.</summary>
public sealed record ParkedEvent(
    long Id, string Projection, ulong SourcePosition, string StreamId, ulong StreamRevision,
    string EventType, byte[] Data, DateTimeOffset Created, string Error, int Attempts, DateTimeOffset ParkedAt);

/// <summary>
/// Events that failed permanently ("poison" events), set aside so one bad event doesn't
/// stop the whole projection. Also called a dead-letter queue. Each parked event is a
/// gap in the read model until it's fixed and replayed, so keep an eye on the count.
/// </summary>
public sealed class ParkedEventStore(NpgsqlDataSource db)
{
    public const string Schema = """
        CREATE TABLE IF NOT EXISTS parked_event (
            id               bigserial PRIMARY KEY,
            projection       text NOT NULL,
            source_position  bigint NOT NULL,
            stream_id        text NOT NULL,
            stream_revision  bigint NOT NULL,
            event_type       text NOT NULL,
            data             bytea NOT NULL,
            created          timestamptz NOT NULL,
            error            text NOT NULL,
            attempts         int NOT NULL,
            parked_at        timestamptz NOT NULL DEFAULT now(),
            UNIQUE (projection, source_position)
        );
        """;

    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await conn.ExecAsync(null, Schema, ct);
    }

    public static Task ParkAsync(string projection, EventContext ctx, string eventType, ReadOnlyMemory<byte> data,
        Exception error, int attempts, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct) =>
        conn.ExecAsync(tx, """
            INSERT INTO parked_event (projection, source_position, stream_id, stream_revision, event_type, data, created, error, attempts)
            VALUES (@projection, @position, @stream, @revision, @type, @data, @created, @error, @attempts)
            ON CONFLICT (projection, source_position) DO NOTHING
            """, ct,
            ("projection", projection), ("position", (long)ctx.SourcePosition), ("stream", ctx.StreamId),
            ("revision", (long)ctx.StreamRevision), ("type", eventType), ("data", data.ToArray()),
            ("created", ctx.Created), ("error", $"{error.GetType().Name}: {error.Message}"), ("attempts", attempts));

    public async Task<List<ParkedEvent>> ListAsync(string projection, CancellationToken ct = default)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        return await conn.QueryAsync("""
            SELECT id, projection, source_position, stream_id, stream_revision, event_type, data, created, error, attempts, parked_at
            FROM parked_event WHERE projection = @projection ORDER BY source_position
            """, r => new ParkedEvent(
                r.GetInt64(0), r.GetString(1), (ulong)r.GetInt64(2), r.GetString(3), (ulong)r.GetInt64(4),
                r.GetString(5), (byte[])r.GetValue(6), r.GetFieldValue<DateTimeOffset>(7), r.GetString(8), r.GetInt32(9),
                r.GetFieldValue<DateTimeOffset>(10)),
            ct, ("projection", projection));
    }

    public static Task DeleteAsync(long id, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct) =>
        conn.ExecAsync(tx, "DELETE FROM parked_event WHERE id = @id", ct, ("id", id));

    public static Task DeleteAllAsync(string projection, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct) =>
        conn.ExecAsync(tx, "DELETE FROM parked_event WHERE projection = @projection", ct, ("projection", projection));

    public async Task RecordFailedReplayAsync(long id, Exception error, CancellationToken ct = default)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await conn.ExecAsync(null, "UPDATE parked_event SET attempts = attempts + 1, error = @error WHERE id = @id",
            ct, ("id", id), ("error", $"{error.GetType().Name}: {error.Message}"));
    }
}
