using Npgsql;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure.Projections;

/// <summary>Where an event came from, passed to projections alongside the event itself.</summary>
/// <param name="StreamId">The cart's own stream, e.g. cart-1a2b...</param>
/// <param name="StreamRevision">The event's position in its own stream (0, 1, 2...).</param>
/// <param name="SourcePosition">The event's position in the stream the projection reads ($ce-cart).</param>
public sealed record EventContext(string StreamId, ulong StreamRevision, ulong SourcePosition, DateTimeOffset Created);

/// <summary>
/// A read model built from cart events. It owns its tables: no other projection
/// writes to them, and it never reads another projection's tables, so each one
/// can be rebuilt on its own.
/// </summary>
public interface IProjection
{
    /// <summary>Unique name; also the key of this projection's checkpoint.</summary>
    string Name { get; }

    /// <summary>Idempotent DDL (CREATE TABLE IF NOT EXISTS ...).</summary>
    string Schema { get; }

    /// <summary>SQL that empties this projection's tables, for a rebuild.</summary>
    string ResetSql { get; }

    /// <summary>
    /// Updates the read model for one event, inside the runner's transaction.
    /// The runner saves the checkpoint in the same transaction and commits.
    /// </summary>
    Task ApplyAsync(ICartEvent @event, EventContext context, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct);
}
