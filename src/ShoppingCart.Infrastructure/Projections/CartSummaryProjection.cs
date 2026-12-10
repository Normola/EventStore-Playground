using Npgsql;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure.Projections;

/// <summary>
/// One row per cart (<c>cart_summary</c>) plus its lines (<c>cart_line</c>): what a
/// "my cart" page or a customer-service screen would query.
/// <para>
/// Each row stores the stream revision it reflects (<c>version</c>). That gives two
/// things: an event that is delivered twice is ignored, and a caller who just wrote
/// revision N can wait until <c>version &gt;= N</c> to read their own write.
/// </para>
/// </summary>
public sealed class CartSummaryProjection : IProjection
{
    public string Name => "cart_summary";

    public string Schema => """
        CREATE TABLE IF NOT EXISTS cart_summary (
            cart_id          uuid PRIMARY KEY,
            customer_id      uuid NOT NULL,
            status           text NOT NULL,
            item_count       int NOT NULL DEFAULT 0,
            subtotal         numeric(12,2) NOT NULL DEFAULT 0,
            discount_code    text,
            discount_percent numeric(5,2),
            total            numeric(12,2) NOT NULL DEFAULT 0,
            opened_at        timestamptz NOT NULL,
            updated_at       timestamptz NOT NULL,
            version          bigint NOT NULL
        );
        CREATE TABLE IF NOT EXISTS cart_line (
            cart_id     uuid NOT NULL,
            sku         text NOT NULL,
            name        text NOT NULL,
            unit_price  numeric(12,2) NOT NULL,
            quantity    int NOT NULL,
            PRIMARY KEY (cart_id, sku)
        );
        """;

    public string ResetSql => "TRUNCATE cart_summary, cart_line;";

    public async Task ApplyAsync(ICartEvent @event, EventContext ctx, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        var id = @event.CartId;

        // Idempotency: skip anything this row already reflects.
        var version = await conn.ScalarAsync<long?>(tx,
            "SELECT version FROM cart_summary WHERE cart_id = @id FOR UPDATE", ct, ("id", id));
        if (version is { } v && (long)ctx.StreamRevision <= v)
            return;
        if (version is null && @event is not CartOpened)
            return; // A stream that didn't start with CartOpened: nothing to attach it to.

        switch (@event)
        {
            case CartOpened e:
                await conn.ExecAsync(tx, """
                    INSERT INTO cart_summary (cart_id, customer_id, status, opened_at, updated_at, version)
                    VALUES (@id, @customer, 'Open', @at, @at, @v)
                    """, ct, ("id", id), ("customer", e.CustomerId), ("at", e.OpenedAt), ("v", (long)ctx.StreamRevision));
                return;

            case ItemAdded e:
                await conn.ExecAsync(tx, """
                    INSERT INTO cart_line (cart_id, sku, name, unit_price, quantity) VALUES (@id, @sku, @name, @price, @qty)
                    ON CONFLICT (cart_id, sku) DO UPDATE SET name = EXCLUDED.name, unit_price = EXCLUDED.unit_price, quantity = EXCLUDED.quantity
                    """, ct, ("id", id), ("sku", e.Sku), ("name", e.Name), ("price", e.UnitPrice), ("qty", e.Quantity));
                break;

            case ItemQuantityChanged e:
                await conn.ExecAsync(tx, "UPDATE cart_line SET quantity = @qty WHERE cart_id = @id AND sku = @sku",
                    ct, ("id", id), ("sku", e.Sku), ("qty", e.NewQuantity));
                break;

            case ItemRemoved e:
                await conn.ExecAsync(tx, "DELETE FROM cart_line WHERE cart_id = @id AND sku = @sku", ct, ("id", id), ("sku", e.Sku));
                break;

            case DiscountApplied e:
                await conn.ExecAsync(tx, "UPDATE cart_summary SET discount_code = @code, discount_percent = @pct WHERE cart_id = @id",
                    ct, ("id", id), ("code", e.Code), ("pct", e.Percent));
                break;

            case CartCheckedOut:
                await SetStatus("CheckedOut");
                break;

            case CartAbandoned:
                await SetStatus("Abandoned");
                break;
        }

        // Recompute the totals from the lines, and record the revision this row now reflects.
        await conn.ExecAsync(tx, """
            UPDATE cart_summary s SET
                item_count = l.items,
                subtotal   = l.subtotal,
                total      = ROUND(l.subtotal * (1 - COALESCE(s.discount_percent, 0) / 100), 2),
                updated_at = @at,
                version    = @v
            FROM (SELECT COALESCE(SUM(quantity), 0)::int AS items,
                         COALESCE(SUM(quantity * unit_price), 0) AS subtotal
                  FROM cart_line WHERE cart_id = @id) l
            WHERE s.cart_id = @id
            """, ct, ("id", id), ("at", ctx.Created), ("v", (long)ctx.StreamRevision));

        Task SetStatus(string status) =>
            conn.ExecAsync(tx, "UPDATE cart_summary SET status = @status WHERE cart_id = @id", ct, ("id", id), ("status", status));
    }
}
