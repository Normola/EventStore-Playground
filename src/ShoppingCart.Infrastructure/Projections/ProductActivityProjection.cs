using Npgsql;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure.Projections;

/// <summary>
/// Per-product counters across all carts (<c>product_activity</c>): how often a
/// product is added, removed, bought or left in an abandoned cart. A question no
/// single cart stream can answer.
/// <para>
/// To know what was in a cart at checkout, it keeps its own private copy of open
/// cart lines (<c>product_activity_open_line</c>) instead of reading
/// <c>cart_line</c>, which belongs to another projection. Counters are not
/// idempotent; exactly-once comes from the runner committing the checkpoint in the
/// same transaction.
/// </para>
/// </summary>
public sealed class ProductActivityProjection : IProjection
{
    public string Name => "product_activity";

    public string Schema => """
        CREATE TABLE IF NOT EXISTS product_activity (
            sku               text PRIMARY KEY,
            name              text NOT NULL,
            times_added       int NOT NULL DEFAULT 0,
            times_removed     int NOT NULL DEFAULT 0,
            units_checked_out int NOT NULL DEFAULT 0,
            units_abandoned   int NOT NULL DEFAULT 0,
            gross_revenue     numeric(12,2) NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS product_activity_open_line (
            cart_id     uuid NOT NULL,
            sku         text NOT NULL,
            unit_price  numeric(12,2) NOT NULL,
            quantity    int NOT NULL,
            PRIMARY KEY (cart_id, sku)
        );
        """;

    public string ResetSql => "TRUNCATE product_activity, product_activity_open_line;";

    public async Task ApplyAsync(ICartEvent @event, EventContext ctx, NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        var id = @event.CartId;
        switch (@event)
        {
            case ItemAdded e:
                await conn.ExecAsync(tx, """
                    INSERT INTO product_activity (sku, name, times_added) VALUES (@sku, @name, 1)
                    ON CONFLICT (sku) DO UPDATE SET times_added = product_activity.times_added + 1, name = EXCLUDED.name
                    """, ct, ("sku", e.Sku), ("name", e.Name));
                await conn.ExecAsync(tx, """
                    INSERT INTO product_activity_open_line (cart_id, sku, unit_price, quantity) VALUES (@id, @sku, @price, @qty)
                    ON CONFLICT (cart_id, sku) DO UPDATE SET unit_price = EXCLUDED.unit_price, quantity = EXCLUDED.quantity
                    """, ct, ("id", id), ("sku", e.Sku), ("price", e.UnitPrice), ("qty", e.Quantity));
                break;

            case ItemQuantityChanged e:
                await conn.ExecAsync(tx, "UPDATE product_activity_open_line SET quantity = @qty WHERE cart_id = @id AND sku = @sku",
                    ct, ("id", id), ("sku", e.Sku), ("qty", e.NewQuantity));
                break;

            case ItemRemoved e:
                await conn.ExecAsync(tx, "UPDATE product_activity SET times_removed = times_removed + 1 WHERE sku = @sku", ct, ("sku", e.Sku));
                await conn.ExecAsync(tx, "DELETE FROM product_activity_open_line WHERE cart_id = @id AND sku = @sku", ct, ("id", id), ("sku", e.Sku));
                break;

            case CartCheckedOut:
                await conn.ExecAsync(tx, """
                    UPDATE product_activity p SET
                        units_checked_out = p.units_checked_out + l.quantity,
                        gross_revenue     = p.gross_revenue + l.quantity * l.unit_price
                    FROM product_activity_open_line l
                    WHERE l.cart_id = @id AND l.sku = p.sku
                    """, ct, ("id", id));
                await CloseCart();
                break;

            case CartAbandoned:
                await conn.ExecAsync(tx, """
                    UPDATE product_activity p SET units_abandoned = p.units_abandoned + l.quantity
                    FROM product_activity_open_line l
                    WHERE l.cart_id = @id AND l.sku = p.sku
                    """, ct, ("id", id));
                await CloseCart();
                break;
        }

        Task CloseCart() => conn.ExecAsync(tx, "DELETE FROM product_activity_open_line WHERE cart_id = @id", ct, ("id", id));
    }
}
