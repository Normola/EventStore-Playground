using System.Text.Json;
using System.Text.Json.Nodes;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure;

/// <summary>
/// Translates an older stored shape of an event into a newer one, as it is read.
/// The stored event is never changed.
/// </summary>
/// <param name="FromType">The stored type name this applies to.</param>
/// <param name="Description">What changed, for humans.</param>
/// <param name="Applies">Whether this particular event needs it (for example, a field is missing).</param>
/// <param name="Upcast">Returns the new type name and JSON body.</param>
public sealed record Upcaster(
    string FromType,
    string Description,
    Func<JsonObject, bool> Applies,
    Func<JsonObject, (string Type, JsonObject Data)> Upcast);

/// <summary>
/// Maps domain events to and from (type name, JSON). The stored type name is a
/// stable string chosen here, not the CLR type name, so classes can be renamed
/// or moved without breaking streams that are already written.
/// <para>
/// Reading is deliberately tolerant: unknown JSON fields are ignored, older shapes
/// are upcast to the current ones, and unknown event types come back as null so
/// callers can skip them.
/// </para>
/// </summary>
public static class CartEventSerializer
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private static readonly Dictionary<string, Type> ByName = new()
    {
        ["CartOpened"] = typeof(CartOpened),
        ["ItemAdded"] = typeof(ItemAdded),
        ["ItemQuantityChanged"] = typeof(ItemQuantityChanged),
        ["ItemRemoved"] = typeof(ItemRemoved),
        ["DiscountApplied"] = typeof(DiscountApplied),
        ["CartCheckedOut"] = typeof(CartCheckedOut),
        ["CartAbandoned"] = typeof(CartAbandoned),
    };

    private static readonly Dictionary<Type, string> ByType = ByName.ToDictionary(kv => kv.Value, kv => kv.Key);

    /// <summary>
    /// The history of the event schema, oldest first. Lesson 06 writes events in each
    /// of these old shapes to show them being read as current events.
    /// </summary>
    public static readonly IReadOnlyList<Upcaster> Upcasters =
    [
        // v1 of ItemAdded had no product name; carts only stored the SKU.
        new("ItemAdded", "ItemAdded v1 had no 'name': use the SKU",
            data => data["name"] is null,
            data =>
            {
                data["name"] = data["sku"]?.GetValue<string>();
                return ("ItemAdded", data);
            }),

        // The original shopping service called it ProductAddedToCart, with a nested product.
        new("ProductAddedToCart", "ProductAddedToCart{cart, product{sku,title,price}, qty} → ItemAdded",
            _ => true,
            data => ("ItemAdded", new JsonObject
            {
                ["cartId"] = data["cart"]?.DeepClone(),
                ["sku"] = data["product"]?["sku"]?.DeepClone(),
                ["name"] = data["product"]?["title"]?.DeepClone(),
                ["unitPrice"] = data["product"]?["price"]?.DeepClone(),
                ["quantity"] = data["qty"]?.DeepClone(),
            })),

        // Coupons were renamed to discounts.
        new("CouponApplied", "CouponApplied{cartId, coupon, percentOff} → DiscountApplied",
            _ => true,
            data => ("DiscountApplied", new JsonObject
            {
                ["cartId"] = data["cartId"]?.DeepClone(),
                ["code"] = data["coupon"]?.DeepClone(),
                ["percent"] = data["percentOff"]?.DeepClone(),
            })),
    ];

    private static readonly ILookup<string, Upcaster> UpcastersByType = Upcasters.ToLookup(u => u.FromType);

    public static (string Type, byte[] Data) Serialize(ICartEvent @event)
    {
        if (!ByType.TryGetValue(@event.GetType(), out var name))
            throw new InvalidOperationException($"No stored name registered for {@event.GetType().Name}.");
        return (name, JsonSerializer.SerializeToUtf8Bytes(@event, @event.GetType(), Json));
    }

    /// <summary>Returns null for event types this code does not know, so they can be skipped.</summary>
    public static ICartEvent? Deserialize(string type, ReadOnlySpan<byte> data)
    {
        if (UpcastersByType.Contains(type))
        {
            // Only events that might need upcasting pay for parsing into a JSON tree.
            var (upcastType, node) = Upcast(type, JsonNode.Parse(data)!.AsObject());
            return ByName.TryGetValue(upcastType, out var t) ? (ICartEvent?)node.Deserialize(t, Json) : null;
        }

        return ByName.TryGetValue(type, out var clrType)
            ? (ICartEvent?)JsonSerializer.Deserialize(data, clrType, Json)
            : null;
    }

    /// <summary>Applies upcasters until none match. Public so lesson 06 can show each step.</summary>
    public static (string Type, JsonObject Data) Upcast(string type, JsonObject data)
    {
        for (var step = 0; step < 10; step++)
        {
            var upcaster = UpcastersByType[type].FirstOrDefault(u => u.Applies(data));
            if (upcaster is null)
                return (type, data);
            (type, data) = upcaster.Upcast(data);
        }
        throw new InvalidOperationException($"Upcasting {type} did not settle after 10 steps; check for a cycle.");
    }
}
