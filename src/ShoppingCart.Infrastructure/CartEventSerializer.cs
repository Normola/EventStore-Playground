using System.Text.Json;
using ShoppingCart.Domain;

namespace ShoppingCart.Infrastructure;

/// <summary>
/// Maps domain events to and from (type name, JSON). The stored type name is a
/// stable string chosen here, not the CLR type name, so classes can be renamed
/// or moved without breaking streams that are already written.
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

    public static (string Type, byte[] Data) Serialize(ICartEvent @event)
    {
        if (!ByType.TryGetValue(@event.GetType(), out var name))
            throw new InvalidOperationException($"No stored name registered for {@event.GetType().Name}.");
        return (name, JsonSerializer.SerializeToUtf8Bytes(@event, @event.GetType(), Json));
    }

    /// <summary>Returns null for event types this code does not know, so they can be skipped.</summary>
    public static ICartEvent? Deserialize(string type, ReadOnlySpan<byte> data) =>
        ByName.TryGetValue(type, out var clrType)
            ? (ICartEvent?)JsonSerializer.Deserialize(data, clrType, Json)
            : null;
}
