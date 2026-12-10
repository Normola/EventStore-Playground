using System.Text;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;

namespace ShoppingCart.Infrastructure.Tests;

/// <summary>Serialization and upcasting need no database: they're bytes in, events out.</summary>
public class CartEventSerializerTests
{
    private static readonly Guid Cart = Guid.Parse("11111111-1111-1111-1111-111111111111");

    private static ICartEvent? Read(string type, string json) =>
        CartEventSerializer.Deserialize(type, Encoding.UTF8.GetBytes(json));

    public static TheoryData<ICartEvent> CurrentEvents => new()
    {
        new CartOpened(Cart, Guid.NewGuid(), new DateTimeOffset(2026, 12, 10, 9, 0, 0, TimeSpan.Zero)),
        new ItemAdded(Cart, "MUG", "Coffee mug", 8.50m, 2),
        new ItemQuantityChanged(Cart, "MUG", 3),
        new ItemRemoved(Cart, "MUG"),
        new DiscountApplied(Cart, "WELCOME10", 10m),
        new CartCheckedOut(Cart, 17.00m, new DateTimeOffset(2026, 12, 10, 9, 5, 0, TimeSpan.Zero)),
        new CartAbandoned(Cart, new DateTimeOffset(2026, 12, 10, 9, 5, 0, TimeSpan.Zero)),
    };

    [Theory]
    [MemberData(nameof(CurrentEvents))]
    public void Current_events_round_trip(ICartEvent @event)
    {
        var (type, data) = CartEventSerializer.Serialize(@event);
        Assert.Equal(@event, CartEventSerializer.Deserialize(type, data));
    }

    [Fact]
    public void Stored_type_names_are_stable_strings()
    {
        Assert.Equal("ItemAdded", CartEventSerializer.Serialize(new ItemAdded(Cart, "MUG", "Coffee mug", 8.50m, 1)).Type);
    }

    [Fact]
    public void Unknown_fields_are_ignored() =>
        Assert.Equal(
            new ItemAdded(Cart, "MUG", "Coffee mug", 8.50m, 1),
            Read("ItemAdded", $$"""{"cartId":"{{Cart}}","sku":"MUG","name":"Coffee mug","unitPrice":8.50,"quantity":1,"giftWrap":true}"""));

    [Fact]
    public void Unknown_event_types_are_skipped() =>
        Assert.Null(Read("CartSharedWithFriend", $$"""{"cartId":"{{Cart}}","email":"friend@example.com"}"""));

    [Fact]
    public void ItemAdded_v1_without_a_name_uses_the_sku() =>
        Assert.Equal(
            new ItemAdded(Cart, "MUG", "MUG", 8.50m, 1),
            Read("ItemAdded", $$"""{"cartId":"{{Cart}}","sku":"MUG","unitPrice":8.50,"quantity":1}"""));

    [Fact]
    public void Legacy_ProductAddedToCart_becomes_ItemAdded() =>
        Assert.Equal(
            new ItemAdded(Cart, "BEANS", "Coffee beans 1kg", 24.00m, 2),
            Read("ProductAddedToCart", $$"""{"cart":"{{Cart}}","product":{"sku":"BEANS","title":"Coffee beans 1kg","price":24.00},"qty":2}"""));

    [Fact]
    public void Legacy_CouponApplied_becomes_DiscountApplied() =>
        Assert.Equal(
            new DiscountApplied(Cart, "SPRING15", 15m),
            Read("CouponApplied", $$"""{"cartId":"{{Cart}}","coupon":"SPRING15","percentOff":15}"""));
}
