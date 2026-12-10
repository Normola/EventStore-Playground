using ShoppingCart.Domain;
using static ShoppingCart.Domain.Tests.Spec;

namespace ShoppingCart.Domain.Tests;

public class CartDeciderTests
{
    private static readonly Guid Cart = Guid.Parse("11111111-1111-1111-1111-111111111111");
    private static readonly Guid Customer = Guid.Parse("22222222-2222-2222-2222-222222222222");

    private static readonly CartOpened Opened = new(Cart, Customer, Now);
    private static readonly ItemAdded MugAdded = new(Cart, "MUG", "Coffee mug", 8.50m, 2);

    [Fact]
    public void Opening_a_new_cart_records_CartOpened() =>
        Given()
            .When(new OpenCart(Cart, Customer))
            .Then(new CartOpened(Cart, Customer, Now));

    [Fact]
    public void A_cart_cannot_be_opened_twice() =>
        Given(Opened)
            .When(new OpenCart(Cart, Customer))
            .ThenRejected("already open");

    [Fact]
    public void Items_cannot_be_added_before_the_cart_is_opened() =>
        Given()
            .When(new AddItem(Cart, "MUG", "Coffee mug", 8.50m, 1))
            .ThenRejected("not been opened");

    [Fact]
    public void Adding_a_new_product_records_ItemAdded() =>
        Given(Opened)
            .When(new AddItem(Cart, "MUG", "Coffee mug", 8.50m, 2))
            .Then(MugAdded);

    [Fact]
    public void Adding_a_product_already_in_the_cart_changes_its_quantity() =>
        Given(Opened, MugAdded)
            .When(new AddItem(Cart, "MUG", "Coffee mug", 8.50m, 3))
            .Then(new ItemQuantityChanged(Cart, "MUG", 5));

    [Fact]
    public void Quantity_per_product_is_capped() =>
        Given(Opened, MugAdded)
            .When(new AddItem(Cart, "MUG", "Coffee mug", 8.50m, CartDecider.MaxQuantityPerLine))
            .ThenRejected($"at most {CartDecider.MaxQuantityPerLine}");

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Quantity_must_be_positive_when_adding(int quantity) =>
        Given(Opened)
            .When(new AddItem(Cart, "MUG", "Coffee mug", 8.50m, quantity))
            .ThenRejected("at least 1");

    [Fact]
    public void Changing_quantity_to_zero_removes_the_item() =>
        Given(Opened, MugAdded)
            .When(new ChangeQuantity(Cart, "MUG", 0))
            .Then(new ItemRemoved(Cart, "MUG"));

    [Fact]
    public void Changing_quantity_to_the_same_value_records_nothing() =>
        Given(Opened, MugAdded)
            .When(new ChangeQuantity(Cart, "MUG", 2))
            .Then();

    [Fact]
    public void Removing_a_product_not_in_the_cart_is_rejected() =>
        Given(Opened)
            .When(new RemoveItem(Cart, "MUG"))
            .ThenRejected("not in the cart");

    [Fact]
    public void Only_one_discount_can_be_applied() =>
        Given(Opened, MugAdded, new DiscountApplied(Cart, "WELCOME10", 10))
            .When(new ApplyDiscount(Cart, "XMAS20", 20))
            .ThenRejected("only one");

    [Theory]
    [InlineData(0)]
    [InlineData(51)]
    public void Discount_percent_must_be_in_range(decimal percent) =>
        Given(Opened)
            .When(new ApplyDiscount(Cart, "BAD", percent))
            .ThenRejected("discount must be");

    [Fact]
    public void An_empty_cart_cannot_be_checked_out() =>
        Given(Opened)
            .When(new Checkout(Cart))
            .ThenRejected("empty");

    [Fact]
    public void Checkout_records_the_discounted_total() =>
        Given(Opened, MugAdded, new ItemAdded(Cart, "BEANS", "Coffee beans 1kg", 24.00m, 1), new DiscountApplied(Cart, "WELCOME10", 10))
            .When(new Checkout(Cart))
            // (2 × 8.50 + 24.00) × 0.9 = 36.90
            .Then(new CartCheckedOut(Cart, 36.90m, Now));

    [Fact]
    public void A_checked_out_cart_cannot_change() =>
        Given(Opened, MugAdded, new CartCheckedOut(Cart, 17m, Now))
            .When(new AddItem(Cart, "BEANS", "Coffee beans 1kg", 24.00m, 1))
            .ThenRejected("checked out");

    [Fact]
    public void An_abandoned_cart_cannot_be_checked_out() =>
        Given(Opened, MugAdded, new CartAbandoned(Cart, Now))
            .When(new Checkout(Cart))
            .ThenRejected("abandoned");

    [Fact]
    public void Fold_rebuilds_state_from_history()
    {
        var state = CartDecider.Fold([
            Opened,
            MugAdded,
            new ItemAdded(Cart, "BEANS", "Coffee beans 1kg", 24.00m, 1),
            new ItemQuantityChanged(Cart, "MUG", 4),
            new ItemRemoved(Cart, "BEANS"),
        ]);

        Assert.Equal(CartStatus.Open, state.Status);
        Assert.Equal(Customer, state.CustomerId);
        var line = Assert.Single(state.Lines.Values);
        Assert.Equal(("MUG", 4), (line.Sku, line.Quantity));
        Assert.Equal(34.00m, state.Total);
    }
}
