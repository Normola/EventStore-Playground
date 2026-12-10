using ShoppingCart.Domain.Ordering;

namespace ShoppingCart.Domain.Tests;

public class CheckoutProcessTests
{
    private static readonly Guid Order = Guid.Parse("33333333-3333-3333-3333-333333333333");
    private static readonly DateTimeOffset Now = new(2026, 12, 10, 12, 0, 0, TimeSpan.Zero);
    private static readonly OrderPlaced Placed =
        new(Order, Guid.NewGuid(), [new OrderLine("MUG", "Coffee mug", 2, 8.50m)], 17.00m, Now);

    private static CheckoutAction NextAfter(params IOrderEvent[] history) =>
        CheckoutProcess.Next(CheckoutProcess.Fold(history));

    [Fact]
    public void Nothing_to_do_before_the_order_is_placed() =>
        Assert.IsType<CheckoutAction.Nothing>(NextAfter());

    [Fact]
    public void A_placed_order_reserves_stock_first() =>
        Assert.Equal(new CheckoutAction.ReserveStock(Placed), NextAfter(Placed));

    [Fact]
    public void Reserved_stock_leads_to_payment() =>
        Assert.Equal(new CheckoutAction.TakePayment(Placed), NextAfter(Placed, new StockReserved(Order)));

    [Fact]
    public void Payment_taken_leads_to_confirmation() =>
        Assert.Equal(new CheckoutAction.Confirm(Order),
            NextAfter(Placed, new StockReserved(Order), new PaymentTaken(Order, "pay_1", 17.00m)));

    [Fact]
    public void Out_of_stock_cancels_without_payment() =>
        Assert.Equal(new CheckoutAction.Cancel(Order, "Out of stock"),
            NextAfter(Placed, new StockReservationFailed(Order, "Out of stock")));

    [Fact]
    public void Failed_payment_releases_the_reserved_stock_first() =>
        Assert.Equal(new CheckoutAction.ReleaseStock(Order),
            NextAfter(Placed, new StockReserved(Order), new PaymentFailed(Order, "Declined")));

    [Fact]
    public void After_compensation_the_order_is_cancelled_with_the_original_reason() =>
        Assert.Equal(new CheckoutAction.Cancel(Order, "Declined"),
            NextAfter(Placed, new StockReserved(Order), new PaymentFailed(Order, "Declined"), new StockReleased(Order)));

    [Fact]
    public void A_finished_order_needs_nothing_more()
    {
        var confirmed = CheckoutProcess.Fold([Placed, new StockReserved(Order), new PaymentTaken(Order, "pay_1", 17m), new OrderConfirmed(Order, Now)]);
        Assert.True(confirmed.IsFinished);
        Assert.IsType<CheckoutAction.Nothing>(CheckoutProcess.Next(confirmed));
    }
}
