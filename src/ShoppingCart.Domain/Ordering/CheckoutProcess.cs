namespace ShoppingCart.Domain.Ordering;

public enum CheckoutStep
{
    NotStarted,
    AwaitingStock,
    AwaitingPayment,
    ReadyToConfirm,
    /// <summary>Payment failed after stock was reserved: the stock must be released.</summary>
    Compensating,
    ReadyToCancel,
    Confirmed,
    Cancelled,
}

public sealed record CheckoutState(CheckoutStep Step, OrderPlaced? Order, string? FailureReason)
{
    public static readonly CheckoutState Initial = new(CheckoutStep.NotStarted, null, null);

    public bool IsFinished => Step is CheckoutStep.Confirmed or CheckoutStep.Cancelled;
}

/// <summary>The next thing the process manager must do.</summary>
public abstract record CheckoutAction
{
    public sealed record ReserveStock(OrderPlaced Order) : CheckoutAction;
    public sealed record TakePayment(OrderPlaced Order) : CheckoutAction;
    public sealed record ReleaseStock(Guid OrderId) : CheckoutAction;
    public sealed record Confirm(Guid OrderId) : CheckoutAction;
    public sealed record Cancel(Guid OrderId, string Reason) : CheckoutAction;
    public sealed record Nothing : CheckoutAction;
}

/// <summary>
/// The checkout workflow as a pure state machine. The process manager's loop is:
/// read the order's events → <see cref="Evolve"/> into state → ask <see cref="Next"/>
/// what to do → do it → record the outcome as an event → repeat until finished.
/// <para>
/// Because the state comes from the stream, a crash at any point loses nothing:
/// on restart, the same loop picks up at whatever step was last recorded.
/// </para>
/// <code>
/// OrderPlaced ─▶ ReserveStock ─┬─ StockReserved ─▶ TakePayment ─┬─ PaymentTaken ─▶ Confirm
///                              │                                └─ PaymentFailed ─▶ ReleaseStock ─▶ Cancel
///                              └─ StockReservationFailed ─▶ Cancel
/// </code>
/// </summary>
public static class CheckoutProcess
{
    public static CheckoutState Fold(IEnumerable<IOrderEvent> events) => events.Aggregate(CheckoutState.Initial, Evolve);

    public static CheckoutState Evolve(CheckoutState state, IOrderEvent @event) => @event switch
    {
        OrderPlaced e => state with { Step = CheckoutStep.AwaitingStock, Order = e },
        StockReserved => state with { Step = CheckoutStep.AwaitingPayment },
        StockReservationFailed e => state with { Step = CheckoutStep.ReadyToCancel, FailureReason = e.Reason },
        PaymentTaken => state with { Step = CheckoutStep.ReadyToConfirm },
        PaymentFailed e => state with { Step = CheckoutStep.Compensating, FailureReason = e.Reason },
        StockReleased => state with { Step = CheckoutStep.ReadyToCancel },
        OrderConfirmed => state with { Step = CheckoutStep.Confirmed },
        OrderCancelled => state with { Step = CheckoutStep.Cancelled },
        _ => state,
    };

    public static CheckoutAction Next(CheckoutState state) => state.Step switch
    {
        CheckoutStep.AwaitingStock => new CheckoutAction.ReserveStock(state.Order!),
        CheckoutStep.AwaitingPayment => new CheckoutAction.TakePayment(state.Order!),
        CheckoutStep.ReadyToConfirm => new CheckoutAction.Confirm(state.Order!.OrderId),
        CheckoutStep.Compensating => new CheckoutAction.ReleaseStock(state.Order!.OrderId),
        CheckoutStep.ReadyToCancel => new CheckoutAction.Cancel(state.Order!.OrderId, state.FailureReason ?? "unknown"),
        _ => new CheckoutAction.Nothing(),
    };
}
