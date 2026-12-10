using KurrentDB.Client;
using ShoppingCart.Domain;
using ShoppingCart.Domain.Ordering;
using ShoppingCart.Infrastructure.Projections;

namespace ShoppingCart.Infrastructure.Ordering;

/// <summary>
/// Turns a checked-out cart into a paid, confirmed order, or a cleanly cancelled one.
/// <para>
/// It listens for <see cref="CartCheckedOut"/> on <c>$ce-cart</c>, starts an order
/// stream for the cart, then drives <see cref="CheckoutProcess"/>: each step calls an
/// external service and records the outcome as an event before moving on. Unlike a
/// projection it causes side effects, so it relies on three things:
/// </para>
/// <list type="bullet">
///   <item>The order stream is the process's memory: after a crash, re-reading it says what's left to do.</item>
///   <item>OrderPlaced is appended with "stream must not exist", so a redelivered CartCheckedOut can't start a second order.</item>
///   <item>External calls are idempotent per order, because a crash can happen after a call and before its outcome is recorded.</item>
/// </list>
/// </summary>
public sealed class CheckoutProcessManager(
    KurrentDBClient client,
    CartEventStore carts,
    OrderStore orders,
    CheckpointStore checkpoints,
    IInventory inventory,
    IPayments payments,
    TimeProvider? clock = null)
{
    public const string Name = "checkout_process";
    private const string Source = "$ce-cart";
    private readonly TimeProvider _clock = clock ?? TimeProvider.System;

    /// <summary>Called after each order event is recorded (for the lesson's output).</summary>
    public Action<IOrderEvent>? OnEvent { get; set; }

    /// <summary>
    /// Skips everything already in $ce-cart. A newly deployed process manager
    /// shouldn't place orders for every checkout that ever happened.
    /// </summary>
    public async Task StartFromEndAsync(CancellationToken ct = default)
    {
        await checkpoints.EnsureSchemaAsync(ct);
        var read = client.ReadStreamAsync(Direction.Backwards, Source, StreamPosition.End, maxCount: 1, cancellationToken: ct);
        if (await read.ReadState == ReadState.StreamNotFound)
            return;
        await foreach (var e in read)
            await checkpoints.SaveAsync(Name, e.OriginalEventNumber.ToUInt64(), ct);
    }

    public async Task RunAsync(CancellationToken ct)
    {
        await checkpoints.EnsureSchemaAsync(ct);
        var checkpoint = await checkpoints.GetAsync(Name, ct);
        var start = checkpoint is { } c ? FromStream.After(new StreamPosition(c)) : FromStream.Start;

        await using var subscription = client.SubscribeToStream(Source, start, resolveLinkTos: true, cancellationToken: ct);
        await foreach (var message in subscription.Messages.WithCancellation(ct))
        {
            if (message is not StreamMessage.Event { ResolvedEvent: var resolved } || resolved.Event is null)
                continue;

            if (resolved.Event.EventType == "CartCheckedOut" &&
                CartEventSerializer.Deserialize(resolved.Event.EventType, resolved.Event.Data.Span) is CartCheckedOut checkedOut)
            {
                await HandleCheckedOutAsync(checkedOut.CartId, ct);
            }

            // Only after the order is fully handled. If we crash before this line,
            // the event is delivered again, and HandleCheckedOutAsync resumes the order.
            await checkpoints.SaveAsync(Name, resolved.OriginalEventNumber.ToUInt64(), ct);
        }
    }

    /// <summary>Starts (or resumes) the order for a checked-out cart and drives it to the end.</summary>
    public async Task HandleCheckedOutAsync(Guid cartId, CancellationToken ct = default)
    {
        var cart = CartDecider.Fold((await carts.ReadAsync(cartId, ct)).Events);
        var placed = new OrderPlaced(
            OrderId: cartId,
            cart.CustomerId,
            cart.Lines.Values.Select(l => new OrderLine(l.Sku, l.Name, l.Quantity, l.UnitPrice)).OrderBy(l => l.Sku).ToArray(),
            cart.Total,
            _clock.GetUtcNow());

        try
        {
            await orders.AppendAsync(cartId, expectedRevision: null, placed, ct);
            OnEvent?.Invoke(placed);
        }
        catch (WrongExpectedVersionException)
        {
            // The order already exists: this is a redelivery. Fall through and drive
            // it, which does nothing if it already finished.
        }

        await DriveAsync(cartId, ct);
    }

    /// <summary>Read → decide the next action → do it → record the outcome, until finished.</summary>
    public async Task DriveAsync(Guid orderId, CancellationToken ct = default)
    {
        while (true)
        {
            var history = await orders.ReadAsync(orderId, ct);
            var state = CheckoutProcess.Fold(history.Events);
            var outcome = await ExecuteAsync(CheckoutProcess.Next(state), ct);
            if (outcome is null)
                return;

            await orders.AppendAsync(orderId, history.Revision, outcome, ct);
            OnEvent?.Invoke(outcome);
        }
    }

    private async Task<IOrderEvent?> ExecuteAsync(CheckoutAction action, CancellationToken ct)
    {
        switch (action)
        {
            case CheckoutAction.ReserveStock a:
                var reservation = await inventory.ReserveAsync(a.Order.OrderId, a.Order.Lines, ct);
                return reservation.Succeeded
                    ? new StockReserved(a.Order.OrderId)
                    : new StockReservationFailed(a.Order.OrderId, reservation.Reason ?? "Stock unavailable");

            case CheckoutAction.TakePayment a:
                var payment = await payments.ChargeAsync(a.Order.OrderId, a.Order.CustomerId, a.Order.Total, ct);
                return payment.Succeeded
                    ? new PaymentTaken(a.Order.OrderId, payment.Reference!, a.Order.Total)
                    : new PaymentFailed(a.Order.OrderId, payment.Reason ?? "Payment failed");

            case CheckoutAction.ReleaseStock a:
                await inventory.ReleaseAsync(a.OrderId, ct);
                return new StockReleased(a.OrderId);

            case CheckoutAction.Confirm a:
                return new OrderConfirmed(a.OrderId, _clock.GetUtcNow());

            case CheckoutAction.Cancel a:
                return new OrderCancelled(a.OrderId, a.Reason, _clock.GetUtcNow());

            default:
                return null;
        }
    }
}
