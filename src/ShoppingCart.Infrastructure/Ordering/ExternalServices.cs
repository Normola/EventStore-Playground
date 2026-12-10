using ShoppingCart.Domain.Ordering;

namespace ShoppingCart.Infrastructure.Ordering;

public sealed record ReservationResult(bool Succeeded, string? Reason = null);

public sealed record PaymentResult(bool Succeeded, string? Reference = null, string? Reason = null);

/// <summary>
/// A warehouse system the checkout depends on. Both calls must be idempotent per
/// order: after a crash the process manager can't know whether its last call got
/// through, so it simply makes it again.
/// </summary>
public interface IInventory
{
    Task<ReservationResult> ReserveAsync(Guid orderId, IReadOnlyList<OrderLine> lines, CancellationToken ct);

    Task ReleaseAsync(Guid orderId, CancellationToken ct);
}

/// <summary>A payment provider. Charging is idempotent per order (an idempotency key), so a retry never charges twice.</summary>
public interface IPayments
{
    Task<PaymentResult> ChargeAsync(Guid orderId, Guid customerId, decimal amount, CancellationToken ct);
}
