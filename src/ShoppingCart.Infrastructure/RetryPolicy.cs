namespace ShoppingCart.Infrastructure;

/// <summary>
/// Exponential backoff with jitter: attempt 1 waits about <see cref="BaseDelay"/>, each
/// later attempt waits twice as long, up to <see cref="MaxDelay"/>. The ±20% jitter stops
/// many clients that failed together from all retrying at the same moment.
/// </summary>
/// <param name="MaxAttempts">Total attempts, including the first.</param>
public sealed record RetryPolicy(int MaxAttempts, TimeSpan BaseDelay, TimeSpan MaxDelay)
{
    public static readonly RetryPolicy Default = new(5, TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(5));

    /// <summary>The wait after failed attempt number <paramref name="attempt"/> (1-based).</summary>
    public TimeSpan DelayFor(int attempt)
    {
        var exponential = BaseDelay.TotalMilliseconds * Math.Pow(2, Math.Max(0, attempt - 1));
        var capped = Math.Min(exponential, MaxDelay.TotalMilliseconds);
        var jitter = 1 + (Random.Shared.NextDouble() * 0.4 - 0.2);
        return TimeSpan.FromMilliseconds(capped * jitter);
    }
}
