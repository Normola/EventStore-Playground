using ShoppingCart.Domain;

namespace ShoppingCart.Domain.Tests;

/// <summary>
/// Given (past events) / When (a command) / Then (new events, or a rejection).
/// Because the decider is pure, a test needs no database: history is just a list.
/// </summary>
public sealed class Spec
{
    public static readonly DateTimeOffset Now = new(2026, 12, 10, 12, 0, 0, TimeSpan.Zero);

    private readonly ICartEvent[] _given;
    private ICartCommand? _when;

    private Spec(ICartEvent[] given) => _given = given;

    public static Spec Given(params ICartEvent[] history) => new(history);

    public Spec When(ICartCommand command)
    {
        _when = command;
        return this;
    }

    public void Then(params ICartEvent[] expected)
    {
        var actual = Run();
        Assert.Equal(expected, actual);
    }

    public void ThenRejected(string messageContains)
    {
        var ex = Assert.Throws<CartRuleViolation>(() => Run());
        Assert.Contains(messageContains, ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    private IReadOnlyList<ICartEvent> Run()
    {
        if (_when is null) throw new InvalidOperationException("Call When(...) first.");
        return CartDecider.Decide(_when, CartDecider.Fold(_given), Now);
    }
}
