using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;

namespace ShoppingCart.Infrastructure.Tests;

public class DeterministicIdTests
{
    private static readonly Guid Command = Guid.Parse("8f14e45f-ceea-467f-a0e6-7b4a2f1c9d3e");

    [Fact]
    public void Same_inputs_give_the_same_id() =>
        Assert.Equal(DeterministicId.ForEvent(Command, 0), DeterministicId.ForEvent(Command, 0));

    [Fact]
    public void Each_event_of_a_command_gets_its_own_id() =>
        Assert.NotEqual(DeterministicId.ForEvent(Command, 0), DeterministicId.ForEvent(Command, 1));

    [Fact]
    public void Different_commands_give_different_ids() =>
        Assert.NotEqual(DeterministicId.ForEvent(Command, 0), DeterministicId.ForEvent(Guid.NewGuid(), 0));

    [Fact]
    public void Ids_are_version_5_uuids()
    {
        var id = DeterministicId.ForEvent(Command, 0).ToString();
        Assert.Equal('5', id[14]);                 // version nibble
        Assert.Contains(id[19], "89ab");            // RFC variant
    }

    [Fact]
    public void Matches_the_RFC_9562_version_5_test_vector() =>
        // RFC 9562 appendix A.4: namespace DNS, name "www.example.com".
        Assert.Equal(Guid.Parse("2ed6657d-e927-568b-95e1-2665a8aea6a2"),
            DeterministicId.Create(Guid.Parse("6ba7b810-9dad-11d1-80b4-00c04fd430c8"), "www.example.com"));
}

public class RetryPolicyTests
{
    private static readonly RetryPolicy Policy = new(5, TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(1));

    [Theory]
    [InlineData(1, 100)]
    [InlineData(2, 200)]
    [InlineData(3, 400)]
    [InlineData(4, 800)]
    public void Delay_doubles_each_attempt_within_jitter(int attempt, double expectedMs)
    {
        var ms = Policy.DelayFor(attempt).TotalMilliseconds;
        Assert.InRange(ms, expectedMs * 0.8, expectedMs * 1.2);
    }

    [Fact]
    public void Delay_is_capped_at_max_delay() =>
        Assert.InRange(Policy.DelayFor(20).TotalMilliseconds, 800, 1200);
}

public class CartHistoryTests
{
    [Fact]
    public void WrittenBy_returns_only_that_commands_events()
    {
        var cart = Guid.NewGuid();
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        var opened = new CartOpened(cart, Guid.NewGuid(), DateTimeOffset.UtcNow);
        var mug = new ItemAdded(cart, "MUG", "Coffee mug", 8.50m, 1);
        var beans = new ItemAdded(cart, "BEANS", "Coffee beans 1kg", 24m, 1);

        var history = new CartHistory([opened, mug, beans], 2, [first, second, null]);

        Assert.Equal([opened], history.WrittenBy(first));
        Assert.Equal([mug], history.WrittenBy(second));
        Assert.Empty(history.WrittenBy(Guid.NewGuid()));
    }
}
