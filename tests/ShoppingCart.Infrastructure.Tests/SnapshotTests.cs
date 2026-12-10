using System.Text;
using ShoppingCart.Domain;
using ShoppingCart.Infrastructure;
using Xunit;

namespace ShoppingCart.Infrastructure.Tests;

public class SnapshotTests
{
    private static Cart SampleCart()
    {
        var id = Guid.NewGuid();
        return CartDecider.Fold([
            new CartOpened(id, Guid.NewGuid(), DateTimeOffset.UtcNow),
            new ItemAdded(id, "MUG", "Coffee mug", 8.50m, 2),
            new ItemAdded(id, "BEANS", "Coffee beans 1kg", 18.00m, 1),
            new DiscountApplied(id, "TENOFF", 10m),
        ]);
    }

    [Fact]
    public void A_snapshot_round_trips_the_cart_state()
    {
        var cart = SampleCart();
        var restored = CartSnapshotStore.Deserialize(CartSnapshotStore.Serialize(new CartSnapshot(1, 3, cart)));

        Assert.NotNull(restored);
        Assert.Equal(3ul, restored.Revision);
        Assert.Equal(cart.Id, restored.State.Id);
        Assert.Equal(cart.Status, restored.State.Status);
        Assert.Equal(cart.Discount, restored.State.Discount);
        Assert.Equal(cart.Total, restored.State.Total);
        Assert.Equal(cart.Lines.OrderBy(l => l.Key), restored.State.Lines.OrderBy(l => l.Key));
    }

    [Fact]
    public void Folding_on_from_a_snapshot_gives_the_same_state_as_a_full_replay()
    {
        var cart = SampleCart();
        var later = new ItemQuantityChanged(cart.Id, "MUG", 5);
        var restored = CartSnapshotStore.Deserialize(CartSnapshotStore.Serialize(new CartSnapshot(1, 3, cart)))!;

        var fromSnapshot = CartDecider.Evolve(restored.State, later);
        var fromScratch = CartDecider.Evolve(cart, later);

        Assert.Equal(fromScratch.Total, fromSnapshot.Total);
        Assert.Equal(fromScratch.Lines.OrderBy(l => l.Key), fromSnapshot.Lines.OrderBy(l => l.Key));
    }

    [Fact]
    public void Unreadable_snapshot_data_is_treated_as_no_snapshot() =>
        Assert.Null(CartSnapshotStore.Deserialize(Encoding.UTF8.GetBytes("{not json")));
}
