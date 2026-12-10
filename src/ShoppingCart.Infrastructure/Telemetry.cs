using System.Diagnostics.Metrics;

namespace ShoppingCart.Infrastructure;

/// <summary>
/// Metrics for the playground, using System.Diagnostics.Metrics. Nothing is exported
/// by default; lesson 10 listens with a MeterListener. In a real service you'd export
/// them with OpenTelemetry:
/// <code>builder.Services.AddOpenTelemetry().WithMetrics(m => m.AddMeter(Telemetry.MeterName).AddOtlpExporter());</code>
/// </summary>
public static class Telemetry
{
    public const string MeterName = "ShoppingCart";

    public static readonly Meter Meter = new(MeterName, "1.0");

    /// <summary>
    /// Time to handle one cart command, in milliseconds. Tags: <c>command</c>, and <c>outcome</c>:
    /// ok, unchanged, duplicate, rejected (a business rule), conflict (concurrent write) or error.
    /// </summary>
    public static readonly Histogram<double> CommandDuration =
        Meter.CreateHistogram<double>("cart.command.duration", "ms", "Time to handle a cart command");

    /// <summary>
    /// Time from an event being written to it being applied to a read model, in milliseconds
    /// (read-model freshness). Tag: <c>projection</c>.
    /// </summary>
    public static readonly Histogram<double> ProjectionLag =
        Meter.CreateHistogram<double>("projection.lag", "ms", "Time from an event being written to it being applied to a read model");

    /// <summary>Events applied to a read model. Tag: <c>projection</c>.</summary>
    public static readonly Counter<long> EventsProjected =
        Meter.CreateCounter<long>("projection.events", "{event}", "Events applied to a read model");

    /// <summary>Failed attempts to apply an event that will be retried. Tag: <c>projection</c>.</summary>
    public static readonly Counter<long> ProjectionRetries =
        Meter.CreateCounter<long>("projection.retries", "{attempt}", "Failed attempts to apply an event that will be retried");

    /// <summary>Events set aside after failing permanently. Tag: <c>projection</c>.</summary>
    public static readonly Counter<long> EventsParked =
        Meter.CreateCounter<long>("projection.parked", "{event}", "Events set aside after failing permanently");

    /// <summary>Times a subscription was lost and restarted from its checkpoint. Tag: <c>projection</c>.</summary>
    public static readonly Counter<long> SubscriptionRestarts =
        Meter.CreateCounter<long>("projection.restarts", "{restart}", "Times a subscription was lost and restarted from its checkpoint");
}
