package skitrak.consumer.v3.pipeline;

/** Point-in-time local settlement metrics for one resort. Cumulative values span channel generations. */
public final class AckMetrics {
    public final long channelGeneration;
    public final boolean channelOpen;
    public final int prefetch;
    public final int trackedDeliveries;
    public final int completedUnacknowledged;
    public final int inFlightAckDeliveries;
    public final long ackFramesSent;
    public final long ackDeliveriesSent;
    public final boolean gapOpen;
    public final long openGapNanos;
    public final long resolvedGaps;
    public final long resolvedGapNanos;
    public final long maxResolvedGapNanos;
    public final long abandonedGaps;
    public final long abandonedGapNanos;

    AckMetrics(long channelGeneration, boolean channelOpen, int prefetch, int trackedDeliveries,
               int completedUnacknowledged, int inFlightAckDeliveries, long ackFramesSent, long ackDeliveriesSent,
               boolean gapOpen, long openGapNanos, long resolvedGaps, long resolvedGapNanos,
               long maxResolvedGapNanos, long abandonedGaps, long abandonedGapNanos) {
        this.channelGeneration = channelGeneration;
        this.channelOpen = channelOpen;
        this.prefetch = prefetch;
        this.trackedDeliveries = trackedDeliveries;
        this.completedUnacknowledged = completedUnacknowledged;
        this.inFlightAckDeliveries = inFlightAckDeliveries;
        this.ackFramesSent = ackFramesSent;
        this.ackDeliveriesSent = ackDeliveriesSent;
        this.gapOpen = gapOpen;
        this.openGapNanos = openGapNanos;
        this.resolvedGaps = resolvedGaps;
        this.resolvedGapNanos = resolvedGapNanos;
        this.maxResolvedGapNanos = maxResolvedGapNanos;
        this.abandonedGaps = abandonedGaps;
        this.abandonedGapNanos = abandonedGapNanos;
    }

    public double averageAckBatchSize() {
        return ackFramesSent == 0 ? 0 : (double) ackDeliveriesSent / ackFramesSent;
    }

    /** Local occupancy, excluding the retired prefix currently in the transport. */
    public double prefetchUtilization() { return (double) trackedDeliveries / prefetch; }
}
