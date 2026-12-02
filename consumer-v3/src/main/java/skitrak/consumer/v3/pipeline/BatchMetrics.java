package skitrak.consumer.v3.pipeline;

import java.util.Map;

/** Point-in-time counters for one pipeline instance. */
public final class BatchMetrics {
    public enum Trigger { SIZE, TIME, FORCED, RECOVERY }
    public enum Latency { BUFFER_WAIT, WRITER_WAIT, CONNECTION_ACQUISITION, TRANSACTION }

    private final int bufferedEvents;
    private final int inFlightEvents;
    private final int unresolvedEvents;
    private final int outstandingEvents;
    private final long elapsedNanos;
    private final long confirmedEvents;
    private final long alreadyPresentEvents;
    private final long duplicateDeliveries;
    private final Map<Trigger, Long> batchesByTrigger;
    private final Map<Integer, Long> batchesBySize;
    private final Map<Latency, Timing> timings;
    private final long[] transactionLatencyBins;

    BatchMetrics(int bufferedEvents, int inFlightEvents, int unresolvedEvents, int outstandingEvents,
                 long elapsedNanos, long confirmedEvents, long alreadyPresentEvents, long duplicateDeliveries,
                 Map<Trigger, Long> batchesByTrigger, Map<Integer, Long> batchesBySize, Map<Latency, Timing> timings,
                 long[] transactionLatencyBins) {
        this.bufferedEvents = bufferedEvents;
        this.inFlightEvents = inFlightEvents;
        this.unresolvedEvents = unresolvedEvents;
        this.outstandingEvents = outstandingEvents;
        this.elapsedNanos = elapsedNanos;
        this.confirmedEvents = confirmedEvents;
        this.alreadyPresentEvents = alreadyPresentEvents;
        this.duplicateDeliveries = duplicateDeliveries;
        this.batchesByTrigger = Map.copyOf(batchesByTrigger);
        this.batchesBySize = Map.copyOf(batchesBySize);
        this.timings = Map.copyOf(timings);
        this.transactionLatencyBins = transactionLatencyBins.clone();
    }

    public int bufferedEvents() { return bufferedEvents; }
    public int inFlightEvents() { return inFlightEvents; }
    public int unresolvedEvents() { return unresolvedEvents; }
    public int outstandingEvents() { return outstandingEvents; }
    public long elapsedNanos() { return elapsedNanos; }
    public long confirmedEvents() { return confirmedEvents; }
    public long insertedEvents() { return confirmedEvents - alreadyPresentEvents; }
    public long alreadyPresentEvents() { return alreadyPresentEvents; }
    public long duplicateDeliveries() { return duplicateDeliveries; }
    public double confirmedEventsPerSecond() {
        return elapsedNanos == 0 ? 0 : confirmedEvents * 1_000_000_000.0 / elapsedNanos;
    }
    public Map<Trigger, Long> batchesByTrigger() { return batchesByTrigger; }
    public Map<Integer, Long> batchesBySize() { return batchesBySize; }
    public Map<Latency, Timing> timings() { return timings; }
    /** Bucket i covers transactions up to 2^i microseconds, exclusive of preceding buckets. */
    public long[] transactionLatencyBins() { return transactionLatencyBins.clone(); }

    public static final class Timing {
        private final long samples;
        private final long totalNanos;
        private final long maxNanos;

        Timing(long samples, long totalNanos, long maxNanos) {
            this.samples = samples;
            this.totalNanos = totalNanos;
            this.maxNanos = maxNanos;
        }

        public long samples() { return samples; }
        public long totalNanos() { return totalNanos; }
        public long maxNanos() { return maxNanos; }
    }
}
