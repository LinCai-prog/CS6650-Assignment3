package skitrak.consumer.v3.pipeline;

import java.util.LinkedHashSet;

/** Updates under the pipeline lock. Only broker-bound deliveries are tracked here. */
final class AckProgress {
    private final LinkedHashSet<Long> unresolved = new LinkedHashSet<>();
    private int ready;
    private long lastReadyTag;
    private int inFlight;
    private long inFlightTag;
    private long framesSent;
    private long deliveriesSent;
    private boolean gapOpen;
    private long gapStart;
    private long resolvedGaps;
    private long resolvedGapNanos;
    private long maxResolvedGapNanos;
    private long abandonedGaps;
    private long abandonedGapNanos;

    void register(long tag) {
        unresolved.add(tag);
    }

    void ready(long tag) {
        unresolved.remove(tag);
        ready++;
        lastReadyTag = Math.max(lastReadyTag, tag);
    }

    void updateGap(long now) {
        boolean blocked = !unresolved.isEmpty() && unresolved.iterator().next() < lastReadyTag;
        if (blocked && !gapOpen) {
            gapOpen = true;
            gapStart = now;
        } else if (!blocked && gapOpen) {
            long duration = now - gapStart;
            resolvedGaps++;
            resolvedGapNanos += duration;
            maxResolvedGapNanos = Math.max(maxResolvedGapNanos, duration);
            gapOpen = false;
        }
    }

    boolean hasInFlight() { return inFlight != 0; }

    void take(long tag, int count) {
        ready -= count;
        inFlight = count;
        inFlightTag = tag;
        // A ready prefix cannot remove the latest ready tag while leaving another ready tag behind.
        if (ready == 0) lastReadyTag = 0;
    }

    boolean sent(long tag) {
        if (inFlight == 0 || inFlightTag != tag) return false;
        framesSent++;
        deliveriesSent += inFlight;
        inFlight = 0;
        inFlightTag = 0;
        return true;
    }

    void close(long now) {
        if (gapOpen) {
            abandonedGaps++;
            abandonedGapNanos += now - gapStart;
        }
        gapOpen = false;
        unresolved.clear();
        ready = 0;
        lastReadyTag = 0;
        inFlight = 0;
        inFlightTag = 0;
    }

    AckMetrics snapshot(long generation, boolean open, int prefetch, long now) {
        return new AckMetrics(generation, open, prefetch, unresolved.size() + ready, ready + inFlight, inFlight,
                framesSent, deliveriesSent, gapOpen, gapOpen ? now - gapStart : 0,
                resolvedGaps, resolvedGapNanos, maxResolvedGapNanos, abandonedGaps, abandonedGapNanos);
    }
}
