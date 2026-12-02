package skitrak.consumer.v3.pipeline;

import java.time.Duration;
import java.util.Objects;

/** Batch composition and flush thresholds. Queue organization stays per resort in either mode. */
public final class BatchConfig {
    public enum Mode { MIXED, SINGLE_RESORT }

    final Mode mode;
    final int targetSize;
    final long flushNanos;

    public BatchConfig(int targetSize, Duration flushInterval) {
        this(Mode.MIXED, targetSize, flushInterval);
    }

    public BatchConfig(Mode mode, int targetSize, Duration flushInterval) {
        this.mode = Objects.requireNonNull(mode);
        this.flushNanos = Objects.requireNonNull(flushInterval).toNanos();
        if (targetSize < 1 || flushNanos < 1) {
            throw new IllegalArgumentException("Batch size and flush interval must be positive");
        }
        this.targetSize = targetSize;
    }
}
