package skitrak.consumer.v3.pipeline;

import java.time.Duration;
import java.util.Objects;

/** One prefetch window and one event quota per configured resort. */
public final class PipelineConfig {
    final int resorts;
    final int prefetch;
    final int maxBodyBytes;
    final int globalCapacity;
    final int resortCapacity;
    final int publicationCapacity;
    final int intakeThreads;
    final int aggregationThreads;
    final int writerThreads;
    final int completionBurst;
    final int quantumTasks;
    final long quantumNanos;

    public PipelineConfig(int resorts, int prefetch, int maxBodyBytes, int globalCapacity,
                          int resortCapacity, int publicationCapacity, int intakeThreads,
                          int aggregationThreads, int writerThreads, int completionBurst,
                          int quantumTasks, Duration quantumTime) {
        if (resorts < 1 || resorts > 10 || prefetch < 1 || maxBodyBytes < 1
                || globalCapacity < 1 || resortCapacity < 1 || publicationCapacity < 2
                || intakeThreads < 1 || aggregationThreads < 1 || writerThreads < 1
                || completionBurst < 1 || quantumTasks < 1) {
            throw new IllegalArgumentException("Invalid pipeline capacity or scheduling limits");
        }
        quantumNanos = Objects.requireNonNull(quantumTime).toNanos();
        if (quantumNanos < 1) {
            throw new IllegalArgumentException("Drain time quantum must be positive");
        }
        this.resorts = resorts;
        this.prefetch = prefetch;
        this.maxBodyBytes = maxBodyBytes;
        this.globalCapacity = globalCapacity;
        this.resortCapacity = resortCapacity;
        this.publicationCapacity = publicationCapacity;
        this.intakeThreads = intakeThreads;
        this.aggregationThreads = aggregationThreads;
        this.writerThreads = writerThreads;
        this.completionBurst = completionBurst;
        this.quantumTasks = quantumTasks;
    }

    /** Use this value for basic.qos on each resort's channel when wiring RabbitMQ. */
    public int prefetchPerResort() { return prefetch; }
}
