package skitrak.consumer.v3.pipeline;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/** Database retry delays and the shared circuit breaker's failure threshold and cooldown. */
public final class RecoveryConfig {
    final long initialDelay;
    final long maxDelay;
    final int breakerThreshold;
    final long breakerCooldown;
    final int maxAttempts;
    final long retryWindow;

    public RecoveryConfig(Duration initialDelay, Duration maxDelay, int breakerThreshold, Duration breakerCooldown) {
        this(initialDelay, maxDelay, breakerThreshold, breakerCooldown, 6, Duration.ofSeconds(30));
    }

    public RecoveryConfig(Duration initialDelay, Duration maxDelay, int breakerThreshold, Duration breakerCooldown,
                          int maxAttempts, Duration retryWindow) {
        this.initialDelay = positive(initialDelay);
        this.maxDelay = positive(maxDelay);
        this.breakerCooldown = positive(breakerCooldown);
        this.retryWindow = positive(retryWindow);
        if (this.maxDelay < this.initialDelay || breakerThreshold < 1 || maxAttempts < 1) {
            throw new IllegalArgumentException("Invalid retry ceiling or breaker threshold");
        }
        this.breakerThreshold = breakerThreshold;
        this.maxAttempts = maxAttempts;
    }

    public static RecoveryConfig defaults() {
        return new RecoveryConfig(Duration.ofMillis(100), Duration.ofSeconds(5), 3, Duration.ofSeconds(2));
    }

    long backoff(long previous) {
        if (previous == 0) return initialDelay;
        return previous > maxDelay / 2 ? maxDelay : previous * 2;
    }

    static long jitter(long ceiling) {
        long floor = ceiling - ceiling / 2;
        return floor + ThreadLocalRandom.current().nextLong(ceiling - floor + 1);
    }

    private static long positive(Duration duration) {
        long nanos = Objects.requireNonNull(duration).toNanos();
        if (nanos < 1) throw new IllegalArgumentException("Recovery delays must be positive");
        return nanos;
    }
}
