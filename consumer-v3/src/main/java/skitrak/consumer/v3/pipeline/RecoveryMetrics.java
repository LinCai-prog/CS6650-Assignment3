package skitrak.consumer.v3.pipeline;

/** Snapshot of the breaker, retry budget, durable verification, and failure handoff. */
public final class RecoveryMetrics {
    public final String circuitState;
    public final long circuitOpens;
    public final long circuitHalfOpens;
    public final long circuitCloses;
    public final long confirmedRecoveryProbes;
    public final long failedRecoveryProbes;
    public final boolean awaitingRealBatch;
    public final int delayedRetries;
    public final long writeAttempts;
    public final long writeRetries;
    public final long retryExhaustions;
    public final int exhaustedClaims;
    public final long presenceConfirmations;
    public final long presenceAbsences;
    public final long presenceFailures;
    public final long authorizedReplayAttempts;
    public final long backoffSamples;
    public final long scheduledBackoffNanos;
    public final long observedBackoffNanos;
    public final int unresolvedEvents;
    public final long oldestUnresolvedNanos;
    public final long confirmedDeadLetters;
    public final long deadLetterFailures;

    RecoveryMetrics(DatabaseCircuitBreaker breaker, int delayedRetries, long writeAttempts, long writeRetries,
                    long confirmedDeadLetters, long deadLetterFailures, long retryExhaustions, int exhaustedClaims,
                    long presenceConfirmations, long presenceFailures, long presenceAbsences, long authorizedReplayAttempts,
                    long backoffSamples, long scheduledBackoffNanos, long observedBackoffNanos, int unresolvedEvents,
                    long oldestUnresolvedNanos) {
        circuitState = breaker.state().name();
        circuitOpens = breaker.opened();
        circuitHalfOpens = breaker.halfOpened();
        circuitCloses = breaker.closed();
        confirmedRecoveryProbes = breaker.confirmedProbes();
        failedRecoveryProbes = breaker.failedProbes();
        awaitingRealBatch = breaker.verifyingRealBatch();
        this.delayedRetries = delayedRetries;
        this.writeAttempts = writeAttempts;
        this.writeRetries = writeRetries;
        this.confirmedDeadLetters = confirmedDeadLetters;
        this.deadLetterFailures = deadLetterFailures;
        this.retryExhaustions = retryExhaustions;
        this.exhaustedClaims = exhaustedClaims;
        this.presenceConfirmations = presenceConfirmations;
        this.presenceAbsences = presenceAbsences;
        this.presenceFailures = presenceFailures;
        this.authorizedReplayAttempts = authorizedReplayAttempts;
        this.backoffSamples = backoffSamples;
        this.scheduledBackoffNanos = scheduledBackoffNanos;
        this.observedBackoffNanos = observedBackoffNanos;
        this.unresolvedEvents = unresolvedEvents;
        this.oldestUnresolvedNanos = oldestUnresolvedNanos;
    }
}
