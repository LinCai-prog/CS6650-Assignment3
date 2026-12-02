package skitrak.consumer.v3.pipeline;

/** Access is serialized by the pipeline lock. Results can only advance their own epoch. */
final class DatabaseCircuitBreaker {
    enum State { CLOSED, OPEN, HALF_OPEN }
    private enum Phase { WRITE_PROBE, VERIFY_REAL_BATCH, REAL_BATCH_IN_FLIGHT }

    private final RecoveryConfig config;
    private State state = State.CLOSED;
    private Phase phase;
    private int consecutiveFailures;
    private long epoch;
    private long reopenAt;
    private long opened;
    private long halfOpened;
    private long closed;
    private long confirmedProbes;
    private long failedProbes;

    DatabaseCircuitBreaker(RecoveryConfig config) {
        this.config = config;
    }

    long cooldownRemaining(long now) {
        return Math.max(0, reopenAt - now);
    }

    long beginProbe() {
        state = State.HALF_OPEN;
        phase = Phase.WRITE_PROBE;
        halfOpened++;
        return ++epoch;
    }

    void finishProbe(long ticket, boolean confirmed, long now) {
        if (ticket != epoch || phase != Phase.WRITE_PROBE) return;
        if (confirmed) {
            confirmedProbes++;
            phase = Phase.VERIFY_REAL_BATCH;
        } else {
            failedProbes++;
            open(now);
        }
    }

    long beginRealBatch() {
        if (state == State.CLOSED) return epoch;
        phase = Phase.REAL_BATCH_IN_FLIGHT;
        return ++epoch;
    }

    void skipRealBatch(long ticket) {
        if (ticket == epoch && phase == Phase.REAL_BATCH_IN_FLIGHT) phase = Phase.VERIFY_REAL_BATCH;
    }

    void finishRealBatch(long ticket, WriteRecovery.Disposition result, boolean inserted, long now) {
        if (ticket != epoch) return;
        if (state == State.CLOSED) {
            if (result == WriteRecovery.Disposition.RETRY) {
                if (++consecutiveFailures >= config.breakerThreshold) open(now);
            } else if (result == WriteRecovery.Disposition.DURABLE || result == WriteRecovery.Disposition.INVALID) {
                consecutiveFailures = 0;
            }
            return;
        }
        if (phase != Phase.REAL_BATCH_IN_FLIGHT) return;
        if (result == WriteRecovery.Disposition.RETRY) {
            open(now);
        } else if (result == WriteRecovery.Disposition.DURABLE && inserted) {
            state = State.CLOSED;
            phase = null;
            consecutiveFailures = 0;
            closed++;
            epoch++;
        } else {
            phase = Phase.VERIFY_REAL_BATCH;
        }
    }

    private void open(long now) {
        state = State.OPEN;
        phase = null;
        reopenAt = now + config.breakerCooldown;
        epoch++;
        opened++;
    }

    boolean verifyingRealBatch() { return phase == Phase.VERIFY_REAL_BATCH; }
    boolean permitsRealBatch() { return state == State.CLOSED || verifyingRealBatch(); }
    State state() { return state; }
    long opened() { return opened; }
    long halfOpened() { return halfOpened; }
    long closed() { return closed; }
    long confirmedProbes() { return confirmedProbes; }
    long failedProbes() { return failedProbes; }
}
