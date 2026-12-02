package skitrak.consumer.v3.pipeline;

import skitrak.consumer.v3.pipeline.ConsumerPipeline.Attempt;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Outcome;
import skitrak.consumer.v3.storage.FencedOutException;
import skitrak.consumer.v3.storage.WriteFailureException;

import java.sql.SQLException;

/** One submitted event's JDBC outcome, delivered to its own resort lane. */
public final class BatchWriteResult {
    public enum Status { INSERTED, ALREADY_PRESENT, NOT_COMMITTED, COMMIT_UNKNOWN, OWNERSHIP_LOST }

    private final Attempt attempt;
    private final long batchNumber;
    private final int position;
    private final int batchSize;
    private final Status status;
    private final SQLException failure;
    final WriteRecovery recovery;

    BatchWriteResult(Attempt attempt, long batchNumber, int position, int batchSize,
                     boolean inserted, SQLException failure, WriteRecovery recovery) {
        this.attempt = attempt;
        this.batchNumber = batchNumber;
        this.position = position;
        this.batchSize = batchSize;
        this.failure = failure;
        this.recovery = recovery;
        if (failure == null) {
            status = inserted ? Status.INSERTED : Status.ALREADY_PRESENT;
        } else if (failure instanceof FencedOutException) {
            status = Status.OWNERSHIP_LOST;
        } else if (failure instanceof WriteFailureException
                && ((WriteFailureException) failure).commitStatus() == WriteFailureException.CommitStatus.NOT_COMMITTED) {
            status = Status.NOT_COMMITTED;
        } else {
            status = Status.COMMIT_UNKNOWN;
        }
    }

    public Attempt attempt() { return attempt; }
    public String eventId() { return attempt.claim().swipe().eventId(); }
    public long batchNumber() { return batchNumber; }
    /** One-based position in the submitted JSON array, matching record_swipes validation errors. */
    public int position() { return position; }
    public int batchSize() { return batchSize; }
    public Status status() { return status; }
    public SQLException failure() { return failure; }

    public Outcome outcome() {
        switch (status) {
            case INSERTED:
            case ALREADY_PRESENT:
                return Outcome.COMMITTED;
            case OWNERSHIP_LOST:
                return Outcome.OWNERSHIP_LOST;
            default:
                return Outcome.RETAIN_FOR_RETRY;
        }
    }
}
