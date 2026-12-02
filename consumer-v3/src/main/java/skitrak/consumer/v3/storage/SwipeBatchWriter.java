package skitrak.consumer.v3.storage;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Set;

/** Durably writes an array of A2 swipe messages using the active owner generation. */
@FunctionalInterface
public interface SwipeBatchWriter {
    /** Returns only newly inserted exact event IDs, after commit. Existing IDs are successful replays. */
    Set<String> writeBatch(String batchJson) throws SQLException;

    @FunctionalInterface
    interface TimingObserver {
        /** A value of -1 means that stage was never entered. */
        void record(long checkoutNanos, long transactionNanos);
    }

    default Set<String> writeBatch(String batchJson, TimingObserver timing) throws SQLException {
        return writeBatch(batchJson);
    }

    default void probeRecovery() throws SQLException {
        throw new SQLFeatureNotSupportedException("No fenced recovery write configured", "42P01");
    }

    default Set<String> findCommitted(Set<String> eventIds) throws SQLException {
        throw new SQLFeatureNotSupportedException("No exact presence lookup configured", "42P01");
    }
}
