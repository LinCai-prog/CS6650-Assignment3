package skitrak.consumer.v3.storage;

import skitrak.consumer.v3.LeaderboardVersion;
import skitrak.consumer.v3.storage.OwnerSnapshot.SkierTotal;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/** PostgreSQL transaction boundary shared by all v3 writer threads and retries. */
public final class PostgresConsumerStore {
    private static final Logger LOG = Logger.getLogger(PostgresConsumerStore.class.getName());
    private static final String OWNER = "SELECT generation FROM skitrak.consumer_owner WHERE singleton";
    private static final String ADVANCE_OWNER = "UPDATE skitrak.consumer_owner "
            + "SET generation = generation + 1 WHERE singleton AND generation < ? RETURNING generation";

    private final DataSource dataSource;
    private final int fetchSize;

    public PostgresConsumerStore(DataSource dataSource, int fetchSize) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        if (fetchSize < 1) throw new IllegalArgumentException("fetchSize must be positive");
        this.fetchSize = fetchSize;
    }

    /** Called by the single authorized starter before any delivery or snapshot can be served. */
    public StartedOwner startOwner() throws SQLException {
        long generation = transaction(Connection.TRANSACTION_READ_COMMITTED, false, connection -> {
            try (var statement = connection.prepareStatement(ADVANCE_OWNER)) {
                statement.setLong(1, LeaderboardVersion.MAX_GENERATION);
                Long next = readGeneration(statement);
                if (next == null) throw new SQLException("Consumer owner row missing or generation exhausted", "SK002");
                return next;
            }
        });
        OwnerSnapshot snapshot = transaction(Connection.TRANSACTION_REPEATABLE_READ, true,
                connection -> restore(connection, generation));
        return new StartedOwner(snapshot, new OwnerSession(generation));
    }

    private OwnerSnapshot restore(Connection connection, long generation) throws SQLException {
        Long observed = readGeneration(connection, false);
        if (!Objects.equals(observed, generation)) throw new FencedOutException(generation, observed);

        List<SkierTotal> totals = new ArrayList<>();
        try (var statement = stream(connection,
                "SELECT resort_id, day_id, skier_id, total_vertical FROM skitrak.skier_daily_totals");
             var rows = statement.executeQuery()) {
            while (rows.next()) {
                totals.add(new SkierTotal(rows.getString(1), rows.getString(2), rows.getString(3), rows.getLong(4)));
            }
        }
        Set<String> ids = new HashSet<>();
        try (var statement = stream(connection, "SELECT event_id FROM skitrak.swipe_events");
             var rows = statement.executeQuery()) {
            while (rows.next()) ids.add(rows.getString(1));
        }
        return new OwnerSnapshot(generation, ids, totals);
    }

    private PreparedStatement stream(Connection connection, String sql) throws SQLException {
        var statement = connection.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
        try {
            statement.setFetchSize(fetchSize);
            return statement;
        } catch (SQLException failure) {
            try { statement.close(); }
            catch (SQLException closeFailure) { failure.addSuppressed(closeFailure); }
            throw failure;
        }
    }

    private static Long readGeneration(Connection connection, boolean lock) throws SQLException {
        try (var statement = connection.prepareStatement(lock ? OWNER + " FOR SHARE" : OWNER)) {
            return readGeneration(statement);
        }
    }

    private static Long readGeneration(PreparedStatement statement) throws SQLException {
        try (var rows = statement.executeQuery()) {
            if (!rows.next()) return null;
            long value = rows.getLong(1);
            if (rows.next()) throw new SQLException("Expected a singleton consumer owner row", "SK002");
            return value;
        }
    }

    private static void boundRecoveryStatements(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("SET LOCAL statement_timeout = '5s'");
        }
    }

    private <T> T transaction(int isolation, boolean readOnly, Work<T> work) throws SQLException {
        return transaction(isolation, readOnly, work, null);
    }

    private <T> T transaction(int isolation, boolean readOnly, Work<T> work, CommitProgress<T> progress)
            throws SQLException {
        try (Connection connection = acquire(progress)) {
            long started = progress == null ? 0 : System.nanoTime();
            try {
                return executeTransaction(connection, isolation, readOnly, work, progress);
            } finally {
                if (progress != null) {
                    progress.transactionNanos = System.nanoTime() - started;
                }
            }
        }
    }

    private Connection acquire(CommitProgress<?> progress) throws SQLException {
        long started = progress == null ? 0 : System.nanoTime();
        try {
            return dataSource.getConnection();
        } catch (SQLException unavailable) {
            if ("55000".equals(unavailable.getSQLState())) {
                // PostgreSQL can refuse connections in this state during database maintenance.
                throw new SQLTransientConnectionException(unavailable.getMessage(), "08006", unavailable);
            }
            throw unavailable;
        } finally {
            if (progress != null) progress.checkoutNanos = System.nanoTime() - started;
        }
    }

    private <T> T executeTransaction(Connection connection, int isolation, boolean readOnly, Work<T> work,
                                     CommitProgress<T> progress) throws SQLException {
        connection.setTransactionIsolation(isolation);
        connection.setReadOnly(readOnly);
        connection.setAutoCommit(false);
        try {
            if (readOnly) {
                // Enforce the server-side mode even if the DataSource treats JDBC readOnly as a hint.
                try (var statement = connection.createStatement()) {
                    statement.execute("SET TRANSACTION READ ONLY");
                }
            }
            T result = work.execute(connection);
            if (progress != null) {
                progress.started = true;
            }
            connection.commit();
            if (progress != null) {
                progress.committedResult = result;
            }
            return result;
        } catch (SQLException | RuntimeException failure) {
            try { connection.rollback(); }
            catch (SQLException rollbackFailure) { failure.addSuppressed(rollbackFailure); }
            throw failure;
        }
    }

    private static final class CommitProgress<T> {
        private boolean started;
        private T committedResult;
        private long checkoutNanos = -1;
        private long transactionNanos = -1;
    }

    @FunctionalInterface
    private interface Work<T> {
        T execute(Connection connection) throws SQLException;
    }

    /** One-time startup data and the writer to keep after the data has been installed. */
    public static final class StartedOwner {
        private final OwnerSnapshot snapshot;
        private final OwnerSession writer;

        private StartedOwner(OwnerSnapshot snapshot, OwnerSession writer) {
            this.snapshot = snapshot;
            this.writer = writer;
        }

        public OwnerSnapshot snapshot() { return snapshot; }
        public OwnerSession writer() { return writer; }
    }

    /** A generation-bound writer with a process-local fence latch for future intake and publication. */
    public final class OwnerSession implements SwipeBatchWriter {
        private final long generation;
        private final AtomicBoolean fenced = new AtomicBoolean();
        private volatile boolean retired;

        private OwnerSession(long generation) { this.generation = generation; }

        public long generation() { return generation; }
        public boolean isFenced() { return fenced.get(); }
        public boolean isActive() { return !retired && !isFenced(); }

        /** Stop new work locally without asserting that another owner has taken over. */
        public void retire() { retired = true; }

        public void requireActive() throws FencedOutException {
            if (!isActive()) throw new FencedOutException(generation, null);
        }

        /** Observe a committed ownership change even when there are no write attempts. */
        public void verifyGeneration() throws SQLException {
            requireActive();
            try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(OWNER)) {
                statement.setQueryTimeout(2);
                requireGeneration(readGeneration(statement));
            }
        }

        @Override
        public void probeRecovery() throws SQLException {
            requireActive();
            transaction(Connection.TRANSACTION_READ_COMMITTED, false, connection -> {
                boundRecoveryStatements(connection);
                requireGeneration(readGeneration(connection, true));
                try (var statement = connection.createStatement();
                     var rows = statement.executeQuery("SELECT * FROM skitrak.record_swipes('[]'::jsonb)")) {
                    if (rows.next()) throw new SQLException("Recovery probe inserted an unexpected ID", "SK002");
                }
                try (var statement = connection.prepareStatement("UPDATE skitrak.consumer_recovery_probe "
                        + "SET last_generation = ?, checked_at = clock_timestamp() WHERE singleton")) {
                    statement.setLong(1, generation);
                    requireActive();
                    if (statement.executeUpdate() != 1) throw new SQLException("Missing recovery probe row", "SK002");
                }
                return null;
            });
        }

        @Override
        public Set<String> findCommitted(Set<String> eventIds) throws SQLException {
            requireActive();
            return transaction(Connection.TRANSACTION_REPEATABLE_READ, true, connection -> {
                boundRecoveryStatements(connection);
                requireGeneration(readGeneration(connection, false));
                var ids = connection.createArrayOf("text", eventIds.toArray(new String[0]));
                try (var statement = connection.prepareStatement("SELECT event_id FROM skitrak.swipe_events "
                        + "WHERE event_id = ANY (?::text[])")) {
                    statement.setArray(1, ids);
                    Set<String> found = new HashSet<>();
                    try (var rows = statement.executeQuery()) {
                        while (rows.next()) found.add(rows.getString(1));
                    }
                    requireActive();
                    return Set.copyOf(found);
                } finally {
                    ids.free();
                }
            });
        }

        private void requireGeneration(Long observed) throws FencedOutException {
            if (!Objects.equals(observed, generation)) {
                fenced.set(true);
                throw new FencedOutException(generation, observed);
            }
            requireActive();
        }

        @Override
        public Set<String> writeBatch(String batchJson) throws SQLException {
            return writeBatch(batchJson, (checkoutNanos, transactionNanos) -> {});
        }

        @Override
        public Set<String> writeBatch(String batchJson, TimingObserver timing) throws SQLException {
            requireActive();
            Objects.requireNonNull(batchJson, "batchJson");
            Objects.requireNonNull(timing, "timing");
            var progress = new CommitProgress<Set<String>>();
            try {
                return transaction(Connection.TRANSACTION_READ_COMMITTED, false,
                        connection -> recordSwipes(connection, batchJson), progress);
            } catch (FencedOutException fencedOut) {
                throw fencedOut;
            } catch (SQLException failure) {
                if (progress.committedResult != null) {
                    LOG.warning("Connection cleanup failed after confirmed swipe commit (SQLSTATE "
                            + failure.getSQLState() + ")");
                    return progress.committedResult;
                }
                throw new WriteFailureException(progress.started ? WriteFailureException.CommitStatus.COMMIT_UNKNOWN
                        : WriteFailureException.CommitStatus.NOT_COMMITTED, failure);
            } finally {
                timing.record(progress.checkoutNanos, progress.transactionNanos);
            }
        }

        private Set<String> recordSwipes(Connection connection, String batchJson) throws SQLException {
            // Hold this row lock on the same transaction through record_swipes and commit.
            requireGeneration(readGeneration(connection, true));

            Set<String> inserted = new HashSet<>();
            try (var statement = connection.prepareStatement("SELECT * FROM skitrak.record_swipes(?::jsonb)")) {
                statement.setString(1, batchJson);
                requireActive();
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) inserted.add(rows.getString(1));
                }
            }
            return Set.copyOf(inserted);
        }
    }
}
