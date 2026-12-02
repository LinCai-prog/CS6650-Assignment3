package skitrak.consumer.v3.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.ds.PGSimpleDataSource;
import skitrak.consumer.v3.pipeline.ConsumerPipeline;
import skitrak.consumer.v3.pipeline.PipelineConfig;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Runs only against the disposable database created by the Stage 1 test runner. */
@EnabledIfEnvironmentVariable(named = "SKITRAK_V3_TEST_URL", matches = "jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/skitrak_v3_stage1")
class PostgresConsumerStoreTest {
    private static final String A = "d2da7b4a-91fd-4191-b574-000000000001";
    private static final String B = "d2da7b4a-91fd-4191-b574-000000000002";
    private static final String C = "d2da7b4a-91fd-4191-b574-000000000003";

    @Test
    void fencedWritesAndHydrationUseTheApprovedPostgresProtocol() throws Exception {
        PGSimpleDataSource observer = configure(new PGSimpleDataSource(), "stage1-observer");
        CountDownLatch staged = new CountDownLatch(2);
        CountDownLatch finishFirst = new CountDownLatch(1);
        CountDownLatch finishSecond = new CountDownLatch(1);
        ThreadLocal<CountDownLatch> commitGate = new ThreadLocal<>();
        PGSimpleDataSource incumbent = configure(new PGSimpleDataSource() {
            @Override public Connection getConnection() throws SQLException {
                return intercept(super.getConnection(), (connection, method, args) -> {
                    var release = commitGate.get();
                    if (method.equals("commit") && release != null) {
                        staged.countDown();
                        await(release, "release before JDBC commit");
                    }
                });
            }
        }, "stage1-incumbent");

        var first = new PostgresConsumerStore(incumbent, 2).startOwner();
        assertEquals(1, first.snapshot().generation());
        assertTrue(first.snapshot().eventIds().isEmpty());

        var pool = Executors.newFixedThreadPool(3);
        PostgresConsumerStore.StartedOwner second;
        try {
            var firstWrite = pool.submit(() -> writeHoldingCommit(first.writer(), batch(A, "42", 24, 200),
                    commitGate, finishFirst));
            var secondWrite = pool.submit(() -> writeHoldingCommit(first.writer(), batch(B, "43", 2, 74),
                    commitGate, finishSecond));
            await(staged, "both concurrent writers reached commit with their shared locks");
            assertEquals(0, scalar(observer, "SELECT count(*) FROM skitrak.swipe_events"));

            var takeoverStore = new PostgresConsumerStore(configure(new PGSimpleDataSource(), "stage1-takeover"), 2);
            var takeover = pool.submit(takeoverStore::startOwner);
            awaitBlockingTakeover(observer);
            assertFalse(takeover.isDone());
            finishFirst.countDown();
            assertEquals(Set.of(A), firstWrite.get(10, TimeUnit.SECONDS));
            awaitBlockingTakeover(observer);
            assertFalse(takeover.isDone());
            finishSecond.countDown();
            assertEquals(Set.of(B), secondWrite.get(10, TimeUnit.SECONDS));
            second = takeover.get(10, TimeUnit.SECONDS);
        } finally {
            finishFirst.countDown();
            finishSecond.countDown();
            pool.shutdownNow();
        }

        assertEquals(2, second.snapshot().generation());
        assertEquals(Set.of(A, B), second.snapshot().eventIds());
        assertEquals(274, vertical(second.snapshot()));
        System.out.println("PASS: two JDBC writers held the fence concurrently; takeover waited and hydrated both commits.");

        var limits = new PipelineConfig(2, 4, 1024, 2, 1, 4, 1, 1, 1, 2, 4, Duration.ofMillis(2));
        try (var gate = new ConsumerPipeline(limits, first, new ConsumerPipeline.ResortWork() {
            @Override public void aggregate(ConsumerPipeline.Claim claim) { fail("Unexpected aggregation"); }
            @Override public void complete(ConsumerPipeline.Claim claim, ConsumerPipeline.Outcome outcome) {
                fail("Unexpected completion");
            }
        })) {
            assertTrue(gate.openChannel(1, 1));
            var staleFailure = assertThrows(FencedOutException.class,
                    () -> first.writer().writeBatch(batch(C, "42", 24, 200)));
            assertEquals("SK001", staleFailure.getSQLState());
            assertTrue(first.writer().isFenced());
            assertThrows(FencedOutException.class, first.writer()::requireActive);
            assertFalse(gate.isIntakeOpen());
            assertFalse(gate.openChannel(2, 1));
            assertEquals(ConsumerPipeline.Receipt.CLOSED,
                    gate.receive(1, 1, 1, new byte[0]));
            assertFalse(gate.tryRunWriter(writer -> fail("Fenced pipeline scheduled a writer")));
        }
        assertEquals(2, scalar(observer, "SELECT count(*) FROM skitrak.swipe_events"));
        System.out.println("PASS: stale writer was rejected before record_swipes and latched inactive.");
        System.out.println("PASS: Stage 2 intake and writer gates closed on the same PostgreSQL owner latch.");

        assertEquals(Set.of(), second.writer().writeBatch(batch(A, "42", 24, 200)));
        String upper = A.toUpperCase(Locale.ROOT);
        assertEquals(Set.of(upper), second.writer().writeBatch(batch(upper, "42", 24, 200)));
        assertThrows(SQLException.class, () -> second.writer().writeBatch("[{}]"));
        assertEquals(3, scalar(observer, "SELECT count(*) FROM skitrak.swipe_events"));
        assertEquals(474, scalar(observer, "SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
        System.out.println("PASS: committed replay changed nothing, case variants retained exact identity, invalid write rolled back.");

        PGSimpleDataSource snapshotProbe = configure(new PGSimpleDataSource() {
            @Override public Connection getConnection() throws SQLException {
                return intercept(super.getConnection(), (connection, method, args) -> {
                    if (method.equals("prepareStatement") && "SELECT event_id FROM skitrak.swipe_events".equals(args[0])) {
                        assertEquals(Connection.TRANSACTION_REPEATABLE_READ, connection.getTransactionIsolation());
                        assertTrue(connection.isReadOnly());
                        try (var statement = connection.createStatement();
                             var settings = statement.executeQuery("SELECT current_setting('transaction_read_only'), "
                                     + "current_setting('transaction_isolation')")) {
                            assertTrue(settings.next());
                            assertEquals("on", settings.getString(1));
                            assertEquals("repeatable read", settings.getString(2));
                        }
                        // Change durable state between the totals and ID queries using a test connection.
                        commitFencedFixture(observer, 3, batch(C, "42", 24, 200));
                    }
                });
            }
        }, "stage1-snapshot-probe");
        OwnerSnapshot snapshot = new PostgresConsumerStore(snapshotProbe, 2).startOwner().snapshot();
        assertEquals(3, snapshot.generation());
        assertEquals(Set.of(A, B, upper), snapshot.eventIds());
        assertEquals(474, vertical(snapshot));
        assertEquals(4, scalar(observer, "SELECT count(*) FROM skitrak.swipe_events"));
        assertEquals(674, scalar(observer, "SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
        System.out.println("PASS: read-only REPEATABLE READ hydration excluded a commit made between the two reads.");
    }

    private static PGSimpleDataSource configure(PGSimpleDataSource source, String application) {
        source.setURL(System.getenv("SKITRAK_V3_TEST_URL"));
        source.setUser("postgres");
        source.setPassword(System.getenv("SKITRAK_V3_TEST_PASSWORD"));
        source.setApplicationName(application);
        source.setConnectTimeout(5);
        source.setSocketTimeout(15);
        return source;
    }

    private static String batch(String id, String skier, int lift, int vertical) {
        return String.format(Locale.ROOT, "[{\"eventId\":\"%s\",\"resortID\":\"1\",\"dayID\":\"017\","
                + "\"skierID\":\"%s\",\"liftID\":\"%d\",\"vertical\":%d,\"time\":10,"
                + "\"timestamp\":\"2099-01-17T09:00:05Z\",\"serverId\":\"synthetic-stage1\"}]",
                id, skier, lift, vertical);
    }

    private static long vertical(OwnerSnapshot snapshot) {
        return snapshot.totals().stream().mapToLong(OwnerSnapshot.SkierTotal::vertical).sum();
    }

    private static void await(CountDownLatch latch, String description) throws SQLException {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) throw new SQLException("Timed out waiting for " + description);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted waiting for " + description, interrupted);
        }
    }

    private static Set<String> writeHoldingCommit(SwipeBatchWriter writer, String batch,
                                                  ThreadLocal<CountDownLatch> gate, CountDownLatch release)
            throws SQLException {
        gate.set(release);
        try { return writer.writeBatch(batch); }
        finally { gate.remove(); }
    }

    private static long scalar(PGSimpleDataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var rows = statement.executeQuery(sql)) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    private static void awaitBlockingTakeover(PGSimpleDataSource observer) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (scalar(observer, "SELECT count(*) FROM pg_stat_activity "
                    + "WHERE application_name = 'stage1-takeover' AND wait_event_type = 'Lock'") == 1) return;
            Thread.sleep(25);
        }
        fail("Ownership transition never waited for a writer lock");
    }

    private static void commitFencedFixture(PGSimpleDataSource source, long generation, String batch) throws SQLException {
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement(); var owner = statement.executeQuery(
                    "SELECT generation FROM skitrak.consumer_owner WHERE singleton FOR SHARE")) {
                assertTrue(owner.next());
                assertEquals(generation, owner.getLong(1));
            }
            try (var statement = connection.prepareStatement("SELECT * FROM skitrak.record_swipes(?::jsonb)")) {
                statement.setString(1, batch);
                try (var inserted = statement.executeQuery()) { assertTrue(inserted.next()); }
            }
            connection.commit();
        }
    }

    private static Connection intercept(Connection connection, BeforeCall before) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[] {Connection.class},
                (proxy, method, args) -> {
                    before.run(connection, method.getName(), args);
                    try { return method.invoke(connection, args); }
                    catch (InvocationTargetException wrapped) { throw wrapped.getCause(); }
                });
    }

    @FunctionalInterface
    private interface BeforeCall {
        void run(Connection connection, String method, Object[] args) throws Exception;
    }
}
