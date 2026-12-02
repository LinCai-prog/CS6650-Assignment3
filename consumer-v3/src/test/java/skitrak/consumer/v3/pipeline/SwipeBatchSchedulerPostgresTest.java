package skitrak.consumer.v3.pipeline;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.PGConnection;
import org.postgresql.ds.PGSimpleDataSource;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Claim;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Outcome;
import skitrak.consumer.v3.storage.FencedOutException;
import skitrak.consumer.v3.storage.PostgresConsumerStore;
import skitrak.consumer.v3.storage.PostgresWriterPool;
import skitrak.consumer.v3.storage.WriteFailureException;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static skitrak.consumer.v3.pipeline.BatchMetrics.Latency.*;
import static skitrak.consumer.v3.pipeline.BatchWriteResult.Status.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.DeliveryState.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipelineTest.*;

@EnabledIfEnvironmentVariable(named = "SKITRAK_V3_TEST_URL", matches = "jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/skitrak_v3_stage1")
class SwipeBatchSchedulerPostgresTest {
    @Test
    void scheduledBatchesUseIndependentFencedConnectionsAndRetainFailedAttempts() throws Exception {
        var observer = configure(new PGSimpleDataSource());
        try (var pool = PostgresWriterPool.open(observer, 2, Duration.ofSeconds(5))) {
            assertEquals(2, pool.getMaximumPoolSize());
            assertEquals(5000, pool.getConnectionTimeout());
            verifyScheduler(pool, observer);
        }
    }

    private void verifyScheduler(HikariDataSource pool, PGSimpleDataSource observer) throws Exception {
        var staged = new CountDownLatch(2);
        var allowCommit = new CountDownLatch(1);
        var loseCommitReply = new AtomicBoolean();
        var rejectStatement = new AtomicBoolean();
        Set<Integer> writerConnections = ConcurrentHashMap.newKeySet();
        var writerSource = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                Connection connection = pool.getConnection();
                if (!Thread.currentThread().getName().startsWith("stage3-postgres-writer")) {
                    return connection;
                }
                int backend = connection.unwrap(PGConnection.class).getBackendPID();
                return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[] {Connection.class}, (proxy, method, arguments) -> {
                            boolean commit = method.getName().equals("commit");
                            if (commit) {
                                writerConnections.add(backend);
                                staged.countDown();
                                await(allowCommit);
                            }
                            if (method.getName().equals("prepareStatement")
                                    && arguments[0].toString().contains("skitrak.record_swipes")
                                    && rejectStatement.compareAndSet(true, false)) {
                                throw new SQLException("Synthetic failure before record_swipes", "22023");
                            }
                            try {
                                Object result = method.invoke(connection, arguments);
                                if (commit && loseCommitReply.compareAndSet(true, false)) {
                                    throw new SQLException("Synthetic lost reply after real commit", "08006");
                                }
                                return result;
                            } catch (InvocationTargetException wrapper) {
                                throw wrapper.getCause();
                            }
                        });
            }
        };
        var owner = new PostgresConsumerStore(writerSource, 2).startOwner();
        var intake = new ManualExecutor();
        var aggregation = new LinkedBlockingQueue<Runnable>();
        var writers = Executors.newFixedThreadPool(2, task -> new Thread(task, "stage3-postgres-writer"));
        var results = new ArrayList<BatchWriteResult>();
        var claims = new HashMap<String, Claim>();
        var config = new PipelineConfig(2, 8, 1024, 8, 8, 16, 2, 2, 2, 2, 1, Duration.ofSeconds(1));
        var pipeline = new ConsumerPipeline(config, owner.snapshot().eventIds(), () -> !owner.writer().isFenced(),
                owner.writer(), new ConsumerPipeline.ResortWork() {
                    @Override public void aggregate(Claim claim) { claims.put(claim.swipe().eventId(), claim); }
                    @Override public void complete(Claim claim, Outcome outcome) { fail("Missing write result"); }
                    @Override public void completeWrite(BatchWriteResult result) { results.add(result); }
                }, ValidatedSwipe::parse, intake, aggregation::add, writers, false,
                new BatchConfig(2, Duration.ofHours(1)), () -> 0L, new SwipeBatchSchedulerTest.TestClock());
        try {
            assertTrue(pipeline.openChannel(1, 1));
            assertTrue(pipeline.openChannel(2, 1));
            receive(pipeline, 1, 1, 1);
            receive(pipeline, 2, 1, 2);
            receive(pipeline, 1, 2, 3);
            receive(pipeline, 2, 2, 4);
            intake.runAll();
            drainUntil(aggregation, () -> claims.size() == 4);
            await(staged);
            assertEquals(2, writerConnections.size());
            assertEquals(4, pipeline.batchMetrics().inFlightEvents());
            assertEquals(0, rowCount(observer));
            assertEquals(ATTACHED, pipeline.deliveryState(1, 1, 1));

            // Enqueue and aggregate a partial batch while both JDBC writers hold their transactions.
            receive(pipeline, 1, 3, 5);
            intake.runAll();
            drainUntil(aggregation, () -> claims.size() == 5);
            assertEquals(1, pipeline.batchMetrics().bufferedEvents());
            assertEquals(4, pipeline.batchMetrics().inFlightEvents());
            assertEquals(5, pipeline.batchMetrics().outstandingEvents());
            allowCommit.countDown();
            drainUntil(aggregation, () -> results.size() == 4);
            assertEquals(Set.of(id(1), id(2), id(3), id(4)),
                    Set.copyOf(results.stream().map(BatchWriteResult::eventId).collect(java.util.stream.Collectors.toList())));
            assertTrue(results.stream().allMatch(result -> result.status() == INSERTED));
            assertEquals(Map.of(2, 2L), pipeline.batchMetrics().batchesBySize());
            assertEquals(4, rowCount(observer));
            assertEquals(4, count(observer, "SELECT sum(run_count) FROM skitrak.skier_daily_totals"));
            assertEquals(800, count(observer, "SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
            System.out.println("PASS: two scheduled transactions used distinct pooled PostgreSQL connections while another reserved write was enqueued.");

            rejectStatement.set(true);
            receive(pipeline, 2, 3, 6);
            intake.runAll();
            drainUntil(aggregation, () -> results.size() == 6);
            assertStatus(results, 4, 6, NOT_COMMITTED);
            assertInstanceOf(WriteFailureException.class, results.get(4).failure());
            assertEquals("22023", results.get(4).failure().getSQLState());
            assertEquals(4, rowCount(observer));
            assertEquals(2, pipeline.batchMetrics().unresolvedEvents());
            assertEquals(ATTACHED, pipeline.deliveryState(1, 1, 3));

            loseCommitReply.set(true);
            assertTrue(pipeline.resubmitWrite(claims.get(id(5))));
            assertTrue(pipeline.resubmitWrite(claims.get(id(6))));
            drainUntil(aggregation, () -> results.size() == 8);
            assertStatus(results, 6, 8, COMMIT_UNKNOWN);
            assertEquals(6, rowCount(observer));
            assertEquals(2, pipeline.batchMetrics().unresolvedEvents());
            assertEquals(ATTACHED, pipeline.deliveryState(2, 1, 3));

            assertTrue(pipeline.resubmitWrite(claims.get(id(5))));
            assertTrue(pipeline.resubmitWrite(claims.get(id(6))));
            drainUntil(aggregation, () -> results.size() == 10);
            assertStatus(results, 8, 10, ALREADY_PRESENT);
            assertEquals(6, rowCount(observer));
            assertEquals(6, count(observer, "SELECT sum(run_count) FROM skitrak.skier_daily_totals"));
            assertEquals(1200, count(observer, "SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
            assertEquals(ACK_READY, pipeline.deliveryState(1, 1, 3));
            assertEquals(0, pipeline.batchMetrics().unresolvedEvents());
            assertEquals(6, pipeline.batchMetrics().confirmedEvents());
            assertEquals(2, pipeline.batchMetrics().alreadyPresentEvents());
            System.out.println("PASS: pre-commit failure retained claims; lost commit reply remained unresolved; zero-insert replay confirmed six runs and 1200 vertical without reapplying.");

            var successor = new PostgresConsumerStore(observer, 2).startOwner();
            assertEquals(owner.snapshot().generation() + 1, successor.snapshot().generation());
            assertEquals(Set.of(id(1), id(2), id(3), id(4), id(5), id(6)), successor.snapshot().eventIds());
            receive(pipeline, 1, 4, 7);
            receive(pipeline, 2, 4, 8);
            intake.runAll();
            drainUntil(aggregation, () -> results.size() == 12);
            assertStatus(results, 10, 12, OWNERSHIP_LOST);
            assertInstanceOf(FencedOutException.class, results.get(10).failure());
            assertEquals("SK001", results.get(11).failure().getSQLState());
            assertTrue(owner.writer().isFenced());
            assertFalse(pipeline.isIntakeOpen());
            assertFalse(pipeline.resubmitWrite(claims.get(id(7))));
            assertEquals(ATTACHED, pipeline.deliveryState(1, 1, 4));
            assertEquals(2, pipeline.batchMetrics().unresolvedEvents());
            assertEquals(6, rowCount(observer));
            var timings = pipeline.batchMetrics().timings();
            assertEquals(6, timings.get(CONNECTION_ACQUISITION).samples());
            assertEquals(6, timings.get(TRANSACTION).samples());
            assertTrue(timings.get(TRANSACTION).totalNanos() > 0);
            System.out.println("PASS: a stale writer posted ownership loss, retained both claims, and inserted no rows. JDBC checkout and transaction samples were distinct.");
        } finally {
            allowCommit.countDown();
            writers.shutdown();
            assertTrue(writers.awaitTermination(10, SECONDS));
        }
    }

    private static void assertStatus(List<BatchWriteResult> results, int from, int to, BatchWriteResult.Status status) {
        List<BatchWriteResult> batch = results.subList(from, to);
        assertTrue(batch.stream().allMatch(result -> result.status() == status));
        assertEquals(batch.get(0).batchNumber(), batch.get(1).batchNumber());
        assertEquals(Set.of(1, 2), Set.of(batch.get(0).position(), batch.get(1).position()));
    }

    private static PGSimpleDataSource configure(PGSimpleDataSource source) {
        source.setURL(System.getenv("SKITRAK_V3_TEST_URL"));
        source.setUser("postgres");
        source.setPassword(System.getenv("SKITRAK_V3_TEST_PASSWORD"));
        source.setConnectTimeout(5);
        source.setSocketTimeout(15);
        return source;
    }

    private static void receive(ConsumerPipeline pipeline, int resort, long tag, int event) {
        var body = replace(message(resort, event), "\"42\"", "\"" + (100 + event) + "\"");
        assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(resort, 1, tag, body));
    }

    private static void drainUntil(LinkedBlockingQueue<Runnable> queue, BooleanSupplier done) throws InterruptedException {
        while (!done.getAsBoolean()) {
            Runnable task = queue.poll(5, SECONDS);
            assertNotNull(task, "Timed out waiting for an aggregation or completion task");
            task.run();
        }
    }

    private static long rowCount(PGSimpleDataSource source) throws SQLException {
        return count(source, "SELECT count(*) FROM skitrak.swipe_events");
    }

    private static long count(PGSimpleDataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var rows = statement.executeQuery(sql)) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }
}
