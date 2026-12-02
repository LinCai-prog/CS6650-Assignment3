package skitrak.consumer.v3.leaderboard;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import model.LeaderboardUpdate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.ds.PGSimpleDataSource;
import skitrak.consumer.v3.pipeline.BatchConfig;
import skitrak.consumer.v3.pipeline.BatchWriteResult;
import skitrak.consumer.v3.pipeline.ConsumerPipeline;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Attempt;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Claim;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Outcome;
import skitrak.consumer.v3.pipeline.PipelineConfig;
import skitrak.consumer.v3.rabbitmq.RabbitSwipeIntake;
import skitrak.consumer.v3.storage.PostgresConsumerStore;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static skitrak.consumer.v3.pipeline.BatchWriteResult.Status.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.DeliveryState.*;

@EnabledIfEnvironmentVariable(named = "SKITRAK_V3_TEST_URL", matches = "jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/skitrak_v3_stage1")
class LeaderboardCorrectionPostgresTest {
    private enum Fault { NONE, LOSE_COMMIT_REPLY, REJECT_BEFORE_WRITE }

    @Test
    void definiteFailureCorrectsOnceAndAnEarlierUncertainCommitBlocksCompensation() throws Exception {
        var fault = new AtomicReference<>(Fault.NONE);
        var source = faultyDatabase(fault);
        var owner = new PostgresConsumerStore(source, 2).startOwner();
        long base = owner.snapshot().generation() * LeaderboardUpdate.VERSION_RANGE;
        var published = new LinkedBlockingQueue<LeaderboardUpdate>();
        var writeResults = new LinkedBlockingQueue<BatchWriteResult>();
        var publication = new OrderedPublication(owner.writer()::isActive, published::add, Duration.ofMillis(5));
        var board = new LiveLeaderboard(owner.snapshot().generation(), owner.snapshot().totals(),
                owner.writer()::isActive, publication, Clock.systemUTC());
        var pipeline = pipeline(owner, board, writeResults, ignored -> {});
        try {
            assertTrue(pipeline.openChannel(1, 1));
            fault.set(Fault.LOSE_COMMIT_REPLY);
            receive(pipeline, 1, 100);
            var ambiguous = next(writeResults);
            assertEquals(COMMIT_UNKNOWN, ambiguous.status());
            assertFalse(pipeline.reconcilePermanentFailure(ambiguous));
            assertEquals(ATTACHED, pipeline.deliveryState(1, 1, 1));
            var optimistic = next(published);
            assertEquals(base + 1, optimistic.getVersion());
            assertEquals(List.of(Map.entry("42", 100L)), optimistic.getStandings());

            fault.set(Fault.REJECT_BEFORE_WRITE);
            assertTrue(pipeline.resubmitWrite(ambiguous.attempt().claim()));
            var laterFailure = next(writeResults);
            assertEquals(NOT_COMMITTED, laterFailure.status());
            assertFalse(pipeline.reconcilePermanentFailure(laterFailure));
            assertSame(optimistic, board.snapshot("1", "017"));

            assertTrue(pipeline.resubmitWrite(laterFailure.attempt().claim()));
            assertEquals(ALREADY_PRESENT, next(writeResults).status());
            assertEquals(ACK_READY, pipeline.deliveryState(1, 1, 1));
            assertSame(optimistic, board.snapshot("1", "017"));
            assertFalse(pipeline.reconcilePermanentFailure(laterFailure));

            fault.set(Fault.REJECT_BEFORE_WRITE);
            receive(pipeline, 2, 200);
            var definite = next(writeResults);
            assertEquals(NOT_COMMITTED, definite.status());
            var increase = next(published);
            assertEquals(base + 2, increase.getVersion());
            assertEquals(List.of(Map.entry("42", 300L)), increase.getStandings());

            // The test caller classifies the failure. Stage 6 owns that decision in production.
            assertTrue(pipeline.reconcilePermanentFailure(definite));
            assertFalse(pipeline.reconcilePermanentFailure(definite));
            var correction = next(published);
            assertTrue(correction.isCorrection());
            assertEquals(base + 3, correction.getVersion());
            assertEquals(List.of(Map.entry("42", 100L)), correction.getStandings());
            assertEquals(ATTACHED, pipeline.deliveryState(1, 1, 2));
            assertFalse(pipeline.reconcilePermanentFailure(definite));
            assertFalse(pipeline.resubmitWrite(definite.attempt().claim()));
            assertEquals(1, pipeline.batchMetrics().unresolvedEvents());

            // Simulate the future caller's durable handoff signal for cleanup. No RabbitMQ DLQ is used.
            var handoff = new AtomicReference<Attempt>();
            awaitTrue(() -> (handoff.updateAndGet(previous -> previous != null ? previous
                    : pipeline.beginFailureHandoff(definite.attempt().claim()))) != null);
            assertTrue(pipeline.postOutcome(handoff.get(), Outcome.FAILED_AFTER_DURABLE_HANDOFF));
            awaitTrue(() -> pipeline.deliveryState(1, 1, 2) == ACK_READY);
            assertEquals(0, pipeline.batchMetrics().unresolvedEvents());
            assertSame(correction, board.snapshot("1", "017"));
            assertEquals(3, publication.metrics().generated);
            try (var connection = source.getConnection(); var statement = connection.createStatement();
                 var rows = statement.executeQuery("SELECT count(*), sum(total_vertical) FROM skitrak.skier_daily_totals")) {
                assertTrue(rows.next());
                assertEquals(1, rows.getLong(1));
                assertEquals(100, rows.getLong(2));
            }
            System.out.println("PASS: an uncertain real commit survived a later definite failure, replay confirmed it, and a different permanent failure emitted one newer correction.");
        } finally {
            pipeline.invalidateChannel(1, 1);
            closeWhenDrained(pipeline, publication);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "SKITRAK_STAGE4_RABBIT_TEST", matches = "disposable")
    void rabbitAckWaitsForZeroInsertReplayAndLocalCompletionAfterUncertainCommit() throws Exception {
        var fault = new AtomicReference<>(Fault.NONE);
        var source = faultyDatabase(fault);
        var owner = new PostgresConsumerStore(source, 2).startOwner();
        var published = new LinkedBlockingQueue<LeaderboardUpdate>();
        var writeResults = new LinkedBlockingQueue<BatchWriteResult>();
        var sent = new LinkedBlockingQueue<Long>();
        var replayCompletionEntered = new CountDownLatch(1);
        var releaseReplayCompletion = new CountDownLatch(1);
        var publication = new OrderedPublication(owner.writer()::isActive, published::add, Duration.ofMillis(5));
        var board = new LiveLeaderboard(owner.snapshot().generation(), owner.snapshot().totals(),
                owner.writer()::isActive, publication, Clock.systemUTC());
        var pipeline = pipeline(owner, board, writeResults, result -> {
            if (result.status() == ALREADY_PRESENT) {
                replayCompletionEntered.countDown();
                try {
                    assertTrue(releaseReplayCompletion.await(5, SECONDS), "Replay completion gate timed out");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }
        });
        var factory = new ConnectionFactory();
        factory.setHost("127.0.0.1");
        factory.setPort(Integer.parseInt(System.getenv("RABBITMQ_PORT")));
        factory.setUsername(System.getenv("RABBITMQ_USERNAME"));
        factory.setPassword(System.getenv("RABBITMQ_PASSWORD"));
        factory.setAutomaticRecoveryEnabled(false);
        try (var broker = factory.newConnection(); var publisher = broker.createChannel();
             var intake = new RabbitSwipeIntake(pipeline, () -> {
                 Channel channel = broker.createChannel();
                 return (Channel) Proxy.newProxyInstance(getClass().getClassLoader(),
                         new Class<?>[] {Channel.class}, (proxy, method, args) -> {
                             try {
                                 Object result = method.invoke(channel, args);
                                 if (method.getName().equals("basicAck")) sent.add((long) args[0]);
                                 return result;
                             } catch (InvocationTargetException failure) {
                                 throw failure.getCause();
                             }
                         });
             }, 1, Duration.ofMillis(20), Duration.ofMillis(10))) {
            try {
                publisher.queueDeclare("resort.1", true, false, false, null);
                publisher.confirmSelect();
                intake.start();
                fault.set(Fault.LOSE_COMMIT_REPLY);
                publisher.basicPublish("", "resort.1", null, swipeBody(1, 100));
                publisher.waitForConfirmsOrDie(5000);

                var uncertain = next(writeResults);
                assertEquals(COMMIT_UNKNOWN, uncertain.status());
                assertFalse(pipeline.reconcilePermanentFailure(uncertain));
                var visible = next(published);
                assertEquals(List.of(Map.entry("42", 100L)), visible.getStandings());
                assertEquals(ATTACHED, pipeline.deliveryState(1, 1, 1));
                assertEquals(1, pipeline.batchMetrics().outstandingEvents());
                assertNull(sent.poll(100, MILLISECONDS));

                assertTrue(pipeline.resubmitWrite(uncertain.attempt().claim())); // Explicit test signal.
                assertTrue(replayCompletionEntered.await(5, SECONDS));
                assertEquals(1, pipeline.batchMetrics().alreadyPresentEvents());
                assertEquals(1, pipeline.batchMetrics().outstandingEvents());
                assertEquals(ATTACHED, pipeline.deliveryState(1, 1, 1));
                assertNull(sent.poll(100, MILLISECONDS));
                releaseReplayCompletion.countDown();

                assertEquals(ALREADY_PRESENT, next(writeResults).status());
                assertEquals(1L, next(sent));
                awaitTrue(() -> intake.ackMetrics(1).ackDeliveriesSent == 1);
                assertEquals(0, pipeline.batchMetrics().outstandingEvents());
                assertEquals(0, pipeline.batchMetrics().insertedEvents());
                assertSame(visible, board.snapshot("1", "017"));
                assertEquals(1, publication.metrics().generated);
                try (var connection = source.getConnection(); var statement = connection.createStatement();
                     var totals = statement.executeQuery(
                             "SELECT sum(run_count), sum(total_vertical) FROM skitrak.skier_daily_totals")) {
                    assertTrue(totals.next());
                    assertEquals(1, totals.getLong(1));
                    assertEquals(100, totals.getLong(2));
                }
                System.out.println("PASS: no real RabbitMQ ACK or correction followed an uncertain commit. The zero-insert replay ACKed only after resort completion, without applying another contribution.");
            } finally {
                releaseReplayCompletion.countDown();
            }
        }
        closeWhenDrained(pipeline, publication);
    }

    private static void closeWhenDrained(ConsumerPipeline pipeline, OrderedPublication publication)
            throws InterruptedException {
        awaitTrue(() -> {
            try {
                pipeline.close();
                publication.close();
                return true;
            } catch (IllegalStateException busy) {
                return false;
            }
        });
    }

    private static PGSimpleDataSource faultyDatabase(AtomicReference<Fault> fault) {
        return configure(new PGSimpleDataSource() {
            @Override public Connection getConnection() throws SQLException {
                Connection connection = super.getConnection();
                Fault active = fault.getAndSet(Fault.NONE);
                if (active == Fault.NONE) return connection;
                return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                            if (active == Fault.REJECT_BEFORE_WRITE && method.getName().equals("prepareStatement")
                                    && args[0].toString().contains("skitrak.record_swipes")) {
                                throw new SQLException("Synthetic failure before record_swipes", "22023");
                            }
                            try {
                                Object result = method.invoke(connection, args);
                                if (active == Fault.LOSE_COMMIT_REPLY && method.getName().equals("commit")) {
                                    throw new SQLException("Synthetic lost reply after real commit", "08006");
                                }
                                return result;
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
            }
        });
    }

    private static ConsumerPipeline pipeline(PostgresConsumerStore.StartedOwner owner, LiveLeaderboard board,
                                             LinkedBlockingQueue<BatchWriteResult> writeResults,
                                             Consumer<BatchWriteResult> beforeCompletion) {
        var config = new PipelineConfig(1, 4, 1024, 2, 2, 4, 1, 1, 1, 2, 4, Duration.ofMillis(2));
        return new ConsumerPipeline(config, new BatchConfig(1, Duration.ofHours(1)), owner,
                new ConsumerPipeline.ResortWork() {
                    @Override public void aggregate(Claim claim) { board.aggregate(claim); }
                    @Override public void complete(Claim claim, Outcome outcome) { board.complete(claim, outcome); }
                    @Override public void completeWrite(BatchWriteResult result) {
                        beforeCompletion.accept(result);
                        complete(result.attempt().claim(), result.outcome());
                    }
                    @Override public void afterWriteResult(BatchWriteResult result) { writeResults.add(result); }
                });
    }

    private static <T> T next(LinkedBlockingQueue<T> queue) throws InterruptedException {
        T next = queue.poll(5, SECONDS);
        assertNotNull(next, "Timed out waiting for a result");
        return next;
    }

    private static void receive(ConsumerPipeline pipeline, int number, int vertical) {
        assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(1, 1, number, swipeBody(number, vertical)));
    }

    private static byte[] swipeBody(int number, int vertical) {
        String json = String.format(Locale.ROOT, "{\"eventId\":\"a2da7b4a-91fd-4191-b574-%012d\",\"resortID\":\"1\","
                + "\"dayID\":\"017\",\"skierID\":\"42\",\"liftID\":\"24\",\"vertical\":%d,\"time\":10,"
                + "\"timestamp\":\"2099-01-17T09:00:05Z\",\"serverId\":\"synthetic-correction\"}", number, vertical);
        return json.getBytes(StandardCharsets.UTF_8);
    }

    private static PGSimpleDataSource configure(PGSimpleDataSource source) {
        source.setURL(System.getenv("SKITRAK_V3_TEST_URL"));
        source.setUser("postgres");
        source.setPassword(System.getenv("SKITRAK_V3_TEST_PASSWORD"));
        return source;
    }

    private static void awaitTrue(BooleanSupplier probe) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!probe.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "Timed out waiting for test condition");
            Thread.sleep(5);
        }
    }
}
