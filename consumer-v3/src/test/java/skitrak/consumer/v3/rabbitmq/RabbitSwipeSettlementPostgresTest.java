package skitrak.consumer.v3.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.ds.PGSimpleDataSource;
import skitrak.consumer.v3.leaderboard.LeaderboardConsumer;
import skitrak.consumer.v3.pipeline.BatchConfig;
import skitrak.consumer.v3.pipeline.PipelineConfig;
import skitrak.consumer.v3.storage.PostgresConsumerStore;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.DeliveryState.ACK_READY;

@EnabledIfEnvironmentVariable(named = "SKITRAK_STAGE4_RABBIT_TEST", matches = "disposable")
@EnabledIfEnvironmentVariable(named = "SKITRAK_V3_TEST_URL",
        matches = "jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/skitrak_v3_stage1")
class RabbitSwipeSettlementPostgresTest {
    @Test
    void cumulativeAckWaitsForEarlierCommitAndChannelLossRedeliversSafely() throws Exception {
        var nextGate = new AtomicReference<CommitGate>();
        var database = configureDatabase(new PGSimpleDataSource() {
            @Override public Connection getConnection() throws SQLException {
                Connection connection = super.getConnection();
                CommitGate gate = Thread.currentThread().getName().startsWith("consumer-v3-writer-")
                        ? nextGate.getAndSet(null) : null;
                if (gate == null) return connection;
                return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                            if (method.getName().equals("commit")) gate.blockCommit();
                            return invoke(connection, method, args);
                        });
            }
        });
        var owner = new PostgresConsumerStore(database, 2).startOwner();
        var config = new PipelineConfig(1, 4, 1024, 4, 4, 8, 1, 1, 2, 2, 4, Duration.ofMillis(2));
        var service = new LeaderboardConsumer(config, new BatchConfig(1, Duration.ofSeconds(1)),
                owner, ignored -> {}, Duration.ofMillis(5));
        var pipeline = service.pipeline;

        var broker = new ConnectionFactory();
        broker.setHost("127.0.0.1");
        broker.setPort(Integer.parseInt(System.getenv("RABBITMQ_PORT")));
        broker.setUsername(System.getenv("RABBITMQ_USERNAME"));
        broker.setPassword(System.getenv("RABBITMQ_PASSWORD"));
        broker.setAutomaticRecoveryEnabled(false);
        var channelNumbers = new AtomicInteger();
        var opened = new LinkedBlockingQueue<Channel>();
        var sent = new LinkedBlockingQueue<Ack>();
        var failed = new LinkedBlockingQueue<Ack>();
        var sending = new LinkedBlockingQueue<Ack>();
        var loseNextAck = new AtomicBoolean();
        var holdNextAck = new AtomicBoolean();
        var releaseAck = new CountDownLatch(1);
        var first = new CommitGate();
        var pending = new CommitGate();
        var prefetchHead = new CommitGate();
        try (var connection = broker.newConnection(); var publisher = connection.createChannel()) {
            publisher.exchangeDeclare("skitrak.exchange", "topic", true);
            publisher.queueDeclare("resort.1", true, false, false, null);
            publisher.queueBind("resort.1", "skitrak.exchange", "resort.1");
            publisher.confirmSelect();

            try (var intake = new RabbitSwipeIntake(pipeline, () -> {
                Channel raw = connection.createChannel();
                int generation = channelNumbers.incrementAndGet();
                opened.add(raw);
                return (Channel) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[] {Channel.class}, (proxy, method, args) -> {
                            if (!method.getName().equals("basicAck")) return invoke(raw, method, args);
                            var ack = new Ack(generation, (long) args[0], (boolean) args[1]);
                            if (loseNextAck.compareAndSet(true, false)) {
                                failed.add(ack);
                                throw new IOException("Synthetic transport error before the ACK frame");
                            }
                            if (holdNextAck.compareAndSet(true, false)) {
                                sending.add(ack);
                                if (!releaseAck.await(10, SECONDS)) throw new IOException("Test ACK gate timed out");
                            }
                            Object result = invoke(raw, method, args);
                            sent.add(ack);
                            return result;
                        });
            }, 2, Duration.ofMillis(40), Duration.ofMillis(10))) {
                try {
                    intake.start();
                    Channel original = next(opened);
                    nextGate.set(first);
                    publish(publisher, 1, 100);
                    assertTrue(first.entered.await(5, SECONDS));
                    publish(publisher, 2, 120);
                    awaitTrue(() -> pipeline.deliveryState(1, 1, 2) == ACK_READY);
                    assertEquals(1, rows(database));
                    assertNull(sent.poll(140, MILLISECONDS), "An ACK crossed the first transaction's gap");
                    var gap = intake.ackMetrics(1);
                    assertTrue(gap.gapOpen);
                    assertTrue(gap.openGapNanos > 0);
                    assertEquals(1, gap.completedUnacknowledged);
                    assertEquals(0.50, gap.prefetchUtilization());
                    first.release.countDown();
                    assertAck(next(sent), 1, 2);
                    awaitTrue(() -> intake.ackMetrics(1).ackFramesSent == 1);
                    var settled = intake.ackMetrics(1);
                    assertFalse(settled.gapOpen);
                    assertEquals(1, settled.resolvedGaps);
                    assertTrue(settled.resolvedGapNanos >= gap.openGapNanos);
                    assertEquals(2.0, settled.averageAckBatchSize());
                    assertEquals(2, rows(database));
                    System.out.println("PASS: real broker tag 2 committed first, and no ACK crossed tag 1. Both were settled by one cumulative frame.");

                    loseNextAck.set(true);
                    publish(publisher, 3, 140);
                    assertAck(next(failed), 1, 3);
                    Channel replacement = next(opened);
                    assertFalse(original.isOpen());
                    assertAck(next(sent), 2, 1);
                    assertEquals(3, rows(database));
                    assertEquals(1, pipeline.batchMetrics().duplicateDeliveries());
                    assertEquals(3, service.publication.metrics().generated);
                    System.out.println("PASS: uncertain ACK closed its channel. RabbitMQ redelivered the committed event on a fresh generation, and replay added no write or version.");

                    nextGate.set(pending);
                    publish(publisher, 4, 160);
                    assertTrue(pending.entered.await(5, SECONDS));
                    replacement.abort();
                    next(opened);
                    awaitTrue(() -> pipeline.batchMetrics().duplicateDeliveries() == 2);
                    assertEquals(1, pipeline.batchMetrics().outstandingEvents());
                    assertEquals(3, rows(database));
                    assertNull(sent.poll(100, MILLISECONDS), "An unresolved redelivery became ACK eligible");
                    pending.release.countDown();
                    assertAck(next(sent), 3, 1);
                    assertEquals(4, rows(database));
                    assertEquals(520, scalar(database, "SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
                    assertEquals(4, pipeline.batchMetrics().confirmedEvents());
                    assertEquals(4, service.publication.metrics().generated);
                    assertEquals(0, publisher.messageCount("resort.1"));
                    System.out.println("PASS: a lost channel redelivered an in-flight event to the same claim. Only the new generation ACKed it after commit.");

                    holdNextAck.set(true);
                    publish(publisher, 5, 180);
                    assertAck(next(sending), 3, 2);
                    publish(publisher, 6, 200);
                    awaitTrue(() -> pipeline.deliveryState(1, 3, 3) == ACK_READY);
                    assertEquals(0, pipeline.batchMetrics().outstandingEvents());
                    assertEquals(6, rows(database));
                    assertNull(pipeline.deliveryState(1, 3, 2)); // Prefix retired before the I/O.
                    assertNull(sent.poll());
                    var stalled = intake.ackMetrics(1);
                    assertEquals(2, stalled.completedUnacknowledged);
                    assertEquals(1, stalled.inFlightAckDeliveries);
                    assertEquals(0.25, stalled.prefetchUtilization());
                    assertFalse(stalled.gapOpen);
                    releaseAck.countDown();
                    assertAck(next(sent), 3, 2);
                    assertAck(next(sent), 3, 3);
                    awaitTrue(() -> intake.ackMetrics(1).ackFramesSent == 5);
                    var drained = intake.ackMetrics(1);
                    assertEquals(6, drained.ackDeliveriesSent);
                    assertEquals(1.2, drained.averageAckBatchSize());
                    assertEquals(0, drained.completedUnacknowledged);
                    assertEquals(0, drained.trackedDeliveries);
                    System.out.println("PASS: ACK metrics distinguished the commit gap from blocked I/O, tracked local prefetch, and counted six deliveries over five ACK frames.");
                    assertEquals(900, scalar(database, "SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
                    System.out.println("PASS: an ACK blocked in the transport while another claim committed, reached ACK_READY and released its permit. Only one ACK was in flight.");

                    nextGate.set(prefetchHead);
                    publish(publisher, 7, 100);
                    assertTrue(prefetchHead.entered.await(5, SECONDS));
                    for (int event = 8; event <= 11; event++) {
                        publish(publisher, event, 100);
                    }
                    awaitTrue(() -> intake.ackMetrics(1).completedUnacknowledged == 3);
                    var full = intake.ackMetrics(1);
                    assertEquals(4, full.prefetch);
                    assertEquals(4, full.trackedDeliveries);
                    assertEquals(1.0, full.prefetchUtilization());
                    assertTrue(full.gapOpen);
                    assertEquals(1, publisher.messageCount("resort.1"));
                    assertEquals(9, rows(database));
                    assertNull(pipeline.deliveryState(1, 3, 8));
                    assertNull(sent.poll(100, MILLISECONDS));
                    prefetchHead.release.countDown();
                    assertAck(next(sent), 3, 5);
                    assertAck(next(sent), 3, 7);
                    assertAck(next(sent), 3, 8);
                    awaitTrue(() -> intake.ackMetrics(1).ackDeliveriesSent == 11);
                    assertEquals(0, publisher.messageCount("resort.1"));
                    assertEquals(0, intake.ackMetrics(1).trackedDeliveries);
                    assertFalse(intake.ackMetrics(1).gapOpen);
                    assertEquals(11, rows(database));
                    assertEquals(1400, scalar(database, "SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
                    System.out.println("PASS: four unsettled deliveries filled actual broker prefetch. Closing the ACK gap freed credit and RabbitMQ delivered the waiting fifth swipe.");
                } finally {
                    first.release.countDown();
                    pending.release.countDown();
                    releaseAck.countDown();
                    prefetchHead.release.countDown();
                }
            }
            // Local pipeline shutdown asserts no claims, channel records, or publication credits leaked.
            awaitTrue(() -> {
                try {
                    service.close();
                    return true;
                } catch (IllegalStateException busy) {
                    return false;
                }
            });
        }
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try { return method.invoke(target, args); }
        catch (InvocationTargetException wrapper) { throw wrapper.getCause(); }
    }

    private static PGSimpleDataSource configureDatabase(PGSimpleDataSource source) {
        source.setURL(System.getenv("SKITRAK_V3_TEST_URL"));
        source.setUser("postgres");
        source.setPassword(System.getenv("SKITRAK_V3_TEST_PASSWORD"));
        return source;
    }

    private static void publish(Channel channel, int event, int vertical) throws Exception {
        String body = String.format(Locale.ROOT, "{\"eventId\":\"a2da7b4a-91fd-4191-b574-%012d\","
                + "\"resortID\":\"1\",\"dayID\":\"017\",\"skierID\":\"%d\",\"liftID\":\"24\",\"vertical\":%d,"
                + "\"time\":10,\"timestamp\":\"2099-01-17T09:00:05Z\",\"serverId\":\"synthetic-stage5\"}",
                event, 40 + event, vertical);
        channel.basicPublish("skitrak.exchange", "resort.1", null, body.getBytes(StandardCharsets.UTF_8));
        channel.waitForConfirmsOrDie(5000);
    }

    private static long rows(PGSimpleDataSource source) throws SQLException {
        return scalar(source, "SELECT count(*) FROM skitrak.swipe_events");
    }

    private static long scalar(PGSimpleDataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var result = statement.executeQuery(sql)) {
            assertTrue(result.next());
            return result.getLong(1);
        }
    }

    private static <T> T next(LinkedBlockingQueue<T> queue) throws InterruptedException {
        T item = queue.poll(5, SECONDS);
        assertNotNull(item, "Timed out waiting for broker or worker observation");
        return item;
    }

    private static void awaitTrue(BooleanSupplier evidence) throws InterruptedException {
        long deadline = System.nanoTime() + SECONDS.toNanos(5);
        while (!evidence.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "Timed out waiting for state transition");
            Thread.sleep(5);
        }
    }

    private static void assertAck(Ack ack, int channelNumber, long tag) {
        assertEquals(channelNumber, ack.channelNumber);
        assertEquals(tag, ack.tag);
        assertTrue(ack.multiple);
    }

    private static final class Ack {
        final int channelNumber;
        final long tag;
        final boolean multiple;

        Ack(int channelNumber, long tag, boolean multiple) {
            this.channelNumber = channelNumber;
            this.tag = tag;
            this.multiple = multiple;
        }
    }

    private static final class CommitGate {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        void blockCommit() throws SQLException, InterruptedException {
            entered.countDown();
            if (!release.await(12, SECONDS)) throw new SQLException("Test commit gate timed out");
        }
    }
}
