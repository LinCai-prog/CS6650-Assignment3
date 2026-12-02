package skitrak.consumer.v3.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.ds.PGSimpleDataSource;
import skitrak.consumer.v3.ConsumerRuntime;
import skitrak.consumer.v3.leaderboard.LeaderboardConsumer;
import skitrak.consumer.v3.pipeline.BatchConfig;
import skitrak.consumer.v3.pipeline.PipelineConfig;
import skitrak.consumer.v3.pipeline.RecoveryConfig;
import skitrak.consumer.v3.storage.FencedOutException;
import skitrak.consumer.v3.storage.PostgresConsumerStore;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "SKITRAK_STAGE4_RABBIT_TEST", matches = "disposable")
@EnabledIfEnvironmentVariable(named = "SKITRAK_V3_TEST_URL",
        matches = "jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/skitrak_v3_stage1")
class RabbitSwipeRestartPostgresTest {
    private static final String QUEUE = "resort.1";
    private static final String EXCHANGE = "skitrak.exchange";
    private static final String BEFORE_ACK = "CHILD_COMMITTED_BEFORE_ACK tag=";
    private static final String DLQ_BEFORE_ACK = "CHILD_CONFIRMED_DLQ_BEFORE_ACK tag=";
    private static final String DLQ = "skitrak.stage6.crash.dlq";
    private static final String ORIGINAL_ID = "a2da7b4a-91fd-4191-b574-000000000001";

    @Test
    void unacknowledgedCommitSurvivesProcessCrashAndTheNextFenceStopsIntakeDuringSettlement() throws Exception {
        var source = database();
        var store = new PostgresConsumerStore(source, 2);
        try (var connection = broker().newConnection(); var publisher = connection.createChannel()) {
            publisher.exchangeDeclare(EXCHANGE, "topic", true);
            publisher.queueDeclare(QUEUE, true, false, false, null);
            publisher.queueBind(QUEUE, EXCHANGE, QUEUE);
            publisher.confirmSelect();
            publish(publisher, ORIGINAL_ID, 200);

            crashBeforeAck(BEFORE_ACK, () -> {
                assertEquals(1, scalar(source, "SELECT count(*) FROM skitrak.swipe_events"));
                assertEquals(200, scalar(source, "SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
            });
            awaitTrue(() -> publisher.consumerCount(QUEUE) == 0 && publisher.messageCount(QUEUE) == 1);
            assertEquals(1, scalar(source, "SELECT count(*) FROM skitrak.swipe_events"));
            System.out.println("PASS: after the child JVM was killed, the broker requeued its committed but unacknowledged delivery.");

            var owner = store.startOwner();
            assertEquals(2, owner.snapshot().generation());
            assertEquals(Set.of(ORIGINAL_ID), owner.snapshot().eventIds());
            var redelivered = new AtomicBoolean();
            var replacementTag = new AtomicLong();
            var beforeSend = new CountDownLatch(1);
            var releaseSend = new CountDownLatch(1);
            try (var service = service(owner)) {
                var recovered = service.leaderboard.snapshot("1", "017");
                assertEquals(2_000_000_000L, recovered.getVersion());
                assertEquals(List.of(Map.entry("42", 200L)), recovered.getStandings());
                try (var intake = new RabbitSwipeIntake(service.pipeline, () -> {
                    Channel channel = connection.createChannel();
                    return intercept(channel, (proxy, method, args) -> {
                        if (method.getName().equals("basicConsume")) {
                            DeliverCallback original = (DeliverCallback) args[2];
                            args[2] = (DeliverCallback) (tag, message) -> {
                                redelivered.set(message.getEnvelope().isRedeliver());
                                original.handle(tag, message);
                            };
                        }
                        if (method.getName().equals("basicAck")) {
                            beforeSend.countDown();
                            assertTrue(releaseSend.await(10, SECONDS), "Restart ACK gate timed out");
                        }
                        Object value = invoke(channel, method, args);
                        if (method.getName().equals("basicAck")) replacementTag.set((long) args[0]);
                        return value;
                    });
                }, 1, Duration.ofMillis(20), Duration.ofMillis(10))) {
                    intake.start();
                    try {
                        assertTrue(beforeSend.await(5, SECONDS));
                        assertEquals(1, intake.ackMetrics(1).inFlightAckDeliveries);
                        assertEquals(0, intake.ackMetrics(1).ackDeliveriesSent);
                        assertEquals(0, service.pipeline.batchMetrics().outstandingEvents());
                        assertSame(recovered, service.leaderboard.snapshot("1", "017"));

                        var successor = store.startOwner();
                        assertEquals(3, successor.snapshot().generation());
                        assertEquals(Set.of(ORIGINAL_ID), successor.snapshot().eventIds());
                        assertThrows(FencedOutException.class, () -> owner.writer().writeBatch("[]"));
                        assertFalse(service.pipeline.isIntakeOpen());
                        assertThrows(IllegalStateException.class, () -> service.leaderboard.snapshot("1", "017"));
                        assertEquals(0, replacementTag.get());
                    } finally {
                        releaseSend.countDown();
                    }
                    awaitTrue(() -> intake.ackMetrics(1).ackDeliveriesSent == 1);
                    assertTrue(redelivered.get());
                    assertEquals(1, replacementTag.get()); // RabbitMQ reused the child's numeric tag.
                    assertEquals(1, service.pipeline.batchMetrics().duplicateDeliveries());
                    assertEquals(0, service.pipeline.batchMetrics().confirmedEvents());
                    assertEquals(0, service.publication.metrics().generated);
                    assertEquals(1, scalar(source, "SELECT count(*) FROM skitrak.swipe_events"));
                    assertEquals(1, scalar(source, "SELECT sum(run_count) FROM skitrak.skier_daily_totals"));
                    assertEquals(200, scalar(source, "SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
                    System.out.println("PASS: the restarted owner ACKed RabbitMQ's redelivery at reused tag 1 with no database write or leaderboard change.");

                    awaitTrue(() -> publisher.consumerCount(QUEUE) == 0);
                    assertFalse(service.pipeline.isIntakeOpen());
                    publish(publisher, "a2da7b4a-91fd-4191-b574-000000000002", 300);
                    awaitTrue(() -> publisher.messageCount(QUEUE) == 1);
                    assertEquals(1, intake.ackMetrics(1).ackDeliveriesSent);
                    assertEquals(1, scalar(source, "SELECT count(*) FROM skitrak.swipe_events"));
                    assertThrows(IllegalStateException.class, () -> service.leaderboard.snapshot("1", "017"));
                    System.out.println("PASS: ownership transferred while the outgoing ACK was held before transmission. The retiring channel settled only the durable replay, cancelled intake, and left the next swipe queued.");
                }
            }
        }
    }

    @Test
    void crashAfterConfirmedDeadLetterCanDuplicateTheDlqRecordWithoutLosingSourceDelivery() throws Exception {
        ConsumerRecoveryPostgresTest.installRejection(ORIGINAL_ID);
        var source = database();
        var store = new PostgresConsumerStore(source, 2);
        try (var connection = broker().newConnection(); var publisher = connection.createChannel()) {
            publisher.exchangeDeclare(EXCHANGE, "topic", true);
            publisher.queueDeclare(QUEUE, true, false, false, null);
            publisher.queueBind(QUEUE, EXCHANGE, QUEUE);
            publisher.confirmSelect();
            publish(publisher, ORIGINAL_ID, 200);
            crashBeforeAck(DLQ_BEFORE_ACK, () -> {
                assertEquals(1, publisher.messageCount(DLQ));
                assertEquals(0, scalar(source, "SELECT count(*) FROM skitrak.swipe_events"));
            }, "dlq");
            awaitTrue(() -> publisher.consumerCount(QUEUE) == 0 && publisher.messageCount(QUEUE) == 1);
            var config = new ConsumerRuntime.Config(limits(), new BatchConfig(1, Duration.ofMillis(20)),
                    RecoveryConfig.defaults(), DLQ, Duration.ofSeconds(2), 1, Duration.ofMillis(20),
                    Duration.ofMillis(10), Duration.ofSeconds(2));
            try (var replacement = ConsumerRuntime.start(store, broker(), config)) {
                awaitTrue(() -> replacement.pipeline().ackMetrics(1).ackDeliveriesSent == 1);
                assertEquals(1, replacement.pipeline().recoveryMetrics().confirmedDeadLetters);
                var first = publisher.basicGet(DLQ, true);
                var second = publisher.basicGet(DLQ, true);
                assertNotNull(first);
                assertNotNull(second);
                assertEquals(ORIGINAL_ID, first.getProps().getMessageId());
                assertEquals(ORIGINAL_ID, second.getProps().getMessageId());
                assertArrayEquals(first.getBody(), second.getBody());
                assertEquals(0, scalar(source, "SELECT count(*) FROM skitrak.swipe_events"));
                assertEquals(0, scalar(source, "SELECT count(*) FROM skitrak.skier_daily_totals"));
                assertEquals(ConsumerRuntime.Shutdown.DRAINED, replacement.shutdown(Duration.ofSeconds(2)));
                assertEquals(0, publisher.messageCount(QUEUE));
                System.out.println("PASS: killing the consumer after confirmed DLQ publication requeued the source. The successor settled it and two persistent DLQ records shared its exact ID and payload.");
            }
        }
    }

    private static void crashBeforeAck(String marker, Action beforeKill, String... arguments) throws Exception {
        Path childLog = Files.createTempFile("skitrak-before-ack-", ".log");
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        try {
            var command = new java.util.ArrayList<>(List.of(java, "-cp", classPath, CrashableConsumer.class.getName()));
            command.addAll(List.of(arguments));
            Process child = new ProcessBuilder(command)
                    .redirectErrorStream(true).redirectOutput(childLog.toFile()).start();
            try {
                awaitTrue(() -> {
                    assertTrue(child.isAlive(), "The child exited before reaching the ACK barrier");
                    return Files.readString(childLog).contains(marker + "1");
                });
                beforeKill.run();
            } finally {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, SECONDS), "The test child did not terminate");
            }
        } finally {
            System.out.print(Files.readString(childLog));
            Files.deleteIfExists(childLog);
        }
    }

    /** The parent kills this JVM with the real broker connection still open and no ACK transmitted. */
    public static final class CrashableConsumer {
        public static void main(String[] args) throws Exception {
            var owner = new PostgresConsumerStore(database(), 2).startOwner();
            boolean dlq = args.length != 0 && args[0].equals("dlq");
            try (var connection = broker().newConnection(); var service = dlq
                    ? new LeaderboardConsumer(limits(), new BatchConfig(1, Duration.ofMillis(20)), owner,
                        ignored -> {}, Duration.ofMillis(5), () -> true, RecoveryConfig.defaults(),
                        new RabbitDeadLetters(connection::createChannel, DLQ, Duration.ofSeconds(2)))
                    : service(owner);
                 var intake = new RabbitSwipeIntake(service.pipeline, () -> {
                    Channel channel = connection.createChannel();
                    return intercept(channel, (proxy, method, arguments) -> {
                        if (method.getName().equals("basicAck")) {
                            System.out.println((dlq ? DLQ_BEFORE_ACK : BEFORE_ACK) + arguments[0]);
                            new CountDownLatch(1).await();
                            throw new AssertionError("ACK barrier unexpectedly opened");
                        }
                        return invoke(channel, method, arguments);
                    });
                 }, 1, Duration.ofMillis(20), Duration.ofMillis(10))) {
                intake.start();
                new CountDownLatch(1).await();
            }
        }
    }

    private static Channel intercept(Channel channel, InvocationHandler action) {
        return (Channel) Proxy.newProxyInstance(channel.getClass().getClassLoader(), new Class<?>[] {Channel.class},
                action);
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException wrapper) {
            throw wrapper.getCause();
        }
    }

    private static LeaderboardConsumer service(PostgresConsumerStore.StartedOwner owner) {
        return new LeaderboardConsumer(limits(), new BatchConfig(1, Duration.ofSeconds(1)),
                owner, ignored -> {}, Duration.ofMillis(5));
    }

    private static PipelineConfig limits() {
        return new PipelineConfig(1, 4, 1024, 4, 4, 8, 1, 1, 1, 2, 4, Duration.ofMillis(2));
    }

    private static PGSimpleDataSource database() {
        var source = new PGSimpleDataSource();
        source.setURL(System.getenv("SKITRAK_V3_TEST_URL"));
        source.setUser("postgres");
        source.setPassword(System.getenv("SKITRAK_V3_TEST_PASSWORD"));
        return source;
    }

    private static ConnectionFactory broker() {
        var factory = new ConnectionFactory();
        factory.setHost("127.0.0.1");
        factory.setPort(Integer.parseInt(System.getenv("RABBITMQ_PORT")));
        factory.setUsername(System.getenv("RABBITMQ_USERNAME"));
        factory.setPassword(System.getenv("RABBITMQ_PASSWORD"));
        factory.setAutomaticRecoveryEnabled(false);
        return factory;
    }

    private static void publish(Channel channel, String id, int vertical) throws Exception {
        String body = String.format(Locale.ROOT, "{\"eventId\":\"%s\",\"resortID\":\"1\",\"dayID\":\"017\","
                + "\"skierID\":\"42\",\"liftID\":\"24\",\"vertical\":%d,\"time\":10,"
                + "\"timestamp\":\"2099-01-17T09:00:05Z\",\"serverId\":\"synthetic-stage5-restart\"}", id, vertical);
        channel.basicPublish(EXCHANGE, QUEUE, null, body.getBytes(StandardCharsets.UTF_8));
        channel.waitForConfirmsOrDie(5000);
    }

    private static long scalar(PGSimpleDataSource source, String sql) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var rows = statement.executeQuery(sql)) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    @FunctionalInterface
    private interface Check { boolean ready() throws Exception; }

    @FunctionalInterface
    private interface Action { void run() throws Exception; }

    private static void awaitTrue(Check check) throws Exception {
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (!check.ready()) {
            assertTrue(System.nanoTime() < deadline, "Timed out waiting for an external state change");
            Thread.sleep(10);
        }
    }
}
