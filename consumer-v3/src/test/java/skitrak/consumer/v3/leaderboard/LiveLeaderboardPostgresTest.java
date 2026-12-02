package skitrak.consumer.v3.leaderboard;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.ds.PGSimpleDataSource;
import skitrak.consumer.v3.pipeline.BatchConfig;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Receipt;
import skitrak.consumer.v3.pipeline.PipelineConfig;
import skitrak.consumer.v3.storage.FencedOutException;
import skitrak.consumer.v3.storage.PostgresConsumerStore;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.DeliveryState.*;

@EnabledIfEnvironmentVariable(named = "SKITRAK_V3_TEST_URL", matches = "jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/skitrak_v3_stage1")
class LiveLeaderboardPostgresTest {
    @Test
    void slowInFlightCommitDoesNotBlockLeaderboardOrOrderedPublication() throws Exception {
        var blockNextCommit = new AtomicBoolean();
        var enterCommit = new CountDownLatch(1);
        var releaseCommit = new CountDownLatch(1);
        var database = new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                Connection connection = super.getConnection();
                if (!blockNextCommit.compareAndSet(true, false)) {
                    return connection;
                }
                return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[] {Connection.class}, (proxy, method, arguments) -> {
                            if (method.getName().equals("commit")) {
                                enterCommit.countDown();
                                if (!releaseCommit.await(15, TimeUnit.SECONDS)) {
                                    throw new SQLException("Timed out at the test commit gate");
                                }
                            }
                            try {
                                return method.invoke(connection, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
            }
        };
        database.setURL(System.getenv("SKITRAK_V3_TEST_URL"));
        database.setUser("postgres");
        database.setPassword(System.getenv("SKITRAK_V3_TEST_PASSWORD"));
        var store = new PostgresConsumerStore(database, 2);
        store.startOwner().writer().writeBatch("[" + swipe(1, 100) + "]");
        var owner = store.startOwner();
        long baseVersion = owner.snapshot().generation() * 1_000_000_000L;
        var enterPublisher = new CountDownLatch(1);
        var releasePublisher = new CountDownLatch(1);
        var sent = new ArrayList<Long>();
        var attempts = new AtomicInteger();
        var config = new PipelineConfig(1, 5, 1024, 2, 2, 4, 1, 1, 1, 2, 4, Duration.ofMillis(2));
        var service = new LeaderboardConsumer(config, new BatchConfig(1, Duration.ofHours(1)), owner, update -> {
            synchronized (sent) {
                sent.add(update.getVersion());
            }
            if (attempts.incrementAndGet() == 2) {
                enterPublisher.countDown();
                if (!releasePublisher.await(10, TimeUnit.SECONDS)) throw new IOException("test timed out");
                throw new IOException("synthetic loss of broker confirmation");
            }
        }, Duration.ofMillis(1));
        var pipeline = service.pipeline;
        try {
            assertEquals(baseVersion, service.leaderboard.snapshot("1", "017").getVersion());
            assertEquals(Map.entry("42", 100L), service.leaderboard.snapshot("1", "017").getStandings().get(0));
            assertTrue(pipeline.openChannel(1, 1));
            receive(service, 1, 1, 100);
            awaitTrue(() -> pipeline.deliveryState(1, 1, 1) == ACK_READY);
            assertEquals(0, service.publication.metrics().generated);
            assertTrue(pipeline.retireDelivery(1, 1, 1));
            blockNextCommit.set(true);
            receive(service, 2, 2, 200);
            assertTrue(enterCommit.await(5, TimeUnit.SECONDS));
            assertEquals(1, pipeline.batchMetrics().inFlightEvents());
            receive(service, 3, 3, 300);
            assertTrue(enterPublisher.await(5, TimeUnit.SECONDS));
            assertEquals(2, service.publication.metrics().generated);
            assertEquals(1, service.publication.metrics().confirmed);
            var beforeCommit = service.leaderboard.snapshot("1", "017");
            assertEquals(600, beforeCommit.getStandings().get(0).getValue());
            assertEquals(baseVersion + 2, beforeCommit.getVersion());
            receive(service, 4, 2, 200);
            awaitTrue(() -> pipeline.deliveryState(1, 1, 4) == ATTACHED);
            receive(service, 5, 2, 400);
            awaitTrue(() -> pipeline.deliveryState(1, 1, 5) == CONFLICT);
            awaitTrue(() -> pipeline.batchMetrics().bufferedEvents() == 1);
            assertEquals(1, pipeline.batchMetrics().inFlightEvents());
            assertEquals(2, pipeline.batchMetrics().outstandingEvents());
            assertEquals(2, pipeline.batchMetrics().duplicateDeliveries());
            assertSame(beforeCommit, service.leaderboard.snapshot("1", "017"));
            assertEquals(1, rows(database));
            receive(service, 6, 4, 400);
            pipeline.closeIntake();
            releaseCommit.countDown();
            awaitTrue(() -> pipeline.deliveryState(1, 1, 2) == ACK_READY
                    && pipeline.deliveryState(1, 1, 3) == ACK_READY
                    && pipeline.deliveryState(1, 1, 4) == ACK_READY);
            assertEquals(CONFLICT, pipeline.deliveryState(1, 1, 5));
            assertEquals(HELD, pipeline.deliveryState(1, 1, 6));
            assertEquals(3, rows(database));
            assertEquals(2, pipeline.batchMetrics().confirmedEvents());
            assertSame(beforeCommit, service.leaderboard.snapshot("1", "017"));
            assertEquals(2, service.publication.metrics().generated);
            assertEquals(1, service.publication.metrics().confirmed);
            releasePublisher.countDown();
            awaitTrue(() -> service.publication.metrics().confirmed == 2);
            synchronized (sent) {
                assertEquals(java.util.List.of(baseVersion + 1, baseVersion + 2, baseVersion + 2), sent);
            }
            assertEquals(baseVersion + 2, service.publication.metrics().latestConfirmedVersions.get("1:017"));
            assertEquals(1, service.publication.metrics().failedAttempts);
            System.out.println("PASS: a real transaction waited at the commit gate while live versions advanced and publication progressed. Database completion then finished while the publisher was blocked.");

            var recovered = store.startOwner().snapshot();
            assertEquals(3, recovered.eventIds().size());
            assertEquals(1, recovered.totals().size());
            assertEquals(600, recovered.totals().get(0).vertical());
            System.out.println("PASS: the waiting duplicate and conflicting payload added no vertical or version. Commit preserved the live frame and the next owner recovered 600 feet.");
            assertThrows(FencedOutException.class, () -> owner.writer().writeBatch("[]"));
            assertThrows(IllegalStateException.class, () -> service.leaderboard.snapshot("1", "017"));
            assertThrows(IllegalStateException.class, () -> service.leaderboard.generation());
        } finally {
            releaseCommit.countDown();
            releasePublisher.countDown();
            pipeline.invalidateChannel(1, 1);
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

    private static long rows(PGSimpleDataSource source) throws Exception {
        try (var connection = source.getConnection(); var sql = connection.createStatement();
             var result = sql.executeQuery("SELECT count(*) FROM skitrak.swipe_events")) {
            assertTrue(result.next());
            return result.getLong(1);
        }
    }

    private static void receive(LeaderboardConsumer service, long tag, int event, int vertical) {
        assertEquals(Receipt.HELD, service.pipeline.receive(1, 1, tag,
                swipe(event, vertical).getBytes(StandardCharsets.UTF_8)));
    }

    private static String swipe(int number, int vertical) {
        return String.format(Locale.ROOT, "{\"eventId\":\"a2da7b4a-91fd-4191-b574-%012d\",\"resortID\":\"1\","
                + "\"dayID\":\"017\",\"skierID\":\"42\",\"liftID\":\"24\",\"vertical\":%d,\"time\":10,"
                + "\"timestamp\":\"2099-01-17T09:00:05Z\",\"serverId\":\"synthetic-stage4\"}", number, vertical);
    }

    private static void awaitTrue(BooleanSupplier probe) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!probe.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "Timed out waiting for test condition");
            Thread.sleep(5);
        }
    }
}
