package skitrak.consumer.v3.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.ds.PGSimpleDataSource;
import skitrak.consumer.v3.ConsumerRuntime;
import skitrak.consumer.v3.leaderboard.LeaderboardConsumer;
import skitrak.consumer.v3.pipeline.BatchConfig;
import skitrak.consumer.v3.pipeline.BatchMetrics.Trigger;
import skitrak.consumer.v3.pipeline.PipelineConfig;
import skitrak.consumer.v3.pipeline.RecoveryConfig;
import skitrak.consumer.v3.storage.PostgresConsumerStore;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.DeliveryState.ATTACHED;

@EnabledIfEnvironmentVariable(named = "SKITRAK_STAGE4_RABBIT_TEST", matches = "disposable")
@EnabledIfEnvironmentVariable(named = "SKITRAK_V3_TEST_URL",
        matches = "jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/skitrak_v3_stage1")
class ConsumerRecoveryPostgresTest {
    private static final String SOURCE = "resort.1";
    private static final String DEAD_LETTER = "skitrak.stage6.dlq";
    private static final Duration QUICK = Duration.ofMillis(20);

    @Test
    void uncertainCommitRetriesAndOnlyOneWriterProbesTheOpenCircuit() throws Exception {
        var calls = new AtomicInteger();
        var probeEntered = new CountDownLatch(1);
        var releaseProbe = new CountDownLatch(1);
        var freshWriteEntered = new CountDownLatch(1);
        var releaseFreshWrite = new CountDownLatch(1);
        var faulted = source((connection, method, args, first) -> {
            if (isWrite(method, args)) {
                int call = calls.incrementAndGet();
                first.set(call == 1);
                if (call == 2) {
                    probeEntered.countDown();
                    assertTrue(releaseProbe.await(8, SECONDS));
                }
                if (call == 3) {
                    freshWriteEntered.countDown();
                    assertTrue(releaseFreshWrite.await(8, SECONDS));
                }
            }
            Object result = invoke(connection, method, args);
            if (method.getName().equals("commit") && first.getAndSet(false)) {
                throw new SQLException("Injected lost reply after a real commit", "08006");
            }
            return result;
        });
        var factory = factory();
        var recovery = new RecoveryConfig(QUICK, Duration.ofMillis(100), 1, Duration.ofSeconds(1));
        try (var broker = factory.newConnection(); var publisher = sourceQueue(broker);
             var runtime = ConsumerRuntime.start(store(faulted), factory, config(1, QUICK, recovery))) {
            try {
                publish(publisher, swipe(1));
                await(() -> runtime.pipeline().recoveryMetrics().circuitState.equals("OPEN"));
                publish(publisher, swipe(2));
                await(() -> runtime.pipeline().ackMetrics(1).trackedDeliveries == 2);
                assertEquals(1, runtime.pipeline().batchMetrics().outstandingEvents());
                assertEquals(1, calls.get());
                assertEquals(1, scalar("SELECT count(*) FROM skitrak.swipe_events"));
                assertEquals(0, runtime.pipeline().ackMetrics(1).ackDeliveriesSent);
                assertTrue(probeEntered.await(8, SECONDS));
                assertEquals("HALF_OPEN", runtime.pipeline().recoveryMetrics().circuitState);
                assertEquals(2, calls.get());
                assertEquals(1, runtime.pipeline().batchMetrics().outstandingEvents());
                assertEquals(0, runtime.pipeline().ackMetrics(1).ackDeliveriesSent);
                releaseProbe.countDown();
                assertTrue(freshWriteEntered.await(8, SECONDS));
                await(() -> runtime.pipeline().ackMetrics(1).ackDeliveriesSent == 1);
                assertEquals("HALF_OPEN", runtime.pipeline().recoveryMetrics().circuitState);
                assertEquals(1, runtime.pipeline().batchMetrics().alreadyPresentEvents());
                assertEquals(0, runtime.pipeline().batchMetrics().insertedEvents());
                assertEquals(1, runtime.pipeline().recoveryMetrics().confirmedRecoveryProbes);
            } finally {
                releaseProbe.countDown();
                releaseFreshWrite.countDown();
            }
            await(() -> runtime.pipeline().ackMetrics(1).ackDeliveriesSent == 2);
            assertEquals(3, calls.get());
            assertEquals(1, runtime.pipeline().batchMetrics().insertedEvents());
            assertEquals(1, runtime.pipeline().batchMetrics().alreadyPresentEvents());
            assertEquals(1, runtime.pipeline().recoveryMetrics().writeRetries);
            assertEquals(1, runtime.pipeline().recoveryMetrics().circuitOpens);
            assertEquals(0, runtime.pipeline().recoveryMetrics().delayedRetries);
            assertEquals("CLOSED", runtime.pipeline().recoveryMetrics().circuitState);
            assertEquals(2, scalar("SELECT sum(run_count) FROM skitrak.skier_daily_totals"));
            assertEquals(200, scalar("SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
            assertEquals(ConsumerRuntime.Shutdown.DRAINED, runtime.shutdown(Duration.ofSeconds(4)));
            System.out.println("PASS: a real lost commit reply retained its permit. OPEN parked a fresh delivery, a fenced recovery write committed, and the zero-insert replay settled without closing HALF_OPEN. The next real insert closed the breaker.");
        }
    }

    @Test
    void confirmedTransientRollbackRetriesButAConfigurationErrorStopsIntake() throws Exception {
        var fault = new java.util.concurrent.atomic.AtomicReference<>("40001");
        var retries = new AtomicInteger();
        var returning = new CountDownLatch(1);
        var allowReturn = new CountDownLatch(1);
        var returned = new AtomicBoolean();
        var faulted = source((connection, method, args, writing) -> {
            if (isWrite(method, args)) {
                if (retries.incrementAndGet() > 1) assertTrue(returned.get());
                String state = fault.getAndSet(null);
                if (state != null) {
                    writing.set(state.equals("40001"));
                    throw new SQLException("Injected failure before record_swipes", state);
                }
            }
            if (method.getName().equals("close") && writing.getAndSet(false)) {
                returning.countDown();
                assertTrue(allowReturn.await(5, SECONDS));
                Object value = invoke(connection, method, args);
                returned.set(true);
                return value;
            }
            return invoke(connection, method, args);
        });
        var factory = factory();
        try (var observer = factory.newConnection(); var publisher = sourceQueue(observer);
             var runtime = ConsumerRuntime.start(store(faulted), factory, config(1, QUICK, recovery()))) {
            publish(publisher, swipe(1));
            try {
                assertTrue(returning.await(5, SECONDS));
                assertEquals(0, runtime.pipeline().recoveryMetrics().backoffSamples);
                assertEquals(1, retries.get());
            } finally {
                allowReturn.countDown();
            }
            await(() -> runtime.pipeline().ackMetrics(1).ackDeliveriesSent == 1);
            assertEquals(2, retries.get());
            assertEquals(1, runtime.pipeline().recoveryMetrics().writeRetries);
            assertEquals(1, runtime.pipeline().batchMetrics().insertedEvents());
            assertEquals(0, runtime.pipeline().batchMetrics().alreadyPresentEvents());

            fault.set("42501");
            publish(publisher, swipe(2));
            await(() -> !runtime.pipeline().isIntakeOpen());
            assertNotNull(runtime.pipeline().failure());
            assertEquals(3, retries.get());
            assertEquals(1, runtime.pipeline().recoveryMetrics().writeRetries);
            assertEquals(0, runtime.pipeline().recoveryMetrics().confirmedDeadLetters);
            assertEquals(1, runtime.pipeline().ackMetrics(1).ackDeliveriesSent);
            assertEquals(ConsumerRuntime.Shutdown.DEADLINE, runtime.shutdown(Duration.ofMillis(50)));
            await(() -> publisher.consumerCount(SOURCE) == 0 && publisher.messageCount(SOURCE) == 1);
            assertEquals(1, scalar("SELECT count(*) FROM skitrak.swipe_events"));
            System.out.println("PASS: JDBC closed before a serialization rollback entered backoff, then the retry inserted once. A permission failure closed intake and returned the unacknowledged message at shutdown.");
        }
    }

    @Test
    void databaseOutageExhaustsAllClaimsAndIndependentProbeRestartsProcessing() throws Exception {
        var factory = factory();
        var database = source(null);
        var admin = source(null);
        admin.setDatabaseName("postgres");
        var limits = new PipelineConfig(2, 4, 1024, 3, 3, 6, 1, 1, 2, 2, 8, Duration.ofMillis(2));
        var recovery = new RecoveryConfig(QUICK, Duration.ofMillis(100), 1,
                Duration.ofMillis(75), 6, Duration.ofMillis(450));
        var config = new ConsumerRuntime.Config(limits, new BatchConfig(2, Duration.ofSeconds(1)), recovery,
                DEAD_LETTER, Duration.ofSeconds(2), 4, QUICK, QUICK, Duration.ofMillis(100));
        try (var observer = factory.newConnection(); var publisher = sourceQueue(observer);
             var maintenance = admin.getConnection(); var sql = maintenance.createStatement();
             var runtime = ConsumerRuntime.start(store(database), factory, config)) {
            publisher.queueDeclare("resort.2", true, false, false, null);
            var pipeline = runtime.pipeline();
            try {
                sql.execute("ALTER DATABASE skitrak_v3_stage1 ALLOW_CONNECTIONS false");
                publish(publisher, swipe(1));
                publish(publisher, swipe(2));
                await(() -> pipeline.recoveryMetrics().exhaustedClaims == 2);
                var paused = pipeline.recoveryMetrics();
                assertTrue(paused.failedRecoveryProbes >= 2);
                assertEquals(2, paused.writeAttempts);
                assertEquals(0, paused.writeRetries);
                assertEquals(0, paused.delayedRetries);
                assertEquals(2, paused.unresolvedEvents);
                assertEquals(2, paused.backoffSamples);
                assertTrue(paused.oldestUnresolvedNanos >= Duration.ofMillis(450).toNanos());
                assertEquals(0, pipeline.ackMetrics(1).ackDeliveriesSent);
                assertTrue(pipeline.exhaustedClaims().stream().allMatch(claim -> claim.attempts == 1));
                assertEquals(2, pipeline.batchMetrics().outstandingEvents());
            } finally {
                sql.execute("ALTER DATABASE skitrak_v3_stage1 ALLOW_CONNECTIONS true");
            }

            await(() -> pipeline.recoveryMetrics().awaitingRealBatch
                    && pipeline.recoveryMetrics().presenceAbsences == 2);
            assertEquals(1, scalar("SELECT last_generation FROM skitrak.consumer_recovery_probe"));
            assertEquals(1, pipeline.recoveryMetrics().confirmedRecoveryProbes);
            assertEquals("HALF_OPEN", pipeline.recoveryMetrics().circuitState);
            assertEquals(2, pipeline.recoveryMetrics().writeAttempts);
            assertEquals(0, scalar("SELECT count(*) FROM skitrak.swipe_events"));
            publish(publisher, "resort.2", swipe(3, 2));
            await(() -> pipeline.ackMetrics(2).ackDeliveriesSent == 1);
            assertEquals("CLOSED", pipeline.recoveryMetrics().circuitState);
            assertEquals(1L, pipeline.batchMetrics().batchesByTrigger().get(Trigger.RECOVERY));
            assertEquals(2, pipeline.recoveryMetrics().exhaustedClaims);
            assertEquals(0, pipeline.recoveryMetrics().presenceConfirmations);
            assertEquals(0, pipeline.ackMetrics(1).ackDeliveriesSent);
            assertEquals(1, scalar("SELECT count(*) FROM skitrak.swipe_events"));
            publish(publisher, "resort.2", swipe(4, 2));
            await(() -> pipeline.ackMetrics(2).ackDeliveriesSent == 2);
            assertEquals(2, scalar("SELECT sum(run_count) FROM skitrak.skier_daily_totals"));

            await(() -> pipeline.authorizeExhaustedReplay(eventId(1)));
            assertFalse(pipeline.authorizeExhaustedReplay(eventId(1)));
            await(() -> pipeline.ackMetrics(1).ackDeliveriesSent == 1);
            assertEquals(5, pipeline.recoveryMetrics().writeAttempts);
            assertEquals(1, pipeline.recoveryMetrics().writeRetries);
            assertEquals(1, pipeline.recoveryMetrics().authorizedReplayAttempts);
            assertEquals(1, pipeline.recoveryMetrics().exhaustedClaims);
            assertEquals(eventId(2), pipeline.exhaustedClaims().get(0).eventId);
            assertEquals(1, pipeline.exhaustedClaims().get(0).attempts);
            assertEquals(ConsumerRuntime.Shutdown.DEADLINE, runtime.shutdown(Duration.ofMillis(75)));
            await(() -> publisher.consumerCount(SOURCE) == 0 && publisher.messageCount(SOURCE) == 1);
            System.out.println("PASS: PostgreSQL refused actual connections past both claim deadlines. Breaker waits used no write attempts. A committed independent probe admitted one fresh real batch; absent claims stayed unresolved, and one authorized replay preserved the other claim's budget.");
        }
    }

    @Test
    void positiveExactLookupSettlesExhaustedUncertainCommitWithoutAnotherWrite() throws Exception {
        var faulted = source((connection, method, args, writing) -> {
            if (isWrite(method, args)) writing.set(true);
            Object result = invoke(connection, method, args);
            if (method.getName().equals("commit") && writing.getAndSet(false)) {
                throw new SQLException("Injected lost reply after committed swipe", "08006");
            }
            return result;
        });
        var factory = factory();
        var recovery = new RecoveryConfig(QUICK, Duration.ofMillis(100), 3, Duration.ofMillis(100),
                1, Duration.ofSeconds(5));
        try (var observer = factory.newConnection(); var publisher = sourceQueue(observer);
             var runtime = ConsumerRuntime.start(store(faulted), factory, config(1, QUICK, recovery))) {
            publish(publisher, swipe(1));
            var pipeline = runtime.pipeline();
            await(() -> pipeline.ackMetrics(1).ackDeliveriesSent == 1);
            var metrics = pipeline.recoveryMetrics();
            assertEquals(1, metrics.retryExhaustions);
            assertEquals(1, metrics.writeAttempts);
            assertEquals(0, metrics.writeRetries);
            assertEquals(1, metrics.presenceConfirmations);
            assertEquals(0, metrics.exhaustedClaims);
            assertEquals(0, metrics.confirmedDeadLetters);
            assertEquals(0, pipeline.batchMetrics().outstandingEvents());
            assertEquals(1, scalar("SELECT sum(run_count) FROM skitrak.skier_daily_totals"));
            assertEquals(100, scalar("SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
            System.out.println("PASS: an exhausted uncertain commit settled only after an exact durable lookup. One transaction inserted the swipe; no retry or DLQ ran and the lifecycle permit was returned.");
        }
    }

    @Test
    void absentLookupKeepsExhaustedClaimWhileEarlierTransactionCanStillCommit() throws Exception {
        var firstWrite = new AtomicBoolean(true);
        var delayedCommit = new java.util.concurrent.atomic.AtomicReference<Connection>();
        var faulted = source((connection, method, args, writing) -> {
            if (isWrite(method, args) && firstWrite.getAndSet(false)) writing.set(true);
            if (writing.get()) {
                if (method.getName().equals("commit")) {
                    delayedCommit.set(connection);
                    throw new SQLException("Injected loss of control of an outstanding transaction", "08006");
                }
                if (method.getName().equals("rollback") || method.getName().equals("close")) return null;
            }
            return invoke(connection, method, args);
        });
        var factory = factory();
        var recovery = new RecoveryConfig(QUICK, Duration.ofMillis(100), 3, Duration.ofMillis(100),
                1, Duration.ofSeconds(5));
        try (var observer = factory.newConnection(); var publisher = sourceQueue(observer);
             var runtime = ConsumerRuntime.start(store(faulted), factory, config(1, QUICK, recovery))) {
            var pipeline = runtime.pipeline();
            publish(publisher, swipe(1));
            await(() -> pipeline.recoveryMetrics().presenceAbsences == 1);
            assertEquals(1, pipeline.exhaustedClaims().get(0).attempts);
            assertTrue(pipeline.exhaustedClaims().get(0).commitUncertain);
            assertEquals(1, pipeline.batchMetrics().outstandingEvents());
            assertEquals(0, pipeline.ackMetrics(1).ackDeliveriesSent);
            assertEquals(0, pipeline.recoveryMetrics().confirmedDeadLetters);
            assertEquals(0, scalar("SELECT count(*) FROM skitrak.swipe_events"));
            try (var connection = delayedCommit.getAndSet(null)) {
                assertNotNull(connection);
                connection.commit();
            }

            assertEquals(1, pipeline.recoveryMetrics().writeAttempts);
            assertEquals(0, pipeline.ackMetrics(1).ackDeliveriesSent);
            assertTrue(pipeline.authorizeExhaustedReplay(eventId(1)));
            await(() -> pipeline.ackMetrics(1).ackDeliveriesSent == 1);
            assertEquals(2, pipeline.recoveryMetrics().writeAttempts);
            assertEquals(1, pipeline.recoveryMetrics().authorizedReplayAttempts);
            assertEquals(1, pipeline.batchMetrics().alreadyPresentEvents());
            assertEquals(1, scalar("SELECT sum(run_count) FROM skitrak.skier_daily_totals"));
            System.out.println("PASS: an exact lookup missed a swipe still held by an earlier real PostgreSQL transaction. The claim remained unresolved until that transaction committed and one explicitly authorized zero-insert replay settled it.");
        } finally {
            var left = delayedCommit.getAndSet(null);
            if (left != null) left.close();
        }
    }

    @Test
    void permanentRollbackIsCorrectedAndSourceAckWaitsForAConfirmedDeadLetter() throws Exception {
        installRejection(eventId(1));
        var factory = factory();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var sends = new AtomicInteger();
        var removeBeforePublish = new AtomicBoolean(true);
        var retryFirstWrite = new AtomicBoolean(true);
        var writerSource = source((connection, method, args, writing) -> {
            if (isWrite(method, args) && retryFirstWrite.getAndSet(false)) {
                throw new SQLException("Injected serialization rollback before the first write", "40001");
            }
            return invoke(connection, method, args);
        });
        try (var connection = factory.newConnection(); var publisher = sourceQueue(connection);
             var admin = connection.createChannel()) {
            publisher.queueDeclare("resort.2", true, false, false, null);
            var dlq = new RabbitDeadLetters(() -> {
                Channel channel = connection.createChannel();
                return (Channel) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { Channel.class },
                        (proxy, method, args) -> {
                            if (method.getName().equals("basicPublish") && removeBeforePublish.getAndSet(false)) {
                                admin.queueDelete(DEAD_LETTER);
                            }
                            return invoke(channel, method, args);
                        });
            }, DEAD_LETTER, Duration.ofSeconds(2));
            var config = new PipelineConfig(2, 4, 1024, 4, 4, 8, 1, 1, 2, 2, 8, Duration.ofMillis(2));
            var retry = new RecoveryConfig(Duration.ofNanos(1), Duration.ofNanos(1), 2, Duration.ofMillis(100));
            var service = new LeaderboardConsumer(config, new BatchConfig(3, Duration.ofSeconds(2)),
                    store(writerSource).startOwner(), update -> {}, QUICK, () -> true, retry,
                    letter -> {
                        if (sends.incrementAndGet() > 1 && eventId(1).equals(letter.eventId)) {
                            entered.countDown();
                            assertTrue(release.await(8, SECONDS));
                        }
                        dlq.publish(letter);
                    });
            try (var intake = new RabbitSwipeIntake(service.pipeline, connection::createChannel, 2, QUICK, QUICK)) {
                try {
                    intake.start();
                    publish(publisher, swipe(1));
                    publish(publisher, swipe(2));
                    publisher.basicPublish("", "resort.2", null, swipe(3, 2));
                    publisher.waitForConfirmsOrDie(5000);
                    assertTrue(entered.await(8, SECONDS));
                    await(() -> service.pipeline.batchMetrics().insertedEvents() == 2
                            && service.pipeline.batchMetrics().outstandingEvents() == 1
                            && intake.ackMetrics(2).ackDeliveriesSent == 1);
                    assertEquals(ATTACHED, service.pipeline.deliveryState(1, 1, 1));
                    assertEquals(0, intake.ackMetrics(1).ackDeliveriesSent);
                    assertEquals(1, service.pipeline.batchMetrics().outstandingEvents());
                    assertEquals(1, service.pipeline.recoveryMetrics().deadLetterFailures);
                    assertEquals(0, service.pipeline.recoveryMetrics().circuitOpens);
                    assertEquals(Map.of(3, 2L, 2, 1L), service.pipeline.batchMetrics().batchesBySize());
                    assertEquals(Map.entry("42", 100L), service.leaderboard.snapshot("1", "017").getStandings().get(0));
                    assertEquals(Map.entry("42", 100L), service.leaderboard.snapshot("2", "017").getStandings().get(0));
                    assertEquals(4, service.publication.metrics().generated);
                    release.countDown();

                    await(() -> intake.ackMetrics(1).ackDeliveriesSent == 2);
                    var rejected = publisher.basicGet(DEAD_LETTER, true);
                    assertNotNull(rejected);
                    assertEquals(eventId(1), rejected.getProps().getMessageId());
                    assertEquals(2, rejected.getProps().getDeliveryMode());
                    assertArrayEquals(swipe(1), rejected.getBody());
                    var headers = rejected.getProps().getHeaders();
                    assertEquals("resort.1", headers.get("source-queue").toString());
                    assertEquals("Invalid or missing timestamp in A2 swipe at array position 2",
                            headers.get("failure-reason").toString());
                    assertEquals("22023", headers.get("failure-sql-state").toString());
                    assertEquals(2L, headers.get("db-write-attempts"));
                    assertEquals(1L, headers.get("db-write-retries"));
                    assertEquals(2L, headers.get("dlq-publish-attempt"));
                    assertEquals(0, service.pipeline.batchMetrics().outstandingEvents());
                    assertEquals(5, service.pipeline.recoveryMetrics().writeRetries);
                    assertEquals(2, scalar("SELECT sum(run_count) FROM skitrak.skier_daily_totals"));
                    assertEquals(200, scalar("SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));

                    byte[] malformed = "malformed".getBytes(StandardCharsets.UTF_8);
                    publish(publisher, malformed);
                    await(() -> intake.ackMetrics(1).ackDeliveriesSent == 3);
                    var invalid = publisher.basicGet(DEAD_LETTER, true);
                    assertNotNull(invalid);
                    assertArrayEquals(malformed, invalid.getBody());
                    assertEquals(0L, invalid.getProps().getHeaders().get("db-write-attempts"));
                    assertEquals(0L, invalid.getProps().getHeaders().get("db-write-retries"));
                    assertEquals(1L, invalid.getProps().getHeaders().get("dlq-publish-attempt"));
                    assertEquals(2, service.pipeline.recoveryMetrics().confirmedDeadLetters);
                    assertEquals(0, publisher.messageCount(SOURCE));
                    System.out.println("PASS: two valid siblings committed exactly once across resorts. Resort 2 ACKed before resort 1's DLQ gap closed. The routed persistent DLQ record retained its original ID and payload, PostgreSQL reason and SQLSTATE, two write attempts, one write retry, and publish attempt two.");
                } finally {
                    release.countDown();
                }
            } finally {
                if (service.pipeline.readyToCloseChannels()) service.close();
                else {
                    service.pipeline.abort();
                    service.publication.abort();
                }
            }
        }
    }

    static void installRejection(String eventId) throws SQLException {
        // Insert a synthetic deterministic validation fault before the real SQL writer's first mutation.
        try (var connection = source(null).getConnection(); var sql = connection.createStatement()) {
            sql.execute("ALTER FUNCTION skitrak.record_swipes(jsonb) RENAME TO recovery_fixture_original");
            sql.execute("CREATE FUNCTION skitrak.record_swipes(events jsonb) RETURNS SETOF text LANGUAGE plpgsql AS $$ "
                    + "DECLARE bad_position bigint; BEGIN SELECT position INTO bad_position "
                    + "FROM jsonb_array_elements(events) WITH ORDINALITY AS item(payload, position) "
                    + "WHERE payload->>'eventId' = '" + eventId + "'; "
                    + "IF FOUND THEN RAISE EXCEPTION 'Invalid or missing timestamp in A2 swipe at array position %', "
                    + "bad_position USING ERRCODE = '22023'; END IF; "
                    + "RETURN QUERY SELECT * FROM skitrak.recovery_fixture_original(events); END; $$");
        }
    }

    @Test
    void runtimeReopensAWholeConnectionAndForceFlushesOnGracefulShutdown() throws Exception {
        var opened = new LinkedBlockingQueue<com.rabbitmq.client.Connection>();
        var runtimeFactory = configure(new ConnectionFactory() {
            @Override public com.rabbitmq.client.Connection newConnection(String name)
                    throws java.io.IOException, java.util.concurrent.TimeoutException {
                var connection = super.newConnection(name);
                opened.add(connection);
                return connection;
            }
        });
        try (var observer = factory().newConnection(); var publisher = sourceQueue(observer);
             var runtime = ConsumerRuntime.start(store(source(null)), runtimeFactory,
                     config(10, Duration.ofHours(1), recovery()))) {
            publisher.queueDeclare("skitrak.leaderboard.snapshots", true, false, false,
                    Map.of("x-message-ttl", 5000, "x-max-length", 1000, "x-overflow", "reject-publish"));
            await(() -> publisher.consumerCount(SOURCE) == 1
                    && publisher.consumerCount("skitrak.leaderboard.snapshots") == 1);
            var original = opened.poll(5, SECONDS);
            assertNotNull(original);
            original.abort();
            var replacement = opened.poll(5, SECONDS);
            assertNotNull(replacement);
            assertNotSame(original, replacement);
            await(() -> runtime.pipeline().ackMetrics(1).channelGeneration >= 2
                    && publisher.consumerCount(SOURCE) == 1
                    && publisher.consumerCount("skitrak.leaderboard.snapshots") == 1);
            publish(publisher, swipe(1));
            await(() -> runtime.pipeline().batchMetrics().bufferedEvents() == 1);
            assertEquals(0, scalar("SELECT count(*) FROM skitrak.swipe_events"));
            assertEquals(ConsumerRuntime.Shutdown.DRAINED, runtime.shutdown(Duration.ofSeconds(5)));
            assertEquals(Map.of(Trigger.FORCED, 1L), runtime.pipeline().batchMetrics().batchesByTrigger());
            assertEquals(1, runtime.pipeline().ackMetrics(1).ackDeliveriesSent);
            assertEquals(1, scalar("SELECT count(*) FROM skitrak.swipe_events"));
            await(() -> publisher.consumerCount(SOURCE) == 0 && publisher.messageCount(SOURCE) == 0);
            System.out.println("PASS: the actual whole connection closed and regenerated source and snapshot subscriptions; shutdown forced a partial batch, drained the publisher, and sent the ACK.");
        }
    }

    @Test
    void idleRuntimeObservesOwnershipTransferWithoutWaitingForAnotherWrite() throws Exception {
        var factory = factory();
        var store = store(source(null));
        var config = new ConsumerRuntime.Config(limits(), new BatchConfig(1, QUICK), recovery(), DEAD_LETTER,
                Duration.ofSeconds(2), 4, QUICK, QUICK, Duration.ofSeconds(2), QUICK);
        try (var observer = factory.newConnection(); var publisher = sourceQueue(observer);
             var runtime = ConsumerRuntime.start(store, factory, config)) {
            publisher.queueDeclare("skitrak.leaderboard.snapshots", true, false, false,
                    Map.of("x-message-ttl", 5000, "x-max-length", 1000, "x-overflow", "reject-publish"));
            await(() -> publisher.consumerCount(SOURCE) == 1
                    && publisher.consumerCount("skitrak.leaderboard.snapshots") == 1);

            var replacement = store.startOwner();
            assertEquals(2, replacement.snapshot().generation());
            assertTrue(replacement.snapshot().eventIds().isEmpty());
            assertTrue(replacement.snapshot().totals().isEmpty());
            // Nothing is published to the source while the old owner detects the fence.
            await(() -> publisher.consumerCount(SOURCE) == 0
                    && publisher.consumerCount("skitrak.leaderboard.snapshots") == 0);
            publish(publisher, swipe(1));
            assertEquals(1, publisher.messageCount(SOURCE));
            assertFalse(runtime.pipeline().isIntakeOpen());
            assertEquals(0, runtime.pipeline().batchMetrics().confirmedEvents());
            assertEquals(0, scalar("SELECT count(*) FROM skitrak.swipe_events"));
            assertEquals(0, runtime.pipeline().ackMetrics(1).ackDeliveriesSent);
            assertEquals(ConsumerRuntime.Shutdown.DRAINED, runtime.shutdown(Duration.ofSeconds(2)));
            System.out.println("PASS: the idle runtime discovered PostgreSQL takeover without a write, closed both broker subscriptions, and left a new swipe queued and unacknowledged.");
        }
    }

    @Test
    void deadlineReturnsWhileJdbcStillHoldsTheFenceAndTheSuccessorReplaysSafely() throws Exception {
        var committing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var faulted = source((connection, method, args, writing) -> {
            if (isWrite(method, args)) writing.set(true);
            if (method.getName().equals("commit") && writing.getAndSet(false)) {
                committing.countDown();
                awaitUninterruptibly(release);
            }
            return invoke(connection, method, args);
        });
        var factory = factory();
        var starters = Executors.newSingleThreadExecutor();
        try (var observer = factory.newConnection(); var publisher = sourceQueue(observer);
             var runtime = ConsumerRuntime.start(store(faulted), factory, config(1, QUICK, recovery()))) {
            try {
                publish(publisher, swipe(1));
                assertTrue(committing.await(5, SECONDS));
                assertEquals(ConsumerRuntime.Shutdown.DEADLINE, runtime.shutdown(Duration.ofMillis(50)));
                await(() -> publisher.consumerCount(SOURCE) == 0 && publisher.messageCount(SOURCE) == 1);
                assertEquals(0, runtime.pipeline().ackMetrics(1).ackDeliveriesSent);
                assertEquals(0, scalar("SELECT count(*) FROM skitrak.swipe_events"));
                var next = starters.submit(() -> ConsumerRuntime.start(store(source(null)), factory,
                        config(1, QUICK, recovery())));
                await(() -> scalar("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                        + "AND query LIKE 'UPDATE skitrak.consumer_owner%'") == 1);
                assertFalse(next.isDone());
                release.countDown();
                try (var successor = next.get(8, SECONDS)) {
                    await(() -> successor.pipeline().ackMetrics(1).ackDeliveriesSent == 1);
                    assertEquals(1, successor.pipeline().batchMetrics().duplicateDeliveries());
                    assertEquals(0, successor.pipeline().batchMetrics().confirmedEvents());
                    assertEquals(1, scalar("SELECT sum(run_count) FROM skitrak.skier_daily_totals"));
                    assertEquals(100, scalar("SELECT sum(total_vertical) FROM skitrak.skier_daily_totals"));
                }
                System.out.println("PASS: shutdown deadline returned with a real old transaction still holding FOR SHARE. Its successor waited, hydrated the commit, and ACKed the redelivery without writing twice.");
            } finally {
                release.countDown();
            }
        } finally {
            starters.shutdownNow();
            assertTrue(starters.awaitTermination(8, SECONDS));
        }
    }

    @Test
    void deadlineRetiresWriterBeforeAPreparedWriteCanExecute() throws Exception {
        var preparing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var faulted = source((connection, method, args, writing) -> {
            if (isWrite(method, args)) {
                preparing.countDown();
                awaitUninterruptibly(release);
            }
            return invoke(connection, method, args);
        });
        var factory = factory();
        try (var observer = factory.newConnection(); var publisher = sourceQueue(observer);
             var runtime = ConsumerRuntime.start(store(faulted), factory, config(1, QUICK, recovery()))) {
            try {
                publish(publisher, swipe(1));
                assertTrue(preparing.await(5, SECONDS));
                assertEquals(ConsumerRuntime.Shutdown.DEADLINE, runtime.shutdown(Duration.ofMillis(50)));
                await(() -> publisher.consumerCount(SOURCE) == 0 && publisher.messageCount(SOURCE) == 1);
            } finally {
                release.countDown();
            }
            await(() -> runtime.pipeline().batchMetrics().inFlightEvents() == 0);
            var successor = store(source(null)).startOwner();
            assertTrue(successor.snapshot().eventIds().isEmpty());
            assertTrue(successor.snapshot().totals().isEmpty());
            assertEquals(0, runtime.pipeline().ackMetrics(1).ackDeliveriesSent);
            System.out.println("PASS: a write paused during statement preparation did not execute after deadline retirement. The successor found empty PostgreSQL state and the source swipe remained queued.");
        }
    }

    private static PipelineConfig limits() {
        return new PipelineConfig(1, 4, 1024, 4, 4, 8, 1, 1, 2, 2, 8, Duration.ofMillis(2));
    }

    private static RecoveryConfig recovery() {
        return new RecoveryConfig(QUICK, Duration.ofMillis(100), 2, Duration.ofMillis(100));
    }

    private static ConsumerRuntime.Config config(int size, Duration flush, RecoveryConfig recovery) {
        return new ConsumerRuntime.Config(limits(), new BatchConfig(size, flush), recovery, DEAD_LETTER,
                Duration.ofSeconds(2), 4, QUICK, QUICK, Duration.ofSeconds(2));
    }

    private static Channel sourceQueue(com.rabbitmq.client.Connection connection) throws Exception {
        Channel publisher = connection.createChannel();
        publisher.queueDeclare(SOURCE, true, false, false, null);
        publisher.confirmSelect();
        return publisher;
    }

    private static ConnectionFactory factory() {
        return configure(new ConnectionFactory());
    }

    private static ConnectionFactory configure(ConnectionFactory factory) {
        factory.setHost("127.0.0.1");
        factory.setPort(Integer.parseInt(System.getenv("RABBITMQ_PORT")));
        factory.setUsername(System.getenv("RABBITMQ_USERNAME"));
        factory.setPassword(System.getenv("RABBITMQ_PASSWORD"));
        factory.setAutomaticRecoveryEnabled(false);
        factory.setConnectionTimeout(2000);
        return factory;
    }

    private static PGSimpleDataSource source(Intercept intercept) {
        var source = new PGSimpleDataSource() {
            @Override public Connection getConnection() throws SQLException {
                Connection connection = super.getConnection();
                if (intercept == null) return connection;
                var flag = new AtomicBoolean();
                return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[] { Connection.class },
                        (proxy, method, args) -> intercept.invoke(connection, method, args, flag));
            }
        };
        source.setURL(System.getenv("SKITRAK_V3_TEST_URL"));
        source.setUser("postgres");
        source.setPassword(System.getenv("SKITRAK_V3_TEST_PASSWORD"));
        return source;
    }

    private static PostgresConsumerStore store(PGSimpleDataSource dataSource) {
        return new PostgresConsumerStore(dataSource, 2);
    }

    private static boolean isWrite(Method method, Object[] args) {
        return method.getName().equals("prepareStatement") && args[0].toString().contains("skitrak.record_swipes");
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private static long scalar(String query) throws SQLException {
        try (var connection = source(null).getConnection(); var sql = connection.createStatement();
             var rows = sql.executeQuery(query)) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    private static String eventId(int number) {
        return "a2da7b4a-91fd-4191-b574-00000000000" + number;
    }

    private static byte[] swipe(int number) {
        return swipe(number, 1);
    }

    private static byte[] swipe(int number, int resort) {
        return ("{\"eventId\":\"" + eventId(number) + "\",\"resortID\":\"" + resort + "\",\"dayID\":\"017\","
                + "\"skierID\":\"42\",\"liftID\":\"24\",\"vertical\":100,\"time\":10,"
                + "\"timestamp\":\"2099-01-17T09:00:05Z\",\"serverId\":\"synthetic-stage6\"}")
                .getBytes(StandardCharsets.UTF_8);
    }

    private static void publish(Channel publisher, byte[] body) throws Exception {
        publish(publisher, SOURCE, body);
    }

    private static void publish(Channel publisher, String queue, byte[] body) throws Exception {
        publisher.basicPublish("", queue, null, body);
        publisher.waitForConfirmsOrDie(5000);
    }

    private static void await(Check condition) throws Exception {
        long deadline = System.nanoTime() + SECONDS.toNanos(8);
        while (!condition.ready()) {
            assertTrue(System.nanoTime() < deadline, "Timed out waiting for isolated service");
            Thread.sleep(5);
        }
    }

    private static void awaitUninterruptibly(CountDownLatch gate) throws InterruptedException {
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (gate.getCount() != 0) {
            try {
                assertTrue(gate.await(Math.max(0, deadline - System.nanoTime()),
                        java.util.concurrent.TimeUnit.NANOSECONDS), "Writer gate timed out");
            } catch (InterruptedException interrupted) {
                if (System.nanoTime() >= deadline) throw interrupted;
            }
        }
    }

    @FunctionalInterface
    private interface Check { boolean ready() throws Exception; }

    @FunctionalInterface
    private interface Intercept {
        Object invoke(Connection connection, Method method, Object[] args, AtomicBoolean flag) throws Throwable;
    }
}
