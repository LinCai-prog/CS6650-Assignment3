package skitrak.consumer.v3.pipeline;

import com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Claim;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Outcome;
import skitrak.consumer.v3.storage.SwipeBatchWriter;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static java.util.concurrent.TimeUnit.SECONDS;
import static skitrak.consumer.v3.pipeline.BatchMetrics.Latency.*;
import static skitrak.consumer.v3.pipeline.BatchMetrics.Trigger.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.DeliveryState.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipelineTest.*;

class SwipeBatchSchedulerTest {
    private static final Duration INTERVAL = Duration.ofMillis(100);

    @Test
    void mixedBatchOutcomesRunOnTheirOwnResortMailboxes() {
        Fixture f = new Fixture(new BatchConfig(2, INTERVAL), 4, 1, json -> {
            assertEquals(List.of(id(1), id(2)), ids(json));
            return Set.of(id(1));
        });
        f.add(1, 1, 1);
        f.add(2, 1, 2);
        assertTrue(f.pipeline.postControl(2, () -> assertTrue(f.results.isEmpty())));
        f.writer.runOne();
        assertEquals(2, f.aggregation.queued());
        f.aggregation.runOne(); // Resort 2 control consumed its one-task quantum.
        assertTrue(f.results.isEmpty());
        f.aggregation.runOne(); // Resort 1 completion precedes resort 2's continuation.
        assertEquals(List.of(id(1)), f.results.stream().map(BatchWriteResult::eventId)
                .collect(java.util.stream.Collectors.toList()));
        assertEquals(ACK_READY, f.state(1, 1));
        assertEquals(ATTACHED, f.state(2, 1));
        f.aggregation.runOne();
        assertEquals(id(2), f.results.get(1).eventId());
        assertEquals(BatchWriteResult.Status.ALREADY_PRESENT, f.results.get(1).status());
        assertEquals(ACK_READY, f.state(2, 1));
        assertEquals(0, f.pipeline.batchMetrics().outstandingEvents());
        f.close();
    }

    @Test
    void mixedIsDefaultAndSelectsOneFifoHeadFromEachResortPerTurn() {
        var writes = new ArrayList<List<String>>();
        Fixture f = new Fixture(new BatchConfig(4, INTERVAL), 8, 1, json -> {
            writes.add(ids(json));
            return Set.of(id(3), id(2));
        });
        f.add(1, 1, 1);
        f.add(1, 2, 2);
        f.add(2, 1, 3);
        assertEquals(0, f.writer.queued());
        f.add(2, 2, 4);
        assertEquals(1, f.writer.queued());
        // A scheduled pull leaves the entire batch in the shared buffer until the writer runs.
        assertEquals(4, f.pipeline.batchMetrics().bufferedEvents());
        f.runWriters();
        assertEquals(List.of(List.of(id(1), id(3), id(2), id(4))), writes);
        assertEquals(Map.of(SIZE, 1L), f.pipeline.batchMetrics().batchesByTrigger());
        assertEquals(Map.of(4, 1L), f.pipeline.batchMetrics().batchesBySize());
        assertEquals(Set.of(id(3), id(2)), f.inserted);
        for (BatchWriteResult result : f.results) {
            assertEquals(1, result.batchNumber());
            assertEquals(4, result.batchSize());
            assertEquals(result.eventId(), writes.get(0).get(result.position() - 1));
            assertSame(f.claims.stream().filter(c -> c.swipe().eventId().equals(result.eventId())).findFirst().orElseThrow(),
                    result.attempt().claim());
        }
        for (int resort : List.of(1, 2)) {
            assertEquals(ACK_READY, f.state(resort, 1));
            assertEquals(ACK_READY, f.state(resort, 2));
        }
        f.add(1, 3, 1);
        assertEquals(ACK_READY, f.state(1, 3));
        assertEquals(1, f.pipeline.batchMetrics().duplicateDeliveries());
        assertEquals(4, f.pipeline.batchMetrics().confirmedEvents());
        assertEquals(2, f.pipeline.batchMetrics().alreadyPresentEvents());
        assertEquals(2, f.pipeline.batchMetrics().insertedEvents());
        f.close();
    }

    @Test
    void oldestBufferedEventSetsMixedDeadlineEvenAsNewerEventsArrive() {
        var writes = new ArrayList<List<String>>();
        Fixture f = new Fixture(new BatchConfig(5, INTERVAL), 8, 1, json -> {
            writes.add(ids(json));
            return Set.of();
        });
        f.add(2, 1, 1);
        f.clock.advance(90);
        f.add(1, 1, 2);
        f.clock.advance(9);
        assertEquals(0, f.writer.queued());
        assertEquals(1, f.clock.scheduled);
        f.clock.advance(1);
        assertEquals(1, f.writer.queued());
        f.clock.advance(10); // Ticket is ready, but the controlled writer has not started yet.
        f.runWriters();
        assertEquals(List.of(List.of(id(2), id(1))), writes);
        assertEquals(Map.of(TIME, 1L), f.pipeline.batchMetrics().batchesByTrigger());
        assertEquals(Map.of(2, 1L), f.pipeline.batchMetrics().batchesBySize());
        var timings = f.pipeline.batchMetrics().timings();
        assertEquals(2, timings.get(BUFFER_WAIT).samples());
        assertEquals(Duration.ofMillis(110).toNanos(), timings.get(BUFFER_WAIT).totalNanos());
        assertEquals(Duration.ofMillis(20).toNanos(), timings.get(WRITER_WAIT).totalNanos());
        assertTrue(f.pipeline.batchMetrics().confirmedEventsPerSecond() > 0);
        f.close();
    }

    @Test
    void singleResortWaitsForThatResortsSizeOrAgeAndRotatesAmongReadyResorts() {
        var writes = new ArrayList<List<String>>();
        Fixture f = new Fixture(new BatchConfig(BatchConfig.Mode.SINGLE_RESORT, 2, INTERVAL),
                16, 1, json -> {
                    writes.add(ids(json));
                    return Set.of();
                });
        f.add(1, 1, 1);
        f.clock.advance(20);
        f.add(2, 1, 2);
        assertEquals(0, f.writer.queued()); // A mixed batch would already be ready.
        f.add(2, 2, 3);
        f.runWriters();
        assertEquals(List.of(List.of(id(2), id(3))), writes);
        f.add(2, 3, 4);
        f.clock.advance(80);
        f.runWriters();
        assertEquals(List.of(id(1)), writes.get(1)); // Resort 2's head is still too young.
        f.add(1, 2, 5);
        f.add(1, 3, 6);
        f.add(2, 4, 7);
        f.add(2, 5, 8);
        f.add(2, 6, 9);
        f.runWriters(); // Both resorts are ready, and resort 2 has more than one batch.
        assertEquals(List.of(List.of(id(2), id(3)), List.of(id(1)),
                List.of(id(4), id(7)), List.of(id(5), id(6)), List.of(id(8), id(9))), writes);
        assertEquals(Map.of(TIME, 1L, SIZE, 4L), f.pipeline.batchMetrics().batchesByTrigger());
        f.close();
    }

    @Test
    void shutdownForceFlushesPartialBatchesIncludingWorkStillOnTheAggregationLane() {
        var writes = new ArrayList<List<String>>();
        Fixture f = new Fixture(new BatchConfig(10, INTERVAL), 8, 1, json -> {
            writes.add(ids(json));
            return Set.of();
        });
        f.add(1, 1, 1);
        Runnable cancelledAlarm = f.clock.wake;
        f.receive(2, 1, 2);
        f.intake.runAll();
        f.pipeline.closeIntake();
        f.runWriters(); // Second aggregation runs after the first forced batch completes.
        f.runWriters();
        cancelledAlarm.run(); // An already dispatched callback cannot revive a cancelled timer.
        assertEquals(0, f.writer.queued());
        assertEquals(List.of(List.of(id(1)), List.of(id(2))), writes);
        assertEquals(Map.of(FORCED, 2L), f.pipeline.batchMetrics().batchesByTrigger());
        assertEquals(ConsumerPipeline.Receipt.CLOSED, f.pipeline.receive(1, 1, 2, message(1, 3)));
        f.close();
    }

    @Test
    void scheduledInFlightUncertainAndCompletionPendingWorkRetainTheSamePermit() {
        var fixture = new Fixture[1];
        var writes = new AtomicInteger();
        var connectionFailure = new SQLException("synthetic uncertain commit", "08006");
        Fixture f = new Fixture(new BatchConfig(1, INTERVAL), 1, 1, json -> {
            Fixture current = fixture[0];
            int attempt = writes.incrementAndGet();
            if (attempt <= 2) {
                assertEquals(List.of(id(1)), ids(json));
                assertEquals(0, current.pipeline.batchMetrics().bufferedEvents());
                assertEquals(1, current.pipeline.batchMetrics().inFlightEvents());
                assertEquals(HELD, current.state(2, 1));
                assertFalse(current.pipeline.resubmitWrite(current.claims.get(0)));
            }
            if (attempt == 1) {
                throw connectionFailure;
            }
            return Set.of(); // A zero-insert replay is still durable.
        });
        fixture[0] = f;
        f.add(1, 1, 1);
        f.add(2, 1, 2);
        assertEquals(1, f.pipeline.batchMetrics().bufferedEvents());
        assertEquals(HELD, f.state(2, 1));
        f.writer.runOne();
        assertEquals(ATTACHED, f.state(1, 1));
        assertEquals(HELD, f.state(2, 1));
        assertFalse(f.pipeline.resubmitWrite(f.claims.get(0)));
        f.aggregation.runAll();
        assertEquals(List.of(Outcome.RETAIN_FOR_RETRY), f.outcomes);
        assertEquals(List.of(connectionFailure), f.failures);
        assertEquals(1, f.pipeline.batchMetrics().unresolvedEvents());
        assertEquals(1, f.pipeline.batchMetrics().outstandingEvents());
        assertEquals(0, f.writer.queued());
        assertEquals(HELD, f.state(2, 1)); // Writer and buffer are idle, but the lifecycle is still charged.
        assertTrue(f.pipeline.resubmitWrite(f.claims.get(0)));
        assertEquals(0, f.pipeline.batchMetrics().unresolvedEvents());
        assertFalse(f.pipeline.resubmitWrite(f.claims.get(0)));
        f.writer.runOne();
        assertEquals(HELD, f.state(2, 1)); // Even the successful SQL response must await completion.
        f.aggregation.runAll();
        f.pumpIntake();
        assertEquals(ACK_READY, f.state(1, 1));
        assertEquals(ATTACHED, f.state(2, 1));
        assertEquals(List.of(Outcome.RETAIN_FOR_RETRY, Outcome.COMMITTED), f.outcomes);
        assertEquals(BatchWriteResult.Status.COMMIT_UNKNOWN, f.results.get(0).status());
        assertEquals(BatchWriteResult.Status.ALREADY_PRESENT, f.results.get(1).status());
        assertNotSame(f.results.get(0).attempt(), f.results.get(1).attempt());
        assertEquals(2, f.claims.size()); // The retry did not aggregate again.
        f.runWriters();
        assertEquals(3, writes.get());
        f.close();
    }

    @Test
    void assignmentBatchSizesAndFlushIntervalsAreConfigurable() {
        for (int size : List.of(100, 500, 1000, 5000)) {
            for (int millis : List.of(100, 500, 1000)) {
                BatchConfig config = new BatchConfig(size, Duration.ofMillis(millis));
                assertEquals(size, config.targetSize);
                assertEquals(Duration.ofMillis(millis).toNanos(), config.flushNanos);
                assertEquals(BatchConfig.Mode.MIXED, config.mode);
            }
        }
        assertEquals(2500, new PipelineConfig(2, 2500, 1024, 5000, 2500, 10000,
                1, 1, 2, 2, 32, Duration.ofMillis(2)).prefetchPerResort());
    }

    @Test
    void fullFiveThousandEventBatchIsReachableWithSufficientAdmissionAndPrefetch() {
        var submitted = new ArrayList<List<String>>();
        Fixture f = new Fixture(new BatchConfig(5000, INTERVAL), 5000, 1, json -> {
            submitted.add(ids(json));
            return Set.of();
        });
        for (int tag = 1; tag <= 2500; tag++) {
            f.add(1, tag, tag);
            f.add(2, tag, 2500 + tag);
        }
        assertEquals(1, f.writer.queued());
        f.writer.runOne();
        assertEquals(1, submitted.size());
        assertEquals(5000, submitted.get(0).size());
        assertEquals(5000, new HashSet<>(submitted.get(0)).size());
        assertEquals(Map.of(5000, 1L), f.pipeline.batchMetrics().batchesBySize());
        assertEquals(Map.of(SIZE, 1L), f.pipeline.batchMetrics().batchesByTrigger());
        for (int n = 0; n < 5000; n++) {
            f.aggregation.runOne();
        }
        assertEquals(5000, f.pipeline.batchMetrics().confirmedEvents());
        f.close();
    }

    @Test
    void enqueueRacingWithAnEligibleWriterPullConservesBothEvents() throws Exception {
        var writes = new ArrayList<String>();
        Fixture f = new Fixture(new BatchConfig(5, INTERVAL), 8, 1, json -> {
            writes.addAll(ids(json));
            return Set.of();
        });
        f.add(1, 1, 1);
        f.clock.advance(100);
        var entered = new CountDownLatch(2);
        var compete = new CountDownLatch(1);
        var racers = Executors.newFixedThreadPool(2);
        try {
            var pull = racers.submit(() -> {
                entered.countDown();
                await(compete);
                f.writer.runOne();
            });
            var enqueue = racers.submit(() -> {
                entered.countDown();
                await(compete);
                f.add(2, 1, 2);
            });
            await(entered);
            compete.countDown();
            pull.get(5, SECONDS);
            enqueue.get(5, SECONDS);
            f.pipeline.closeIntake();
            f.runWriters();
            assertEquals(2, writes.size());
            assertEquals(Set.of(id(1), id(2)), Set.copyOf(writes));
            assertEquals(2, f.pipeline.batchMetrics().confirmedEvents());
            f.close();
        } finally {
            compete.countDown();
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, SECONDS));
        }
    }

    @Test
    void bothBusyWritersLeaveAdditionalWorkInTheBoundedBufferAndWakeForOverdueWork() {
        var fixture = new Fixture[1];
        var writes = new ArrayList<List<String>>();
        Fixture f = new Fixture(new BatchConfig(2, INTERVAL), 5, 2, json -> {
            Fixture current = fixture[0];
            List<String> batch = ids(json);
            writes.add(batch);
            if (batch.equals(List.of(id(1), id(2)))) {
                current.writer.runOne(); // Execute the second ticket while the first transaction is in flight.
            } else if (batch.equals(List.of(id(3), id(4)))) {
                current.add(1, 5, 5);
                current.add(2, 1, 6);
                assertEquals(4, current.pipeline.batchMetrics().inFlightEvents());
                assertEquals(1, current.pipeline.batchMetrics().bufferedEvents());
                assertEquals(0, current.writer.queued());
                assertEquals(HELD, current.state(2, 1));
                current.clock.advance(100); // No writer available at the deadline.
                assertEquals(0, current.writer.queued());
            }
            return Set.of();
        });
        fixture[0] = f;
        for (int i = 1; i <= 4; i++) {
            f.add(1, i, i);
        }
        assertEquals(1, f.writer.queued());
        f.writer.runOne();
        assertEquals(1, f.writer.queued()); // Returning a writer ticket wakes the overdue fifth event.
        assertEquals(HELD, f.state(2, 1));
        f.writer.runAll();
        assertEquals(List.of(List.of(id(1), id(2)), List.of(id(3), id(4)), List.of(id(5))), writes);
        f.aggregation.runAll();
        f.pumpIntake();
        assertEquals(ATTACHED, f.state(2, 1));
        f.pipeline.closeIntake();
        f.runWriters();
        assertEquals(List.of(id(6)), writes.get(3));
        assertEquals(Map.of(SIZE, 2L, TIME, 1L, FORCED, 1L), f.pipeline.batchMetrics().batchesByTrigger());
        f.close();
    }

    static List<String> ids(String json) {
        var result = new ArrayList<String>();
        JsonParser.parseString(json).getAsJsonArray()
                .forEach(event -> result.add(event.getAsJsonObject().get("eventId").getAsString()));
        return result;
    }

    static final class TestClock implements SwipeBatchScheduler.Timer {
        private long now;
        private long due;
        private Runnable wake;
        private int scheduled;

        @Override
        public Runnable schedule(Runnable task, long delayNanos) {
            assertNull(wake);
            scheduled++;
            wake = task;
            due = now + delayNanos;
            return () -> {
                if (wake == task) {
                    wake = null;
                }
            };
        }

        void advance(long millis) {
            now += Duration.ofMillis(millis).toNanos();
            if (wake != null && now >= due) {
                Runnable task = wake;
                wake = null;
                task.run();
            }
        }
    }

    private static final class Fixture implements ConsumerPipeline.ResortWork {
        final ManualExecutor intake = new ManualExecutor();
        final ManualExecutor aggregation = new ManualExecutor();
        final ManualExecutor writer = new ManualExecutor();
        final TestClock clock = new TestClock();
        final ConsumerPipeline pipeline;
        final List<Claim> claims = new ArrayList<>();
        final List<Outcome> outcomes = new ArrayList<>();
        final List<SQLException> failures = new ArrayList<>();
        final List<BatchWriteResult> results = new ArrayList<>();
        final Set<String> inserted = new HashSet<>();

        Fixture(BatchConfig batches, int capacity, int writers, SwipeBatchWriter store) {
            int resortLimit = Math.max(16, capacity / 2);
            var config = new PipelineConfig(2, resortLimit, 1024, capacity, resortLimit, 2 * capacity,
                    2, 2, writers, 2, 1, Duration.ofSeconds(1));
            pipeline = new ConsumerPipeline(config, Set.of(), () -> true, store,
                    this, ValidatedSwipe::parse, intake, aggregation, writer, false, batches, () -> clock.now, clock);
            assertTrue(pipeline.openChannel(1, 1));
            assertTrue(pipeline.openChannel(2, 1));
        }

        @Override public void aggregate(Claim claim) { claims.add(claim); }

        @Override public void complete(Claim claim, Outcome outcome) { fail("Missing write result"); }

        @Override
        public void completeWrite(BatchWriteResult result) {
            results.add(result);
            outcomes.add(result.outcome());
            if (result.status() == BatchWriteResult.Status.INSERTED) {
                assertTrue(inserted.add(result.eventId()));
            }
            if (result.failure() != null) {
                failures.add(result.failure());
            }
        }

        void receive(int resort, long tag, int event) {
            assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(resort, 1, tag, message(resort, event)));
        }

        void add(int resort, long tag, int event) {
            receive(resort, tag, event);
            pumpIntake();
        }

        void pumpIntake() {
            intake.runAll();
            aggregation.runAll();
            intake.runAll();
        }

        void runWriters() {
            writer.runAll();
            aggregation.runAll();
            pumpIntake();
        }

        ConsumerPipeline.DeliveryState state(int resort, long tag) {
            return pipeline.deliveryState(resort, 1, tag);
        }

        void close() {
            pipeline.invalidateChannel(1, 1);
            pipeline.invalidateChannel(2, 1);
            pipeline.close();
        }
    }
}
