package skitrak.consumer.v3.pipeline;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.DeliveryState.ACK_READY;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.DeliveryState.ATTACHED;
import static skitrak.consumer.v3.pipeline.ConsumerPipelineTest.id;
import static skitrak.consumer.v3.pipeline.ConsumerPipelineTest.limits;
import static skitrak.consumer.v3.pipeline.ConsumerPipelineTest.message;
import static skitrak.consumer.v3.pipeline.DatabaseCircuitBreaker.State.*;
import static skitrak.consumer.v3.pipeline.WriteRecovery.Disposition.*;

class DatabaseCircuitBreakerTest {
    private final RecoveryConfig config =
            new RecoveryConfig(Duration.ofNanos(10), Duration.ofNanos(35), 2, Duration.ofNanos(100));

    @Test
    void singleHalfOpenProbeAndOldWriterCannotResetTheCircuit() {
        var breaker = new DatabaseCircuitBreaker(config);
        long first = breaker.beginRealBatch();
        long anotherWriter = breaker.beginRealBatch();
        breaker.finishRealBatch(first, RETRY, false, 0);
        assertEquals(CLOSED, breaker.state());
        breaker.finishRealBatch(first, RETRY, false, 5);
        assertEquals(OPEN, breaker.state());
        breaker.finishRealBatch(anotherWriter, DURABLE, true, 6);
        assertEquals(1, breaker.cooldownRemaining(104));
        assertEquals(0, breaker.cooldownRemaining(105));
        long probe = breaker.beginProbe();
        assertEquals(HALF_OPEN, breaker.state());
        assertFalse(breaker.permitsRealBatch());
        breaker.finishProbe(probe, false, 107);
        assertEquals(OPEN, breaker.state());
        assertEquals(2, breaker.opened());
        assertEquals(0, breaker.cooldownRemaining(207));
        long secondProbe = breaker.beginProbe();
        breaker.finishProbe(probe, true, 208);
        assertFalse(breaker.permitsRealBatch());
        breaker.finishProbe(secondProbe, true, 209);
        assertTrue(breaker.verifyingRealBatch());
        long zeroInsert = breaker.beginRealBatch();
        breaker.finishRealBatch(zeroInsert, DURABLE, false, 210);
        assertTrue(breaker.verifyingRealBatch());
        long freshInsert = breaker.beginRealBatch();
        breaker.finishRealBatch(zeroInsert, DURABLE, true, 211);
        assertFalse(breaker.permitsRealBatch());
        breaker.finishRealBatch(freshInsert, DURABLE, true, 212);
        assertEquals(CLOSED, breaker.state());
        assertEquals(1, breaker.closed());
    }

    @Test
    void backoffDoublesToItsCapAndJitterStaysWithinBounds() {
        long delay = 0;
        for (long expected : new long[] { 10, 20, 35, 35 }) {
            delay = config.backoff(delay);
            assertEquals(expected, delay);
            long jitter = RecoveryConfig.jitter(delay);
            assertTrue(jitter >= (delay + 1) / 2 && jitter <= delay);
        }
    }

    @Test
    void permissionAndSchemaFailuresStopAndRawFailuresCannotAuthorizeCorrection() {
        assertEquals(STOP, WriteRecovery.classify(new SQLException("permission denied", "42501"), 2).disposition);
        assertEquals(STOP, WriteRecovery.classify(new SQLException("missing relation", "42P01"), 2).disposition);
        assertEquals(RETRY, WriteRecovery.classify(new SQLException("deadlock", "40P01"), 2).disposition);
        var ambiguous = new SQLException("Invalid or missing timestamp in A2 swipe at array position 1", "22023");
        assertEquals(RETRY, WriteRecovery.classify(ambiguous, 2).disposition);
    }

    @Test
    void oneDelayedRetryKeepsTheClaimAndWaitsForThePriorResortCompletion() {
        var intake = new ConsumerPipelineTest.ManualExecutor();
        var aggregation = new ConsumerPipelineTest.ManualExecutor();
        var writer = new ConsumerPipelineTest.ManualExecutor();
        var timer = new SwipeBatchSchedulerTest.TestClock();
        var claims = new ArrayList<ConsumerPipeline.Claim>();
        var outcomes = new ArrayList<BatchWriteResult>();
        var writes = new AtomicInteger();
        var pipeline = new ConsumerPipeline(limits(4, 1, 1, 2), Set.of(), () -> true, json -> {
            if (writes.incrementAndGet() == 1) throw new SQLException("Uncertain connection failure", "08006");
            return Set.of(id(1));
        }, new ConsumerPipeline.ResortWork() {
            @Override public void aggregate(ConsumerPipeline.Claim claim) { claims.add(claim); }
            @Override public void complete(ConsumerPipeline.Claim claim, ConsumerPipeline.Outcome outcome) { fail(); }
            @Override public void afterWriteResult(BatchWriteResult result) { outcomes.add(result); }
            @Override public void completeWrite(BatchWriteResult result) {}
        }, ValidatedSwipe::parse, intake, aggregation, writer, false,
                new BatchConfig(1, Duration.ofMillis(100)), () -> 0L, timer, config,
                letter -> fail("Retryable claim sent to DLQ"));
        try {
            assertTrue(pipeline.openChannel(1, 1));
            pipeline.receive(1, 1, 1, message(1, 1));
            intake.runAll();
            aggregation.runAll();
            writer.runOne();
            assertEquals(0, pipeline.recoveryMetrics().delayedRetries);
            assertEquals(ATTACHED, pipeline.deliveryState(1, 1, 1));
            aggregation.runAll();
            assertEquals(1, pipeline.recoveryMetrics().delayedRetries);
            assertEquals(0, writer.queued());
            assertFalse(pipeline.resubmitWrite(claims.get(0)));
            pipeline.receive(1, 1, 2, message(1, 1));
            intake.runAll();
            assertEquals(1, pipeline.recoveryMetrics().delayedRetries);
            assertEquals(1, pipeline.batchMetrics().outstandingEvents());
            assertEquals(ATTACHED, pipeline.deliveryState(1, 1, 2));

            timer.advance(1);
            assertEquals(0, pipeline.recoveryMetrics().delayedRetries);
            assertEquals(1, writer.queued());
            writer.runOne();
            aggregation.runAll();
            assertEquals(2, outcomes.size());
            assertSame(outcomes.get(0).attempt().claim(), outcomes.get(1).attempt().claim());
            assertNotSame(outcomes.get(0).attempt(), outcomes.get(1).attempt());
            assertEquals(1, claims.size());
            assertEquals(1, pipeline.recoveryMetrics().writeRetries);
            assertEquals(0, pipeline.batchMetrics().outstandingEvents());
            assertEquals(ACK_READY, pipeline.deliveryState(1, 1, 1));
            assertEquals(ACK_READY, pipeline.deliveryState(1, 1, 2));
        } finally {
            pipeline.invalidateChannel(1, 1);
            if (pipeline.batchMetrics().outstandingEvents() == 0) pipeline.close();
            else pipeline.abort();
        }
    }
}
