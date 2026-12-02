package skitrak.consumer.v3.pipeline;

import org.junit.jupiter.api.Test;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Attempt;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Claim;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.PublicationCredit;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.DeliveryState.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipeline.Outcome.*;

class ConsumerPipelineTest {
    @Test
    void settlesOnlyAReadyPrefixOnItsBoundWorkerAndGeneration() throws Exception {
        Fixture f = new Fixture(limits(8, 3, 3, 8));
        f.pipeline.invalidateChannel(1, 1);
        long generation = f.pipeline.openSettlementChannel(1, Thread.currentThread());
        assertEquals(2, generation);
        for (int tag = 1; tag <= 3; tag++) {
            assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, generation, tag, message(1, tag)));
        }
        f.pump();
        f.outcome(f.claims.get(1), COMMITTED);
        f.pump();
        assertEquals(ACK_READY, f.pipeline.deliveryState(1, generation, 2));
        assertEquals(0, f.pipeline.takeAckPrefix(1, generation, 1, 2));

        f.outcome(f.claims.get(0), COMMITTED);
        f.pump();
        assertEquals(0, f.pipeline.takeAckPrefix(1, generation, 3, 3));
        assertFalse(f.pipeline.retireDelivery(1, generation, 2));
        assertEquals(0L, java.util.concurrent.CompletableFuture.supplyAsync(
                () -> f.pipeline.takeAckPrefix(1, generation, 1, 2)).get(5, SECONDS));
        assertEquals(0, f.pipeline.takeAckPrefix(1, 1, 1, 2));
        assertEquals(2, f.pipeline.takeAckPrefix(1, generation, 2, 2));
        assertEquals(2, f.pipeline.ackMetrics(1).inFlightAckDeliveries);
        assertFalse(f.pipeline.ackPrefixSent(1, generation, 1));
        assertNull(f.pipeline.deliveryState(1, generation, 1));
        assertNull(f.pipeline.deliveryState(1, generation, 2));
        assertEquals(0, f.pipeline.takeAckPrefix(1, generation, 1, 2));
        f.outcome(f.claims.get(2), COMMITTED);
        f.pump();
        assertEquals(0, f.pipeline.takeAckPrefix(1, generation, 1, 2));
        assertTrue(f.pipeline.ackPrefixSent(1, generation, 2));
        assertFalse(f.pipeline.ackPrefixSent(1, generation, 2));
        assertEquals(3, f.pipeline.takeAckPrefix(1, generation, 1, 2));
        assertTrue(f.pipeline.ackPrefixSent(1, generation, 3));
        assertEquals(1.5, f.pipeline.ackMetrics(1).averageAckBatchSize());
    }

    @Test
    void invalidDeliveryStopsThePrefixUntilDurableFailureHandoffIsSignalled() {
        Fixture f = new Fixture(limits(8, 3, 3, 8));
        f.pipeline.invalidateChannel(1, 1);
        long generation = f.pipeline.openSettlementChannel(1, Thread.currentThread());
        assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, generation, 1, new byte[0]));
        assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, generation, 2, message(1, 1)));
        f.pump();
        f.outcome(f.claims.get(0), COMMITTED);
        f.pump();
        assertEquals(INVALID, f.pipeline.deliveryState(1, generation, 1));
        assertEquals(0, f.pipeline.takeAckPrefix(1, generation, 1, 2));
        assertTrue(f.pipeline.markDeadLettered(1, generation, 1));
        assertFalse(f.pipeline.markDeadLettered(1, generation, 1));
        assertEquals(2, f.pipeline.takeAckPrefix(1, generation, 2, 2));
    }

    @Test
    void oldChannelCannotSettleAnIdenticalTagOnItsReplacement() {
        Fixture f = new Fixture(limits(3, 1, 1, 2), Set.of(id(1)), ValidatedSwipe::parse);
        f.pipeline.invalidateChannel(1, 1);
        long old = f.pipeline.openSettlementChannel(1, Thread.currentThread());
        assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, old, 1, message(1, 1)));
        f.pump();
        assertEquals(1, f.pipeline.takeAckPrefix(1, old, 1, 1));
        f.pipeline.invalidateChannel(1, old);

        long replacement = f.pipeline.openSettlementChannel(1, Thread.currentThread());
        assertEquals(old + 1, replacement);
        assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, replacement, 1, message(1, 1)));
        f.pump();
        assertEquals(ConsumerPipeline.Receipt.STALE_CHANNEL, f.pipeline.receive(1, old, 2, message(1, 2)));
        f.pipeline.invalidateChannel(1, old);
        assertEquals(0, f.pipeline.takeAckPrefix(1, old, 1, 1));
        assertEquals(1, f.pipeline.takeAckPrefix(1, replacement, 1, 1));
        assertFalse(f.pipeline.ackPrefixSent(1, old, 1));
        assertEquals(1, f.pipeline.ackMetrics(1).inFlightAckDeliveries);
        assertEquals(0, f.pipeline.ackMetrics(1).ackFramesSent);
        assertTrue(f.pipeline.ackPrefixSent(1, replacement, 1));
        assertEquals(1, f.pipeline.ackMetrics(1).ackFramesSent);
        assertEquals(List.of(), f.claimedIds());
    }

    @Test
    void parkedHeadPreservesParsingAndAggregationOrderAndBoundsTheChannelWindow() {
        List<String> parsed = new ArrayList<>();
        Fixture f = new Fixture(limits(3, 1, 1, 6), Set.of(), (resort, body) -> {
            var swipe = ValidatedSwipe.parse(resort, body);
            parsed.add(swipe.eventId());
            return swipe;
        });
        f.receive(1, 1, 1);
        byte[] second = message(1, 2);
        assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, 1, 2, second));
        second[0] = '!';
        f.receive(1, 3, 3);
        f.pump();
        assertEquals(List.of(id(1), id(2)), parsed);
        assertEquals(List.of(id(1)), f.claimedIds());
        assertEquals(HELD, f.state(1, 2));
        assertEquals(HELD, f.state(1, 3));
        assertEquals(ConsumerPipeline.Receipt.FULL, f.pipeline.receive(1, 1, 4, message(1, 4)));
        assertFalse(f.pipeline.retireDelivery(1, 1, 1));
        f.outcome(f.claims.get(0), COMMITTED);
        f.pump(); // Completion wakes the parked head with no new broker delivery.
        assertEquals(List.of(id(1), id(2), id(3)), parsed);
        assertEquals(List.of(id(1), id(2)), f.claimedIds());
        assertEquals(ACK_READY, f.state(1, 1));
        assertTrue(f.pipeline.retireDelivery(1, 1, 1));
        assertFalse(f.pipeline.retireDelivery(1, 1, 1));
        f.receive(1, 4, 4);
        f.outcome(f.claims.get(1), COMMITTED);
        f.pump();
        assertEquals(List.of(id(1), id(2), id(3)), f.claimedIds());
    }

    @Test
    void globalAndResortLimitsHoldAndRotatingAdmissionLetsQuietResortIn() {
        Fixture f = new Fixture(limits(8, 3, 2, 20));
        for (int tag = 1; tag <= 6; tag++) {
            f.receive(1, tag, tag);
        }
        f.pump();
        assertEquals(List.of(id(1), id(2)), f.claimedIds());
        f.receive(2, 1, 7);
        f.receive(2, 2, 8);
        f.pump();
        assertEquals(List.of(id(1), id(2), id(7)), f.claimedIds());
        assertEquals(HELD, f.state(2, 2));
        f.outcome(f.claims.get(0), COMMITTED);
        f.pump();
        assertEquals(List.of(id(1), id(2), id(7), id(3)), f.claimedIds());

        Fixture one = new Fixture(limits(8, 1, 1, 16));
        one.receive(1, 1, 1);
        one.receive(1, 2, 2);
        one.receive(1, 3, 3);
        one.pump();
        one.receive(2, 1, 4);
        one.pump();
        one.outcome(one.claims.get(0), COMMITTED);
        one.pump(); // The hot resort is already first in the ring.
        assertEquals(List.of(id(1), id(2)), one.claimedIds());
        one.receive(1, 4, 5);
        one.outcome(one.claims.get(1), COMMITTED);
        one.pump();
        assertEquals(List.of(id(1), id(2), id(4)), one.claimedIds());
        assertEquals(HELD, one.state(1, 3));
    }

    @Test
    void duplicatesShareOnePermitAndPendingConflictsDoNotReachAggregation() {
        Fixture f = new Fixture(limits(6, 1, 1, 2), Set.of(id(6)), ValidatedSwipe::parse);
        f.receive(1, 1, 1);
        assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, 1, 2,
                replace(message(1, 1), "2099-01-17T09:00:05Z", "2099-01-17T09:00:07Z")));
        f.receive(2, 1, 1); // Same ID, different resort.
        f.receive(2, 2, 6); // Recovered committed ID, recognized while the event permit is occupied.
        f.pump();
        assertEquals(List.of(id(1)), f.claimedIds());
        assertEquals(ATTACHED, f.state(1, 1));
        assertEquals(ATTACHED, f.state(1, 2));
        assertEquals(CONFLICT, f.state(2, 1));
        assertEquals(ACK_READY, f.state(2, 2));
        assertFalse(f.pipeline.retireDelivery(2, 1, 1));
        assertTrue(f.pipeline.markDeadLettered(2, 1, 1));
        f.outcome(f.claims.get(0), COMMITTED);
        f.pump();
        assertEquals(ACK_READY, f.state(1, 1));
        assertEquals(ACK_READY, f.state(1, 2));
        f.receive(2, 3, 1); // Historical payload conflict is deliberately treated as duplicate.
        f.pump();
        assertEquals(ACK_READY, f.state(2, 3));
        assertEquals(List.of(id(1)), f.claimedIds());
    }

    @Test
    void exhaustedPublicationsRollBackPartialReservationAndCannotStarveCompletion() {
        Fixture f = new Fixture(limits(5, 2, 2, 2));
        List<PublicationCredit> live = new ArrayList<>();
        f.onAggregate = claim -> live.add(claim.transferLiveCredit());
        f.receive(1, 1, 1);
        f.receive(1, 2, 2);
        f.pump();
        assertEquals(List.of(id(1)), f.claimedIds());
        f.outcome(f.claims.get(0), COMMITTED);
        f.pump();
        assertEquals(ACK_READY, f.state(1, 1));
        assertEquals(HELD, f.state(1, 2));
        assertTrue(live.get(0).confirm());
        assertFalse(live.get(0).confirm());
        f.pump();
        assertEquals(List.of(id(1), id(2)), f.claimedIds());
        f.outcome(f.claims.get(1), COMMITTED);
        f.pump();
        live.get(1).confirm();
        f.onAggregate = claim -> {};
        f.receive(1, 3, 3);
        f.receive(2, 1, 4);
        f.pump();
        assertEquals(List.of(id(1), id(2), id(3)), f.claimedIds());
        f.outcome(f.claims.get(2), COMMITTED);
        f.pump();
        assertEquals(List.of(id(1), id(2), id(3), id(4)), f.claimedIds());
        f.outcome(f.claims.get(3), COMMITTED);
        f.pump();
        f.pipeline.invalidateChannel(1, 1);
        f.pipeline.invalidateChannel(2, 1);
        // Close checks that both global permits and both publication credits were returned.
        assertDoesNotThrow(f.pipeline::close);
    }

    @Test
    void initialHandoffRejectionQuiescesWithoutMutatingOrConsumingCapacity() {
        Fixture f = new Fixture(limits(3, 1, 1, 2));
        f.aggregate.reject = true;
        f.receive(1, 1, 1);
        f.pump();
        assertFalse(f.pipeline.isIntakeOpen());
        assertInstanceOf(RejectedExecutionException.class, f.pipeline.failure());
        assertEquals(List.of(), f.claimedIds());
        assertEquals(HELD, f.state(1, 1));
        f.pipeline.invalidateChannel(1, 1);
        assertDoesNotThrow(f.pipeline::close);
    }

    @Test
    void attemptIdentityRetainsPermitOnRetryAndReleasesExactlyOnce() {
        Fixture f = new Fixture(limits(3, 1, 1, 10));
        f.receive(1, 1, 1);
        f.receive(1, 2, 2);
        f.receive(1, 3, 3);
        f.pump();
        Claim a = f.claims.get(0);
        Attempt first = f.outcome(a, RETAIN_FOR_RETRY);
        assertNull(f.pipeline.beginAttempt(a));
        assertFalse(f.pipeline.postOutcome(first, COMMITTED));
        f.pump();
        assertEquals(ATTACHED, f.state(1, 1));
        assertEquals(HELD, f.state(1, 2));
        Attempt second = f.outcome(a, COMMITTED);
        assertFalse(f.pipeline.postOutcome(first, COMMITTED));
        assertFalse(f.pipeline.postOutcome(second, COMMITTED));
        f.pump();
        assertFalse(f.pipeline.postOutcome(second, COMMITTED));
        assertNull(f.pipeline.beginAttempt(a));
        assertEquals(List.of(id(1), id(2)), f.claimedIds());
        assertEquals(HELD, f.state(1, 3)); // A double release would have admitted this event.
    }

    @Test
    void permanentFailureKeepsCorrectionAndPermitUntilDurableFailureHandoff() {
        Fixture f = new Fixture(limits(3, 1, 1, 2));
        var corrections = new ArrayList<PublicationCredit>();
        f.onComplete = (claim, outcome) -> {
            if (outcome == PERMANENT_ROLLBACK) {
                corrections.add(claim.transferCorrectionCredit());
            }
        };
        f.receive(1, 1, 1);
        f.receive(2, 1, 2);
        f.pump();
        Claim a = f.claims.get(0);
        assertNull(f.pipeline.beginFailureHandoff(a));
        Attempt write = f.pipeline.beginAttempt(a);
        assertFalse(f.pipeline.postOutcome(write, FAILED_AFTER_DURABLE_HANDOFF));
        assertTrue(f.pipeline.postOutcome(write, PERMANENT_ROLLBACK));
        f.pump();
        assertEquals(1, corrections.size());
        assertEquals(ATTACHED, f.state(1, 1));
        assertNull(f.pipeline.beginAttempt(a));
        Attempt handoff = f.pipeline.beginFailureHandoff(a);
        assertFalse(f.pipeline.postOutcome(handoff, COMMITTED));
        assertTrue(f.pipeline.postOutcome(handoff, FAILED_AFTER_DURABLE_HANDOFF));
        f.pump();
        assertEquals(ACK_READY, f.state(1, 1));
        assertEquals(HELD, f.state(2, 1));
        assertTrue(corrections.get(0).confirm());
        f.pump();
        assertEquals(List.of(id(1), id(2)), f.claimedIds());
    }

    @Test
    void queuedCorrectionCannotMutateOrSettleAfterOwnershipLoss() {
        Fixture f = new Fixture(limits(3, 1, 1, 2));
        f.onComplete = (claim, outcome) -> fail("A correction ran after ownership loss");
        f.receive(1, 1, 1);
        f.pump();
        Claim claim = f.claims.get(0);
        Attempt correction = f.outcome(claim, PERMANENT_ROLLBACK);
        f.owner.set(false);
        f.pump();
        assertFalse(f.pipeline.isIntakeOpen());
        assertEquals(ATTACHED, f.state(1, 1));
        assertNull(f.pipeline.beginFailureHandoff(claim));
        assertFalse(f.pipeline.postOutcome(correction, COMMITTED));
        f.pipeline.abort();
    }

    @Test
    void completionAndControlRunAheadOfSaturatedIntakeWithBoundedPriority() {
        Fixture f = new Fixture(limits(5, 4, 4, 12));
        f.receive(1, 1, 1);
        f.receive(1, 2, 2);
        f.pump();
        f.receive(1, 3, 3);
        f.receive(1, 4, 4);
        f.intake.runAll();
        assertEquals(1, f.aggregate.queue.size());
        f.outcome(f.claims.get(0), COMMITTED);
        f.outcome(f.claims.get(1), COMMITTED);
        assertTrue(f.pipeline.postControl(1, () -> f.actions.add("control")));
        assertFalse(f.pipeline.postControl(1, () -> fail("Control capacity exceeded")));
        f.aggregate.runAll();
        assertEquals(List.of("aggregate-1", "aggregate-2", "control", "complete-1",
                "aggregate-3", "complete-2", "aggregate-4"), f.actions);
    }

    @Test
    void channelInvalidationDiscardsOldTagsWithoutDroppingAdmittedClaim() {
        Fixture f = new Fixture(limits(2, 1, 1, 4));
        f.receive(1, 1, 1);
        f.receive(1, 2, 2);
        f.pump();
        f.pipeline.invalidateChannel(1, 1);
        assertNull(f.state(1, 1));
        assertFalse(f.pipeline.openChannel(1, 1));
        assertTrue(f.pipeline.openChannel(1, 2));
        assertEquals(ConsumerPipeline.Receipt.STALE_CHANNEL, f.pipeline.receive(1, 1, 3, message(1, 3)));
        assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, 2, 1, message(1, 1)));
        f.pump();
        assertEquals(ATTACHED, f.pipeline.deliveryState(1, 2, 1));
        assertEquals(List.of(id(1)), f.claimedIds());
        f.outcome(f.claims.get(0), COMMITTED);
        f.pump();
        assertNull(f.state(1, 1));
        assertEquals(ACK_READY, f.pipeline.deliveryState(1, 2, 1));
        assertFalse(f.pipeline.retireDelivery(1, 1, 1));
    }

    @Test
    void reconnectDuringParsingCannotClaimTheObsoleteHead() {
        var pipeline = new AtomicReference<ConsumerPipeline>();
        Fixture f = new Fixture(limits(2, 2, 2, 4), Set.of(), (resort, body) -> {
            var swipe = ValidatedSwipe.parse(resort, body);
            if (swipe.eventId().equals(id(1))) {
                pipeline.get().invalidateChannel(1, 1);
                assertTrue(pipeline.get().openChannel(1, 2));
                assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.get().receive(1, 2, 1, message(1, 2)));
            }
            return swipe;
        });
        pipeline.set(f.pipeline);
        f.receive(1, 1, 1);
        f.pump();
        assertEquals(List.of(id(2)), f.claimedIds());
        assertNull(f.state(1, 1));
        assertEquals(ATTACHED, f.pipeline.deliveryState(1, 2, 1));
    }

    @Test
    void intakeStopConcurrentWithParsingRetainsTheUnadmittedDelivery() throws Exception {
        var parsing = new CountDownLatch(1);
        var finishParsing = new CountDownLatch(1);
        var recorder = new Recorder();
        var consumption = Executors.newSingleThreadExecutor();
        var aggregate = new ManualExecutor();
        var pipeline = new ConsumerPipeline(limits(2, 1, 1, 2), Set.of(), () -> true,
                json -> Set.of(), recorder, (resort, body) -> {
                    parsing.countDown();
                    await(finishParsing);
                    return ValidatedSwipe.parse(resort, body);
                }, consumption, aggregate, new ManualExecutor(), false);
        try {
            assertTrue(pipeline.openChannel(1, 1));
            assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(1, 1, 1, message(1, 1)));
            await(parsing);
            pipeline.closeIntake();
            assertEquals(ConsumerPipeline.Receipt.CLOSED, pipeline.receive(1, 1, 2, message(1, 2)));
            finishParsing.countDown();
            consumption.submit(() -> {}).get(5, SECONDS);
            aggregate.runAll();
            assertEquals(List.of(), recorder.claims);
            assertEquals(HELD, pipeline.deliveryState(1, 1, 1));
            pipeline.invalidateChannel(1, 1);
            assertDoesNotThrow(pipeline::close);
        } finally {
            finishParsing.countDown();
            consumption.shutdownNow();
        }
    }

    @Test
    void malformedAndOversizedDeliveriesRetainBoundedFailureRecords() {
        Fixture f = new Fixture(limits(2, 1, 1, 2));
        var malformed = new byte[] {'!'};
        assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, 1, 1, malformed));
        assertEquals(ConsumerPipeline.Receipt.HELD, f.pipeline.receive(1, 1, 2, new byte[1025]));
        f.pump();
        assertEquals(INVALID, f.state(1, 1));
        assertEquals(INVALID, f.state(1, 2));
        assertEquals(List.of(), f.claimedIds());
        assertNotNull(f.pipeline.failedDelivery(1, 1, 1).reason());
        assertArrayEquals(malformed, f.pipeline.failedDelivery(1, 1, 1).body());
        f.pipeline.failedDelivery(1, 1, 1).body()[0] = 'a';
        assertArrayEquals(malformed, f.pipeline.failedDelivery(1, 1, 1).body());
        assertNull(f.pipeline.failedDelivery(1, 1, 2).body());
        assertFalse(f.pipeline.retireDelivery(1, 1, 2));
        assertTrue(f.pipeline.markDeadLettered(1, 1, 2));
        assertNull(f.pipeline.failedDelivery(1, 1, 2));
        assertTrue(f.pipeline.retireDelivery(1, 1, 2));
    }

    @Test
    void gateClosesOnFenceOrShutdownWhileAdmittedCompletionStaysAvailable() {
        Fixture f = new Fixture(limits(4, 1, 1, 4));
        f.receive(1, 1, 1);
        f.pump();
        Attempt active = f.pipeline.beginAttempt(f.claims.get(0));
        assertNotNull(active);
        f.receive(1, 2, 2);
        f.intake.runOne(); // Parse the second head but hold the admission task.
        f.owner.set(false);
        assertFalse(f.pipeline.isIntakeOpen());
        assertEquals(ConsumerPipeline.Receipt.CLOSED, f.pipeline.receive(1, 1, 3, message(1, 3)));
        assertFalse(f.pipeline.tryRunWriter(writer -> fail("Writer started after fencing")));
        assertThrows(IllegalStateException.class, f.pipeline::close);
        assertTrue(f.pipeline.postOutcome(active, COMMITTED));
        assertTrue(f.pipeline.postControl(1, () -> f.actions.add("closed-control")));
        f.pump();
        assertEquals(ACK_READY, f.state(1, 1));
        assertEquals(HELD, f.state(1, 2));
        assertEquals(List.of(id(1)), f.claimedIds());
        assertTrue(f.actions.contains("closed-control"));
        f.pipeline.invalidateChannel(1, 1);
        assertDoesNotThrow(f.pipeline::close);
        assertFalse(f.pipeline.postControl(1, () -> fail("Control posted after teardown")));
    }

    @Test
    void ordinaryIntakeStopAllowsAlreadyAdmittedAggregationWriterAndCompletion() {
        Fixture f = new Fixture(limits(4, 1, 1, 4));
        f.receive(1, 1, 1);
        f.intake.runAll(); // One event is admitted but its aggregate task is still queued.
        f.pipeline.closeIntake();
        assertEquals(ConsumerPipeline.Receipt.CLOSED, f.pipeline.receive(1, 1, 2, message(1, 2)));
        f.aggregate.runAll();
        assertEquals(List.of(id(1)), f.claimedIds());
        assertTrue(f.pipeline.tryRunWriter(writer -> f.outcome(f.claims.get(0), COMMITTED)));
        assertFalse(f.pipeline.tryRunWriter(writer -> fail("Writer ticket limit exceeded")));
        f.writer.runAll();
        f.pump();
        assertEquals(ACK_READY, f.state(1, 1));
        assertTrue(f.pipeline.retireDelivery(1, 1, 1));
        assertDoesNotThrow(f.pipeline::close);
    }

    @Test
    void unexpectedAggregationFailureDoesNotAcknowledgeEvenWithConfirmedWrite() {
        Fixture f = new Fixture(limits(2, 1, 1, 4));
        f.onAggregate = claim -> {
            f.outcome(claim, COMMITTED);
            throw new IllegalStateException("synthetic aggregate failure");
        };
        f.receive(1, 1, 1);
        f.pump();
        assertFalse(f.pipeline.isIntakeOpen());
        assertEquals("synthetic aggregate failure", f.pipeline.failure().getMessage());
        assertEquals(ATTACHED, f.state(1, 1));
        assertThrows(IllegalStateException.class, f.pipeline::close);
    }

    @Test
    void concurrentParsingOfOneIdClaimsOnlyOnceAcrossResorts() throws Exception {
        var parsed = new CountDownLatch(2);
        var allowParseReturn = new CountDownLatch(1);
        var nextHeads = new CountDownLatch(2);
        var aggregate = new ManualExecutor();
        var consumption = Executors.newFixedThreadPool(2);
        var work = new Recorder();
        var parsedCount = new AtomicInteger();
        // A barrier makes both ordered parsers return the same event ID concurrently.
        ConsumerPipeline pipeline = new ConsumerPipeline(limits(4, 4, 4, 10), Set.of(), () -> true,
                json -> Set.of(), work, (resort, body) -> {
                    var swipe = ValidatedSwipe.parse(resort, body);
                    if (swipe.eventId().equals(id(1))) {
                        parsed.countDown();
                        await(allowParseReturn);
                        parsedCount.incrementAndGet();
                    } else {
                        nextHeads.countDown();
                    }
                    return swipe;
                }, consumption, aggregate, new ManualExecutor(), false);
        try {
            assertTrue(pipeline.openChannel(1, 1));
            assertTrue(pipeline.openChannel(2, 1));
            assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(1, 1, 1, message(1, 1)));
            assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(2, 1, 1, message(2, 1)));
            assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(1, 1, 2, message(1, 2)));
            assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(2, 1, 2, message(2, 3)));
            await(parsed);
            allowParseReturn.countDown();
            await(nextHeads); // Reaching each next parser proves the contested head was classified.
            assertEquals(2, parsedCount.get());
            assertEquals(Set.of(ATTACHED, CONFLICT),
                    Set.of(pipeline.deliveryState(1, 1, 1), pipeline.deliveryState(2, 1, 1)));
            aggregate.runAll();
            assertEquals(1, work.claims.stream().filter(c -> c.swipe().eventId().equals(id(1))).count());
        } finally {
            allowParseReturn.countDown();
            consumption.shutdownNow();
            assertTrue(consumption.awaitTermination(5, SECONDS));
        }
    }

    @Test
    void blockedWriterDoesNotOccupyIntakeOrAggregationCapacity() throws Exception {
        var intake = Executors.newSingleThreadExecutor();
        var aggregation = Executors.newSingleThreadExecutor();
        var writer = Executors.newSingleThreadExecutor();
        var writing = new CountDownLatch(1);
        var releaseWriter = new CountDownLatch(1);
        var aggregated = new CountDownLatch(1);
        var intakeThread = new AtomicReference<Thread>();
        var aggregationThread = new AtomicReference<Thread>();
        var writerThread = new AtomicReference<Thread>();
        var pipeline = new ConsumerPipeline(limits(2, 1, 1, 2), Set.of(), () -> true,
                json -> Set.of(), new ConsumerPipeline.ResortWork() {
                    @Override public void aggregate(Claim claim) {
                        aggregationThread.set(Thread.currentThread());
                        aggregated.countDown();
                    }

                    @Override public void complete(Claim claim, ConsumerPipeline.Outcome outcome) {}
                }, (resort, body) -> {
                    intakeThread.set(Thread.currentThread());
                    return ValidatedSwipe.parse(resort, body);
                }, intake, aggregation, writer, false);
        try {
            assertTrue(pipeline.tryRunWriter(store -> {
                writerThread.set(Thread.currentThread());
                writing.countDown();
                await(releaseWriter);
            }));
            await(writing);
            assertFalse(pipeline.tryRunWriter(store -> fail("Second writer ticket granted")));
            assertTrue(pipeline.openChannel(1, 1));
            assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(1, 1, 1, message(1, 1)));
            await(aggregated);
            assertEquals(3, Set.of(intakeThread.get(), aggregationThread.get(), writerThread.get()).size());
        } finally {
            releaseWriter.countDown();
            intake.shutdownNow();
            aggregation.shutdownNow();
            writer.shutdown();
            assertTrue(writer.awaitTermination(5, SECONDS));
        }
    }

    static PipelineConfig limits(int prefetch, int global, int resort, int publications) {
        return new PipelineConfig(2, prefetch, 1024, global, resort, publications,
                2, 2, 1, 2, 1, Duration.ofSeconds(1));
    }

    static byte[] message(int resort, int event) {
        return String.format(Locale.ROOT, "{\"eventId\":\"%s\",\"resortID\":\"%d\","
                + "\"dayID\":\"017\",\"skierID\":\"42\",\"liftID\":\"24\",\"vertical\":200,"
                + "\"time\":10,\"timestamp\":\"2099-01-17T09:00:05Z\",\"serverId\":\"synthetic-stage2\"}",
                id(event), resort).getBytes(StandardCharsets.UTF_8);
    }

    static byte[] replace(byte[] json, String oldField, String newField) {
        return new String(json, StandardCharsets.UTF_8).replace(oldField, newField).getBytes(StandardCharsets.UTF_8);
    }

    static String id(int event) {
        return String.format(Locale.ROOT, "a2da7b4a-91fd-4191-b574-%012d", event);
    }

    static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, SECONDS), "Latch timed out");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }

    static final class ManualExecutor implements Executor {
        private final Queue<Runnable> queue = new ConcurrentLinkedQueue<>();
        private boolean reject;

        @Override
        public void execute(Runnable task) {
            if (reject) {
                throw new RejectedExecutionException("synthetic rejected execution");
            }
            queue.add(task);
        }

        void runOne() {
            Runnable next = queue.poll();
            assertNotNull(next);
            next.run();
        }

        int queued() {
            return queue.size();
        }

        void runAll() {
            for (int max = 100; !queue.isEmpty(); max--) {
                assertTrue(max > 0, "Executor did not stop scheduling work");
                runOne();
            }
        }
    }

    private static class Recorder implements ConsumerPipeline.ResortWork {
        final List<Claim> claims = new ArrayList<>();
        final List<String> actions = new ArrayList<>();
        java.util.function.Consumer<Claim> onAggregate = claim -> {};
        java.util.function.BiConsumer<Claim, ConsumerPipeline.Outcome> onComplete = (claim, outcome) -> {};

        @Override
        public void aggregate(Claim claim) {
            claims.add(claim);
            actions.add("aggregate-" + number(claim));
            onAggregate.accept(claim);
        }

        @Override
        public void complete(Claim claim, ConsumerPipeline.Outcome outcome) {
            actions.add("complete-" + number(claim));
            onComplete.accept(claim, outcome);
        }

        private int number(Claim claim) {
            return Integer.parseInt(claim.swipe().eventId().substring(24));
        }
    }

    private static final class Fixture extends Recorder {
        private final ManualExecutor intake = new ManualExecutor();
        private final ManualExecutor aggregate = new ManualExecutor();
        private final ManualExecutor writer = new ManualExecutor();
        private final AtomicBoolean owner = new AtomicBoolean(true);
        private final ConsumerPipeline pipeline;

        private Fixture(PipelineConfig limits) {
            this(limits, Set.of(), ValidatedSwipe::parse);
        }

        private Fixture(PipelineConfig limits, Set<String> committed, ConsumerPipeline.Parser parser) {
            pipeline = new ConsumerPipeline(limits, committed, owner::get, json -> Set.of(),
                    this, parser, intake, aggregate, writer, false);
            assertTrue(pipeline.openChannel(1, 1));
            assertTrue(pipeline.openChannel(2, 1));
        }

        void receive(int resort, long tag, int event) {
            assertEquals(ConsumerPipeline.Receipt.HELD, pipeline.receive(resort, 1, tag, message(resort, event)));
        }

        ConsumerPipeline.DeliveryState state(int resort, long tag) {
            return pipeline.deliveryState(resort, 1, tag);
        }

        Attempt outcome(Claim claim, ConsumerPipeline.Outcome outcome) {
            Attempt attempt = pipeline.beginAttempt(claim);
            assertNotNull(attempt);
            assertEquals(claim, attempt.claim());
            assertTrue(pipeline.postOutcome(attempt, outcome));
            return attempt;
        }

        List<String> claimedIds() {
            var ids = new ArrayList<String>();
            for (Claim claim : claims) {
                ids.add(claim.swipe().eventId());
            }
            return ids;
        }

        void pump() {
            for (int max = 100; !intake.queue.isEmpty() || !aggregate.queue.isEmpty(); max--) {
                assertTrue(max > 0, "Pipeline did not quiesce");
                intake.runAll();
                aggregate.runAll();
            }
        }
    }
}
