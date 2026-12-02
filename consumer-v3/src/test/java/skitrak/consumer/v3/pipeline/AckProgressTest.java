package skitrak.consumer.v3.pipeline;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class AckProgressTest {
    @Test
    void measuresContinuousGapAcrossMultipleUnresolvedHeads() {
        var progress = new AckProgress();
        for (long tag = 1; tag <= 4; tag++) progress.register(tag);
        markReady(progress, 4, 10);
        markReady(progress, 1, 15);
        progress.take(1, 1);
        assertTrue(progress.sent(1));

        var firstGap = progress.snapshot(1, true, 4, 20);
        assertTrue(firstGap.gapOpen);
        assertEquals(10, firstGap.openGapNanos);
        assertEquals(1, firstGap.completedUnacknowledged);
        assertEquals(0.75, firstGap.prefetchUtilization());

        markReady(progress, 2, 25);
        assertEquals(20, progress.snapshot(1, true, 4, 30).openGapNanos);
        markReady(progress, 3, 35);
        progress.take(4, 3);
        var sending = progress.snapshot(1, true, 4, 40);
        assertFalse(sending.gapOpen);
        assertEquals(25, sending.resolvedGapNanos);
        assertEquals(25, sending.maxResolvedGapNanos);
        assertEquals(1, sending.resolvedGaps);
        assertEquals(3, sending.completedUnacknowledged);
        assertEquals(3, sending.inFlightAckDeliveries);
        assertEquals(0.0, sending.prefetchUtilization());
        assertEquals(1.0, sending.averageAckBatchSize());
        assertTrue(progress.sent(4));
        assertEquals(2.0, progress.snapshot(1, true, 4, 40).averageAckBatchSize());
    }

    @Test
    void separatesAbandonedGapsAndDropsUnsentPrefixesAtChannelClose() {
        var progress = new AckProgress();
        progress.register(1);
        progress.register(2);
        progress.register(3);
        markReady(progress, 1, 5);
        progress.take(1, 1);
        markReady(progress, 3, 10);
        progress.close(35);
        var afterClose = progress.snapshot(1, false, 4, 50);
        assertFalse(afterClose.gapOpen);
        assertEquals(1, afterClose.abandonedGaps);
        assertEquals(25, afterClose.abandonedGapNanos);
        assertEquals(0, afterClose.resolvedGaps);
        assertEquals(0, afterClose.ackFramesSent);
        assertEquals(0, afterClose.completedUnacknowledged);
        assertFalse(progress.sent(1));

        progress.register(1);
        markReady(progress, 1, 55);
        progress.take(1, 1);
        assertTrue(progress.sent(1));
        var replacement = progress.snapshot(2, true, 4, 60);
        assertEquals(1, replacement.abandonedGaps);
        assertEquals(1, replacement.ackDeliveriesSent);
        assertFalse(replacement.gapOpen);
    }
    @Test
    void atomicDuplicateCompletionCreatesNoArtificialGap() {
        var progress = new AckProgress();
        progress.register(1);
        progress.register(2);
        progress.ready(2);
        progress.ready(1);
        progress.updateGap(10);
        var snapshot = progress.snapshot(1, true, 2, 15);
        assertFalse(snapshot.gapOpen);
        assertEquals(0, snapshot.resolvedGaps);
        assertEquals(2, snapshot.completedUnacknowledged);
    }

    private void markReady(AckProgress progress, long tag, long now) {
        progress.ready(tag);
        progress.updateGap(now);
    }

}
