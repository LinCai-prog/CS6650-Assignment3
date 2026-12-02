package skitrak.consumer.v3.leaderboard;

import model.LeaderboardUpdate;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class OrderedPublicationTest {
    @Test
    void fenceAllowsAnInFlightConfirmationButStopsTheQueuedSuccessor() {
        verifyFenceDuringSend(true);
    }

    @Test
    void fenceStopsAnInFlightFailureFromSchedulingARetryOrSuccessor() {
        verifyFenceDuringSend(false);
    }

    private void verifyFenceDuringSend(boolean replyConfirmed) {
        var active = new AtomicBoolean(true);
        var scheduled = new ArrayDeque<Runnable>();
        var attempts = new ArrayList<Long>();
        var firstCreditReturns = new AtomicInteger();
        var secondCreditReturns = new AtomicInteger();
        var publication = new OrderedPublication(active::get, frame -> {
            attempts.add(frame.getVersion());
            // Model ownership loss after the send starts and before the transport reports its result.
            active.set(false);
            if (!replyConfirmed) {
                throw new IOException("Synthetic lost publisher confirmation after fence");
            }
        }, Duration.ofMillis(1), (task, delay) -> scheduled.addLast(task));

        long base = LeaderboardUpdate.VERSION_RANGE;
        publication.offer(update(base + 1), firstCreditReturns::incrementAndGet);
        publication.offer(update(base + 2), secondCreditReturns::incrementAndGet);
        assertEquals(1, scheduled.size());
        scheduled.removeFirst().run();

        assertEquals(List.of(base + 1), attempts);
        assertTrue(scheduled.isEmpty());
        assertEquals(replyConfirmed ? 1 : 0, firstCreditReturns.get());
        assertEquals(0, secondCreditReturns.get());
        var metrics = publication.metrics();
        assertEquals(replyConfirmed ? 1 : 2, metrics.queued);
        assertEquals(replyConfirmed ? 1 : 0, metrics.confirmed);
        assertEquals(replyConfirmed ? 0 : 1, metrics.failedAttempts);
        assertThrows(IllegalStateException.class, publication::close);
    }

    private LeaderboardUpdate update(long version) {
        return new LeaderboardUpdate("event-" + version, "1", "1", version, null, null,
                List.of(), 1, false);
    }
}
