package skitrak.consumer.v3.pipeline;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.time.Duration;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static skitrak.consumer.v3.pipeline.ConsumerPipelineTest.*;

class ResortSerialExecutorTest {
    @Test
    void elapsedQuantumYieldsAtTheThresholdBeforeTheTaskLimit() {
        var pool = new ManualExecutor();
        var time = new AtomicLong();
        var limits = new PipelineConfig(2, 4, 1024, 4, 4, 8, 1, 1, 1, 2, 10, Duration.ofNanos(10));
        var hot = new ResortSerialExecutor(pool, limits, failure -> fail(failure), time::get);
        var quiet = new ResortSerialExecutor(pool, limits, failure -> fail(failure), time::get);
        var hits = new ArrayList<String>();
        hot.offerIntake(() -> { hits.add("before limit"); time.set(9); });
        hot.offerIntake(() -> { hits.add("at limit"); time.set(10); });
        hot.offerIntake(() -> hits.add("continuation"));
        quiet.offerIntake(() -> hits.add("quiet"));
        pool.runOne();
        assertEquals(List.of("before limit", "at limit"), hits);
        assertEquals(2, pool.queued());
        pool.runAll();
        assertEquals(List.of("before limit", "at limit", "quiet", "continuation"), hits);
    }

    @Test
    void enqueueAtDrainRelinquishAndAfterIdleNeverLosesAWakeup() throws Exception {
        var pool = new ManualExecutor();
        var clockReads = new AtomicInteger();
        var atBoundary = new CountDownLatch(1);
        var finishDrain = new CountDownLatch(1);
        var limits = limits(8, 3, 3, 6);
        var lane = new ResortSerialExecutor(pool, limits, failure -> fail(failure), () -> {
            if (clockReads.incrementAndGet() == 2) {
                atBoundary.countDown();
                await(finishDrain);
            }
            return 0;
        });
        var hits = new ArrayList<String>();
        lane.offerIntake(() -> hits.add("initial"));
        var worker = Executors.newSingleThreadExecutor();
        try {
            var drain = worker.submit(pool::runOne);
            await(atBoundary);
            assertEquals(0, pool.queued());
            lane.offerCompletion(() -> hits.add("racing"));
            assertEquals(0, pool.queued()); // The running worker still owns the lane.
            finishDrain.countDown();
            drain.get(5, SECONDS);
            assertEquals(1, pool.queued()); // Relinquishing must arrange exactly one successor.
            pool.runOne();
            assertTrue(lane.isIdle());
            lane.offerIntake(() -> hits.add("after idle"));
            assertEquals(1, pool.queued());
            pool.runOne();
            assertEquals(List.of("initial", "racing", "after idle"), hits);
            assertTrue(lane.isIdle());
        } finally {
            finishDrain.countDown();
            worker.shutdownNow();
        }
    }

    @Test
    void quantumYieldsAtTailWhileHotResortContinuesSubmitting() {
        var pool = new ManualExecutor();
        var limits = limits(8, 3, 3, 6);
        var hot = new ResortSerialExecutor(pool, limits, failure -> fail(failure));
        var quiet = new ResortSerialExecutor(pool, limits, failure -> fail(failure));
        var hits = new ArrayList<String>();
        hot.offerIntake(new Runnable() {
            @Override
            public void run() {
                hits.add("hot");
                if (hits.size() < 6) {
                    hot.offerIntake(this);
                }
            }
        });
        quiet.offerIntake(() -> hits.add("quiet"));
        pool.runAll();
        assertEquals(List.of("hot", "quiet", "hot", "hot", "hot", "hot"), hits);
        assertTrue(hot.isIdle());
        assertTrue(quiet.isIdle());
        hot.offerIntake(() -> hits.add("after-idle"));
        pool.runAll();
        assertEquals("after-idle", hits.get(6));
    }

    @Test
    void enqueuesDuringActiveDrainYieldOnceAndOtherResortsRunInParallel() throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        var hotRunning = new CountDownLatch(1);
        var releaseHot = new CountDownLatch(1);
        var quietRunning = new CountDownLatch(1);
        var hotFinished = new CountDownLatch(2);
        var concurrentHotOwners = new AtomicInteger();
        var maxOwners = new AtomicInteger();
        var limits = limits(8, 3, 3, 6);
        var hot = new ResortSerialExecutor(pool, limits, failure -> fail(failure));
        var quiet = new ResortSerialExecutor(pool, limits, failure -> fail(failure));
        try {
            hot.offerIntake(() -> {
                maxOwners.accumulateAndGet(concurrentHotOwners.incrementAndGet(), Math::max);
                hotRunning.countDown();
                await(releaseHot);
                concurrentHotOwners.decrementAndGet();
            });
            await(hotRunning);
            hot.offerIntake(() -> {
                maxOwners.accumulateAndGet(concurrentHotOwners.incrementAndGet(), Math::max);
                concurrentHotOwners.decrementAndGet();
                hotFinished.countDown();
            });
            hot.offerCompletion(() -> {
                maxOwners.accumulateAndGet(concurrentHotOwners.incrementAndGet(), Math::max);
                concurrentHotOwners.decrementAndGet();
                hotFinished.countDown();
            });
            quiet.offerIntake(quietRunning::countDown);
            await(quietRunning);
            assertEquals(2, hotFinished.getCount());
            releaseHot.countDown();
            await(hotFinished);
            assertEquals(1, maxOwners.get());
        } finally {
            releaseHot.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(5, SECONDS));
        }
    }

    @Test
    void fullIntakeStillHasIndependentCompletionSlots() {
        var pool = new ManualExecutor();
        var lane = new ResortSerialExecutor(pool, limits(4, 2, 2, 4), failure -> fail(failure));
        List<String> hits = new ArrayList<>();
        lane.offerIntake(() -> hits.add("a"));
        lane.offerIntake(() -> hits.add("b"));
        assertThrows(IllegalStateException.class, () -> lane.offerIntake(() -> fail("Intake overflow")));
        lane.offerCompletion(() -> hits.add("result-a"));
        lane.offerCompletion(() -> hits.add("result-b"));
        assertThrows(IllegalStateException.class, () -> lane.offerCompletion(() -> fail("Outcome overflow")));
        pool.runAll();
        assertEquals(List.of("result-a", "result-b", "a", "b"), hits);
    }
}
