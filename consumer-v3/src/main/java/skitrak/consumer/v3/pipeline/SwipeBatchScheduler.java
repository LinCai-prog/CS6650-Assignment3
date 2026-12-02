package skitrak.consumer.v3.pipeline;

import skitrak.consumer.v3.pipeline.BatchMetrics.Trigger;
import skitrak.consumer.v3.pipeline.BatchMetrics.Latency;
import skitrak.consumer.v3.pipeline.BatchMetrics.Timing;
import skitrak.consumer.v3.pipeline.ConsumerPipeline.Attempt;
import skitrak.consumer.v3.storage.FencedOutException;
import skitrak.consumer.v3.storage.SwipeBatchWriter;

import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.LongSupplier;

/** A single selector, called under the pipeline lock. JSON assembly and JDBC run on writer threads. */
final class SwipeBatchScheduler {
    @FunctionalInterface
    interface Timer {
        /** Enqueue a wake-up and return a nonblocking cancellation handle. */
        Runnable schedule(Runnable wakeup, long delayNanos);
    }

    private final ConsumerPipeline pipeline;
    private final Object lock;
    private final BatchConfig config;
    private final LongSupplier nanoTime;
    private final Timer timer;
    private final DatabaseCircuitBreaker breaker;
    private final long startedAt;
    private final List<ArrayDeque<Entry>> queues = new ArrayList<>();
    private final Map<Trigger, Long> byTrigger = new EnumMap<>(Trigger.class);
    private final Map<Integer, Long> bySize = new HashMap<>();
    private final Map<Latency, Timing> timings = new EnumMap<>(Latency.class);
    private final long[] transactionLatencyBins = new long[55];
    private int nextResort;
    private int buffered;
    private int inFlight;
    private long batchNumber;
    private boolean draining;
    private long drainStarted;
    private boolean pullScheduled;
    private Alarm alarm;

    SwipeBatchScheduler(ConsumerPipeline pipeline, Object lock, BatchConfig config, int resorts,
                        LongSupplier nanoTime, Timer timer, DatabaseCircuitBreaker breaker) {
        this.pipeline = pipeline;
        this.lock = lock;
        this.config = config;
        this.nanoTime = nanoTime;
        this.timer = timer;
        this.breaker = breaker;
        startedAt = nanoTime.getAsLong();
        for (int i = 0; i < resorts; i++) {
            queues.add(new ArrayDeque<>());
        }
    }

    void offerReserved(Attempt attempt) {
        queues.get(attempt.claim().swipe().resort() - 1).addLast(new Entry(attempt, nanoTime.getAsLong()));
        buffered++;
        writerAvailable();
    }

    boolean hasBuffered() { return buffered != 0; }

    void expire(Attempt attempt) {
        var queue = queues.get(attempt.claim().swipe().resort() - 1);
        if (queue.removeIf(entry -> entry.attempt == attempt)) {
            buffered--;
            pipeline.expireWrite(attempt);
            writerAvailable();
        }
    }

    void drain() {
        if (!draining) {
            draining = true;
            drainStarted = nanoTime.getAsLong();
        }
        writerAvailable();
    }

    BatchMetrics metrics(int unresolved, int outstanding, long confirmed, long alreadyPresent, long duplicates) {
        return new BatchMetrics(buffered, inFlight, unresolved, outstanding, nanoTime.getAsLong() - startedAt,
                confirmed, alreadyPresent, duplicates, byTrigger, bySize, timings, transactionLatencyBins);
    }

    void writerAvailable() {
        if (pullScheduled || !pipeline.writerCanPull()) {
            cancelAlarm();
            return;
        }
        long now = nanoTime.getAsLong();
        long delay = nextWorkDelay(now);
        if (delay == Long.MAX_VALUE) {
            cancelAlarm();
        } else if (delay <= 0) {
            cancelAlarm();
            // Schedule at most one pull under the lock. The worker pulls before waking the next.
            pullScheduled = pipeline.dispatchWriter(this::writeNext);
        } else {
            arm(now, delay);
        }
    }

    private long nextWorkDelay(long now) {
        if (breaker != null && breaker.state() == DatabaseCircuitBreaker.State.OPEN) {
            return breaker.cooldownRemaining(now);
        }
        if (breaker != null && !breaker.permitsRealBatch()) return Long.MAX_VALUE;
        long batchDelay = buffered == 0 ? Long.MAX_VALUE : batchReady(now) ? 0 : remainingWait(now);
        return Math.min(batchDelay, pipeline.verificationDelay(now));
    }

    private boolean batchReady(long now) {
        return buffered != 0 && ((breaker != null && breaker.verifyingRealBatch()) || isReady(now));
    }

    private void writeNext(SwipeBatchWriter writer) {
        Runnable operation;
        synchronized (lock) {
            pullScheduled = false;
            long now = nanoTime.getAsLong();
            if (!pipeline.writesAllowed() || nextWorkDelay(now) > 0) return;
            if (breaker != null && breaker.state() == DatabaseCircuitBreaker.State.OPEN) {
                long ticket = breaker.beginProbe();
                operation = () -> probe(writer, ticket);
            } else if (batchReady(now)) {
                // Save the trigger before leaving VERIFY_REAL_BATCH.
                List<Entry> batch = takeBatch(now);
                long ticket = breaker == null ? 0 : breaker.beginRealBatch();
                long number = ++batchNumber;
                long forcedAge = draining ? now - drainStarted : 0;
                inFlight += batch.size();
                operation = () -> write(number, batch, writer, ticket, now, forcedAge);
            } else {
                var checks = pipeline.takeVerification();
                operation = () -> pipeline.verifyExhausted(writer, checks);
            }
            writerAvailable();
        }
        operation.run();
    }

    private void probe(SwipeBatchWriter writer, long ticket) {
        SQLException failure = null;
        try {
            writer.probeRecovery();
        } catch (SQLException rejected) {
            failure = rejected;
        }
        synchronized (lock) {
            handleSystemFailure(WriteRecovery.classify(failure, 0), failure);
            breaker.finishProbe(ticket, failure == null, nanoTime.getAsLong());
            stateChanged();
        }
    }

    private void recordScheduling(List<Entry> batch, long pulledAt, long forcedAge) {
        long oldestAge = 0;
        long newestAge = Long.MAX_VALUE;
        for (Entry entry : batch) {
            long age = pulledAt - entry.bufferedAt;
            oldestAge = Math.max(oldestAge, age);
            newestAge = Math.min(newestAge, age);
        }
        long eligibleAge = Math.max(forcedAge, oldestAge - config.flushNanos);
        if (batch.size() == config.targetSize) {
            eligibleAge = Math.max(eligibleAge, newestAge);
        }
        long bufferTotal = 0;
        long writerTotal = 0;
        for (Entry entry : batch) {
            long age = pulledAt - entry.bufferedAt;
            long writerWait = Math.min(age, eligibleAge);
            writerTotal += writerWait;
            bufferTotal += age - writerWait;
        }
        synchronized (lock) {
            record(Latency.BUFFER_WAIT, batch.size(), bufferTotal, Math.max(0, oldestAge - eligibleAge));
            record(Latency.WRITER_WAIT, batch.size(), writerTotal, Math.min(oldestAge, eligibleAge));
        }
    }

    private void recordJdbc(long checkoutNanos, long transactionNanos) {
        synchronized (lock) {
            if (checkoutNanos >= 0) {
                record(Latency.CONNECTION_ACQUISITION, 1, checkoutNanos, checkoutNanos);
            }
            if (transactionNanos >= 0) {
                record(Latency.TRANSACTION, 1, transactionNanos, transactionNanos);
                long micros = (transactionNanos + 999) / 1000;
                int bucket = micros <= 1 ? 0 : Long.SIZE - Long.numberOfLeadingZeros(micros - 1);
                transactionLatencyBins[bucket]++;
            }
        }
    }

    private void record(Latency kind, long count, long total, long maximum) {
        var previous = timings.get(kind);
        timings.put(kind, previous == null ? new Timing(count, total, maximum)
                : new Timing(previous.samples() + count, previous.totalNanos() + total,
                        Math.max(previous.maxNanos(), maximum)));
    }

    private void write(long number, List<Entry> batch, SwipeBatchWriter writer, long ticket,
                       long pulledAt, long forcedAge) {
        String json = prepareForJdbc(batch);
        synchronized (lock) {
            if (json == null) {
                if (breaker != null) breaker.skipRealBatch(ticket);
                stateChanged();
                return;
            }
            byTrigger.merge(batch.get(0).trigger, 1L, Long::sum);
            bySize.merge(batch.size(), 1L, Long::sum);
        }
        recordScheduling(batch, pulledAt, forcedAge);
        Set<String> inserted;
        try {
            try {
                inserted = writer.writeBatch(json, this::recordJdbc);
            } finally {
                synchronized (lock) { inFlight -= batch.size(); }
            }
        } catch (SQLException failure) {
            if (failure instanceof FencedOutException) pipeline.closeFencedIntake();
            var recovery = observeBatch(ticket, failure, batch.size(), false);
            postResults(number, batch, Set.of(), failure, recovery);
            return;
        }
        long matched = batch.stream().filter(entry -> inserted.contains(entry.attempt.claim().swipe().eventId())).count();
        if (matched != inserted.size()) {
            throw new IllegalStateException("PostgreSQL returned an event ID outside the submitted batch");
        }
        postResults(number, batch, inserted, null, observeBatch(ticket, null, batch.size(), !inserted.isEmpty()));
    }

    private WriteRecovery observeBatch(long ticket, SQLException failure, int size, boolean inserted) {
        if (breaker == null) return null;
        var result = WriteRecovery.classify(failure, size);
        synchronized (lock) {
            handleSystemFailure(result, failure);
            breaker.finishRealBatch(ticket, result.disposition, inserted, nanoTime.getAsLong());
            stateChanged();
        }
        return result;
    }

    private void handleSystemFailure(WriteRecovery result, SQLException failure) {
        if (result.disposition == WriteRecovery.Disposition.STOP) {
            pipeline.fail(new IllegalStateException("Database write requires operator action", failure));
        } else if (result.disposition == WriteRecovery.Disposition.FENCED) {
            pipeline.closeFencedIntake();
        }
    }

    private void stateChanged() {
        pipeline.scheduleArbiter();
        writerAvailable();
    }

    private void postResults(long number, List<Entry> batch, Set<String> inserted, SQLException failure,
                             WriteRecovery recovery) {
        for (int i = 0; i < batch.size(); i++) {
            Attempt attempt = batch.get(i).attempt;
            boolean newRow = inserted.contains(attempt.claim().swipe().eventId());
            pipeline.postBatchResult(new BatchWriteResult(attempt, number, i + 1, batch.size(), newRow, failure,
                    recovery));
        }
    }

    private String prepareForJdbc(List<Entry> batch) {
        while (!batch.isEmpty()) {
            StringJoiner json = new StringJoiner(",", "[", "]");
            for (Entry entry : batch) {
                json.add(entry.attempt.claim().swipe().json());
            }
            String payload = json.toString();
            synchronized (lock) {
                int before = batch.size();
                if (!pipeline.writesAllowed()) {
                    inFlight -= before;
                    return null;
                }
                long now = nanoTime.getAsLong();
                batch.removeIf(entry -> pipeline.expireIfDue(entry.attempt, now));
                inFlight -= before - batch.size();
                if (batch.size() == before) {
                    for (Entry entry : batch) pipeline.startWrite(entry.attempt, now);
                    return payload;
                }
            }
        }
        return null;
    }

    private boolean isReady(long now) {
        return config.mode == BatchConfig.Mode.MIXED ? mixedTrigger(now) != null : readyResort(now) >= 0;
    }

    private Trigger mixedTrigger(long now) {
        if (draining) {
            return Trigger.FORCED;
        }
        if (buffered >= config.targetSize) {
            return Trigger.SIZE;
        }
        return remainingWait(now) <= 0 ? Trigger.TIME : null;
    }

    private Trigger resortTrigger(ArrayDeque<Entry> queue, long now) {
        if (queue.isEmpty()) {
            return null;
        }
        if (draining) {
            return Trigger.FORCED;
        }
        if (queue.size() >= config.targetSize) {
            return Trigger.SIZE;
        }
        return remainingWait(queue.getFirst(), now) <= 0 ? Trigger.TIME : null;
    }

    private int readyResort(long now) {
        return readyResort(now, false);
    }

    private int readyResort(long now, boolean immediately) {
        for (int offset = 0; offset < queues.size(); offset++) {
            int resort = (nextResort + offset) % queues.size();
            if (immediately ? !queues.get(resort).isEmpty() : resortTrigger(queues.get(resort), now) != null) {
                return resort;
            }
        }
        return -1;
    }

    private List<Entry> takeBatch(long now) {
        boolean mixed = config.mode == BatchConfig.Mode.MIXED;
        boolean recovery = breaker != null && breaker.verifyingRealBatch() && !draining;
        int resort = mixed ? nextResort : readyResort(now, recovery);
        Trigger trigger = recovery ? Trigger.RECOVERY : mixed ? mixedTrigger(now) : resortTrigger(queues.get(resort), now);
        int size = Math.min(config.targetSize, mixed ? buffered : queues.get(resort).size());
        List<Entry> batch = new ArrayList<>(size);
        while (batch.size() < size) {
            ArrayDeque<Entry> queue = queues.get(resort);
            if (!queue.isEmpty()) {
                Entry entry = queue.removeFirst();
                pipeline.cancelExpiry(entry.attempt);
                entry.trigger = trigger;
                batch.add(entry);
                buffered--;
                nextResort = (resort + 1) % queues.size();
            }
            if (mixed) {
                resort = (resort + 1) % queues.size();
            }
        }
        return batch;
    }

    private long remainingWait(long now) {
        long remaining = config.flushNanos;
        for (ArrayDeque<Entry> queue : queues) {
            if (!queue.isEmpty()) {
                remaining = Math.min(remaining, remainingWait(queue.getFirst(), now));
            }
        }
        return remaining;
    }

    private long remainingWait(Entry entry, long now) {
        return config.flushNanos - (now - entry.bufferedAt);
    }

    private void arm(long now, long delay) {
        long due = now + delay;
        if (alarm != null && alarm.due == due) {
            return;
        }
        cancelAlarm();
        Alarm wakeup = new Alarm(due);
        alarm = wakeup;
        try {
            wakeup.cancel = timer.schedule(() -> onAlarm(wakeup), delay);
        } catch (RuntimeException failure) {
            alarm = null;
            pipeline.fail(failure);
        }
    }

    private void onAlarm(Alarm wakeup) {
        synchronized (lock) {
            if (alarm == wakeup) {
                alarm = null;
                writerAvailable();
            }
        }
    }

    private void cancelAlarm() {
        if (alarm != null) {
            alarm.cancel.run();
            alarm = null;
        }
    }

    private static final class Alarm {
        private final long due;
        private Runnable cancel;

        private Alarm(long due) {
            this.due = due;
        }
    }

    private static final class Entry {
        private final Attempt attempt;
        private final long bufferedAt;
        private Trigger trigger;

        private Entry(Attempt attempt, long bufferedAt) {
            this.attempt = attempt;
            this.bufferedAt = bufferedAt;
        }
    }
}
