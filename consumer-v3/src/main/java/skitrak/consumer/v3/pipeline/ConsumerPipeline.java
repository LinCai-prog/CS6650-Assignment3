package skitrak.consumer.v3.pipeline;

import skitrak.consumer.v3.storage.PostgresConsumerStore.StartedOwner;
import skitrak.consumer.v3.storage.FencedOutException;
import skitrak.consumer.v3.storage.SwipeBatchWriter;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** Ordered intake, lifecycle admission, and optional automatic PostgreSQL batch writes. */
public final class ConsumerPipeline implements AutoCloseable {
    public enum Receipt { HELD, FULL, STALE_CHANNEL, CLOSED }
    public enum DeliveryState { HELD, ATTACHED, ACK_READY, INVALID, CONFLICT }
    public enum Outcome {
        COMMITTED, RETAIN_FOR_RETRY, OWNERSHIP_LOST, PERMANENT_ROLLBACK, FAILED_AFTER_DURABLE_HANDOFF
    }

    @FunctionalInterface
    public interface DeadLetterSink {
        /** Return after a routed, durable publish is confirmed. The body may be absent for oversized input. */
        void publish(DeadLetter letter) throws Exception;
    }

    /** Both callbacks run on the claim's resort lane and must return without blocking. */
    public interface ResortWork {
        /** Apply the admitted event. The configured batch scheduler enqueues it after this returns. */
        void aggregate(Claim claim);

        /** Handle a classified result before the pipeline updates ID and delivery state. */
        void complete(Claim claim, Outcome outcome);

        /** Automatic writer results carry exact attempt identity and the database evidence. */
        default void completeWrite(BatchWriteResult result) {
            complete(result.attempt().claim(), result.outcome());
        }

        /** Nonblocking notification for later retry policy after the prior attempt has been consumed. */
        default void afterWriteResult(BatchWriteResult result) {}
    }

    @FunctionalInterface
    interface Parser {
        ValidatedSwipe parse(int resort, byte[] body);
    }

    private final Object lock = new Object();
    private final PipelineConfig config;
    private final Executor intake;
    private final Executor aggregation;
    private final Executor writers;
    private final List<ExecutorService> ownedPools;
    private final SwipeBatchWriter batchWriter;
    private final BooleanSupplier ownerActive;
    private final ResortWork work;
    private final Parser parser;
    private final LongSupplier nanoTime;
    private final SwipeBatchScheduler batchScheduler;
    private final ScheduledThreadPoolExecutor ownedBatchTimer;
    private final SwipeBatchScheduler.Timer batchTimer;
    private final RecoveryConfig recovery;
    private final DatabaseCircuitBreaker breaker;
    private final DeadLetterSink deadLetters;
    private final ScheduledThreadPoolExecutor deadLetterWorker;
    private final Semaphore events;
    private final Semaphore writerTickets;
    private final HashSet<String> committed;
    private final Map<String, Claim> pending = new HashMap<>();
    private final Set<Claim> awaitingVerification = new LinkedHashSet<>();
    private final ArrayDeque<Resort> ready = new ArrayDeque<>();
    private final List<Resort> resorts = new ArrayList<>();
    private int availablePublication;
    private int unresolvedWrites;
    private long confirmedWrites;
    private long alreadyPresentWrites;
    private long duplicateDeliveries;
    private boolean arbiterScheduled;
    private boolean intakeOpen = true;
    private boolean writerFenced;
    private boolean executorsClosed;
    private boolean aborted;
    private int delayedRetries;
    private long writeRetries;
    private long writeAttempts;
    private long exhaustionCount;
    private long presenceConfirmations;
    private long presenceAbsences;
    private long presenceFailures;
    private long authorizedReplayAttempts;
    private long backoffSamples;
    private long scheduledBackoffNanos;
    private long observedBackoffNanos;
    private boolean verificationInFlight;
    private boolean verificationDelayed;
    private long verificationRetryAt;
    private Claim halfOpenAdmission;
    private long confirmedDeadLetters;
    private long deadLetterFailures;
    private RuntimeException failure;

    /** Start this gate only after the owner has recovered and its downstream state is ready. */
    public ConsumerPipeline(PipelineConfig config, StartedOwner owner, ResortWork work) {
        this(config, null, owner, work);
    }

    /** Connect the Stage 1 fenced writer and the Stage 3 hybrid scheduler. */
    public ConsumerPipeline(PipelineConfig config, BatchConfig batches, StartedOwner owner, ResortWork work) {
        this(config, batches, owner, work, null, null);
    }

    public ConsumerPipeline(PipelineConfig config, BatchConfig batches, StartedOwner owner, ResortWork work,
                            RecoveryConfig recovery, DeadLetterSink deadLetters) {
        this(config, owner.snapshot().eventIds(), owner.writer()::isActive,
                owner.writer(), work, ValidatedSwipe::parse,
                pool(config.intakeThreads, "intake"), pool(config.aggregationThreads, "aggregator"),
                pool(config.writerThreads, "writer"), true, batches, System::nanoTime, null, recovery, deadLetters);
    }

    /** Test executors must enqueue asynchronously and must never run work on the caller's stack. */
    ConsumerPipeline(PipelineConfig config, Set<String> committedIds, BooleanSupplier ownerActive,
                     SwipeBatchWriter batchWriter, ResortWork work, Parser parser,
                     Executor intake, Executor aggregation, Executor writers, boolean ownsPools) {
        this(config, committedIds, ownerActive, batchWriter, work, parser, intake, aggregation,
                writers, ownsPools, null, System::nanoTime, null);
    }

    ConsumerPipeline(PipelineConfig config, Set<String> committedIds, BooleanSupplier ownerActive,
                     SwipeBatchWriter batchWriter, ResortWork work, Parser parser,
                     Executor intake, Executor aggregation, Executor writers, boolean ownsPools,
                     BatchConfig batches, LongSupplier nanoTime, SwipeBatchScheduler.Timer testTimer) {
        this(config, committedIds, ownerActive, batchWriter, work, parser, intake, aggregation, writers, ownsPools,
                batches, nanoTime, testTimer, null, null);
    }

    ConsumerPipeline(PipelineConfig config, Set<String> committedIds, BooleanSupplier ownerActive,
                     SwipeBatchWriter batchWriter, ResortWork work, Parser parser,
                     Executor intake, Executor aggregation, Executor writers, boolean ownsPools,
                     BatchConfig batches, LongSupplier nanoTime, SwipeBatchScheduler.Timer testTimer,
                     RecoveryConfig recovery, DeadLetterSink deadLetters) {
        this.config = Objects.requireNonNull(config);
        this.committed = new HashSet<>(committedIds);
        this.ownerActive = Objects.requireNonNull(ownerActive);
        this.batchWriter = Objects.requireNonNull(batchWriter);
        this.work = Objects.requireNonNull(work);
        this.parser = Objects.requireNonNull(parser);
        this.nanoTime = Objects.requireNonNull(nanoTime);
        this.intake = intake;
        this.aggregation = aggregation;
        this.writers = writers;
        ownedPools = ownsPools ? List.of((ExecutorService) intake, (ExecutorService) aggregation,
                (ExecutorService) writers) : List.of();
        events = new Semaphore(config.globalCapacity);
        writerTickets = new Semaphore(config.writerThreads);
        availablePublication = config.publicationCapacity;
        if (recovery != null && (batches == null || deadLetters == null)) {
            throw new IllegalArgumentException("Recovery requires batch writes and a dead-letter sink");
        }
        this.recovery = recovery;
        this.breaker = recovery == null ? null : new DatabaseCircuitBreaker(recovery);
        this.deadLetters = deadLetters;
        this.deadLetterWorker = recovery == null ? null : timer("dead-letter");
        if (batches != null && testTimer == null) {
            ownedBatchTimer = timer("batch-timer");
        } else {
            ownedBatchTimer = null;
        }
        batchTimer = testTimer != null ? testTimer : (wake, delay) -> {
                    var future = ownedBatchTimer.schedule(wake, delay, TimeUnit.NANOSECONDS);
                    return () -> future.cancel(false);
                };
        batchScheduler = batches == null ? null : new SwipeBatchScheduler(this, lock, batches, config.resorts,
                nanoTime, batchTimer, breaker);
        for (int id = 1; id <= config.resorts; id++) {
            resorts.add(new Resort(id));
        }
    }

    public boolean openChannel(int resortId, long channelGeneration) {
        synchronized (lock) {
            Resort resort = resort(resortId);
            if (!canAdmit() || resort.channelOpen || channelGeneration <= resort.channelGeneration) {
                return false;
            }
            bindChannel(resort, channelGeneration, null);
            return true;
        }
    }

    /** Bind a dedicated channel worker. Returns zero if the resort cannot open a new channel. */
    public long openSettlementChannel(int resortId, Thread worker) {
        Objects.requireNonNull(worker);
        synchronized (lock) {
            Resort resort = resort(resortId);
            if (!canAdmit() || resort.channelOpen) {
                return 0;
            }
            long generation = Math.incrementExact(resort.channelGeneration);
            bindChannel(resort, generation, worker);
            return generation;
        }
    }

    private void bindChannel(Resort resort, long generation, Thread worker) {
        resort.channelOpen = true;
        resort.channelGeneration = generation;
        resort.lastTag = 0;
        resort.settlementWorker = worker;
    }

    public int resortCount() { return config.resorts; }

    public int prefetchPerResort() { return config.prefetch; }

    /** Called in receipt order by a resort's broker callback. The caller retains ownership of body. */
    public Receipt receive(int resortId, long channelGeneration, long tag, byte[] body) {
        Objects.requireNonNull(body);
        synchronized (lock) {
            Resort resort = resort(resortId);
            if (!canAdmit()) {
                return Receipt.CLOSED;
            }
            if (!resort.matches(channelGeneration) || tag <= resort.lastTag) {
                return Receipt.STALE_CHANNEL;
            }
            if (resort.deliveries.size() == config.prefetch) {
                return Receipt.FULL;
            }
            // A null body represents an oversized delivery without retaining its payload.
            Delivery delivery = new Delivery(resort, body.length <= config.maxBodyBytes ? body.clone() : null);
            delivery.tag = tag;
            resort.lastTag = tag;
            resort.deliveries.put(tag, delivery);
            if (resort.settlementWorker != null) {
                delivery.ackTag = tag;
                resort.ackProgress.register(tag);
            }
            resort.holding.addLast(delivery);
            scheduleParse(resort);
            return Receipt.HELD;
        }
    }

    /** Forget old tags after channel failure. A claim survives even if it loses every delivery. */
    public void invalidateChannel(int resortId, long channelGeneration) {
        synchronized (lock) {
            Resort resort = resort(resortId);
            if (!resort.matches(channelGeneration)) {
                return;
            }
            resort.channelOpen = false;
            LockSupport.unpark(resort.settlementWorker);
            resort.settlementWorker = null;
            resort.ackProgress.close(nanoTime.getAsLong());
            resort.deliveries.values().forEach(delivery -> {
                if (delivery.deadLetterTask != null) delivery.deadLetterTask.cancel(false);
                if (delivery.claim != null) {
                    delivery.claim.deliveries.remove(delivery);
                    delivery.claim = null;
                }
            });
            resort.deliveries.clear();
            resort.holding.clear();
            ready.remove(resort);
        }
    }

    public DeliveryState deliveryState(int resortId, long channelGeneration, long tag) {
        synchronized (lock) {
            Delivery delivery = findDelivery(resortId, channelGeneration, tag);
            return delivery == null ? null : delivery.state;
        }
    }

    /** Read bounded failure data for later DLQ routing. Oversized deliveries retain only a reason. */
    public FailureDelivery failedDelivery(int resortId, long channelGeneration, long tag) {
        synchronized (lock) {
            Delivery delivery = findDelivery(resortId, channelGeneration, tag);
            if (delivery == null || (delivery.state != DeliveryState.INVALID
                    && delivery.state != DeliveryState.CONFLICT)) {
                return null;
            }
            return new FailureDelivery(delivery.failureReason, delivery.body);
        }
    }

    /** Later DLQ code calls this only after a durable handoff for an invalid/conflicting delivery. */
    public boolean markDeadLettered(int resortId, long channelGeneration, long tag) {
        synchronized (lock) {
            Delivery delivery = findDelivery(resortId, channelGeneration, tag);
            if (delivery == null || (delivery.state != DeliveryState.INVALID
                    && delivery.state != DeliveryState.CONFLICT)) {
                return false;
            }
            markAckReady(delivery);
            signalAckProgress(delivery.resort);
            delivery.body = null;
            delivery.failureReason = null;
            return true;
        }
    }

    /** Retire an ACK-ready delivery in manual pipeline use. Broker channels use cumulative prefixes. */
    public boolean retireDelivery(int resortId, long channelGeneration, long tag) {
        synchronized (lock) {
            Delivery delivery = findDelivery(resortId, channelGeneration, tag);
            return delivery != null && delivery.state == DeliveryState.ACK_READY
                    && delivery.resort.settlementWorker == null
                    && delivery.resort.deliveries.remove(tag, delivery);
        }
    }

    /**
     * Transfer a contiguous prefix to its channel worker before the worker sends a cumulative ACK.
     * A zero tag means the prefix is too short. A failed send requires channel invalidation.
     */
    public long takeAckPrefix(int resortId, long channelGeneration, int minimum, int limit) {
        if (minimum < 1 || limit < minimum) {
            throw new IllegalArgumentException("Invalid ACK prefix limits");
        }
        synchronized (lock) {
            Resort resort = resort(resortId);
            if (aborted || !resort.matches(channelGeneration) || resort.settlementWorker != Thread.currentThread()
                    || resort.ackProgress.hasInFlight()) {
                return 0;
            }
            int count = 0;
            long last = 0;
            for (var entry : resort.deliveries.entrySet()) {
                if (entry.getValue().state != DeliveryState.ACK_READY) {
                    break;
                }
                last = entry.getKey();
                if (++count == limit) {
                    break;
                }
            }
            if (count < minimum) {
                return 0;
            }
            var records = resort.deliveries.keySet().iterator();
            for (int i = 0; i < count; i++) {
                records.next();
                records.remove();
            }
            resort.ackProgress.take(last, count);
            return last;
        }
    }

    /** Observe a local ACK transport return. RabbitMQ does not confirm consumer ACK frames. */
    public boolean ackPrefixSent(int resortId, long channelGeneration, long tag) {
        synchronized (lock) {
            Resort resort = resort(resortId);
            return !aborted && resort.matches(channelGeneration) && resort.settlementWorker == Thread.currentThread()
                    && resort.ackProgress.sent(tag);
        }
    }

    public AckMetrics ackMetrics(int resortId) {
        synchronized (lock) {
            Resort resort = resort(resortId);
            return resort.ackProgress.snapshot(resort.channelGeneration, resort.settlementWorker != null,
                    config.prefetch, nanoTime.getAsLong());
        }
    }

    /** Manual Stage 2 writer handoff, available when no batch scheduler is configured. */
    public boolean tryRunWriter(Consumer<SwipeBatchWriter> operation) {
        synchronized (lock) {
            return batchScheduler == null && dispatchWriter(Objects.requireNonNull(operation));
        }
    }

    // Scheduler calls these under the pipeline lock. JDBC runs outside the lock.
    boolean writesAllowed() {
        return !executorsClosed && failure == null && hasOwnership();
    }

    boolean writerCanPull() {
        return writesAllowed() && writerTickets.availablePermits() > 0;
    }

    boolean dispatchWriter(Consumer<SwipeBatchWriter> operation) {
        if (!writesAllowed() || !writerTickets.tryAcquire()) {
            return false;
        }
        try {
            writers.execute(() -> {
                try {
                    operation.accept(batchWriter);
                } catch (RuntimeException unexpected) {
                    fail(unexpected);
                } finally {
                    synchronized (lock) {
                        writerTickets.release();
                        canAdmit(); // A JDBC writer may have latched fencing while executing.
                        wakeBatchScheduler();
                    }
                }
            });
            return true;
        } catch (RejectedExecutionException rejected) {
            writerTickets.release();
            fail(rejected);
            return false;
        }
    }

    /** Manual Stage 2 write attempt. The configured scheduler owns attempts in Stage 3 mode. */
    public Attempt beginAttempt(Claim claim) {
        Objects.requireNonNull(claim);
        synchronized (lock) {
            return batchScheduler == null && claim.started ? reserveWrite(claim) : null;
        }
    }

    /** Manual resubmission for a retained result that has no automatic retry scheduled. */
    public boolean resubmitWrite(Claim claim) {
        Objects.requireNonNull(claim);
        synchronized (lock) {
            return batchScheduler != null && claim.writeUnresolved && !claim.retryScheduled && !claim.exhausted
                    && enqueueReservedWrite(claim);
        }
    }

    /** Explicitly approve one additional replay without renewing the claim's budget. */
    public boolean authorizeExhaustedReplay(String eventId) {
        synchronized (lock) {
            Claim claim = pending.get(eventId);
            if (claim == null || !claim.exhausted || !enqueueReservedWrite(claim, true)) return false;
            awaitingVerification.remove(claim);
            return true;
        }
    }

    public List<ExhaustedClaim> exhaustedClaims() {
        synchronized (lock) {
            var result = new ArrayList<ExhaustedClaim>();
            for (Claim claim : pending.values()) {
                if (claim.exhausted) {
                    result.add(new ExhaustedClaim(claim.swipe.eventId(), claim.writeAttempts, claim.commitUncertain));
                }
            }
            return List.copyOf(result);
        }
    }

    public static final class ExhaustedClaim {
        public final String eventId;
        public final long attempts;
        public final boolean commitUncertain;

        private ExhaustedClaim(String eventId, long attempts, boolean commitUncertain) {
            this.eventId = eventId;
            this.attempts = attempts;
            this.commitUncertain = commitUncertain;
        }
    }

    public RecoveryMetrics recoveryMetrics() {
        synchronized (lock) {
            if (breaker == null) throw new IllegalStateException("No automatic recovery configured");
            long now = nanoTime.getAsLong();
            long oldest = 0;
            int exhausted = 0;
            for (Claim claim : pending.values()) {
                if (claim.writeUnresolved) oldest = Math.max(oldest, now - claim.firstWriteAt);
                if (claim.exhausted) exhausted++;
            }
            return new RecoveryMetrics(breaker, delayedRetries, writeAttempts, writeRetries, confirmedDeadLetters,
                    deadLetterFailures, exhaustionCount, exhausted, presenceConfirmations, presenceFailures,
                    presenceAbsences, authorizedReplayAttempts, backoffSamples, scheduledBackoffNanos,
                    observedBackoffNanos, unresolvedWrites, oldest);
        }
    }

    public BatchMetrics batchMetrics() {
        synchronized (lock) {
            if (batchScheduler == null) {
                throw new IllegalStateException("No batch scheduler configured");
            }
            return batchScheduler.metrics(unresolvedWrites, pending.size(), confirmedWrites,
                    alreadyPresentWrites, duplicateDeliveries);
        }
    }

    private boolean enqueueReservedWrite(Claim claim) {
        return enqueueReservedWrite(claim, false);
    }

    private boolean enqueueReservedWrite(Claim claim, boolean approvedReplay) {
        Attempt attempt = reserveWrite(claim);
        if (attempt == null) {
            return false;
        }
        attempt.approvedReplay = approvedReplay;
        long now = nanoTime.getAsLong();
        if (expireIfDue(attempt, now)) return false;
        if (claim.writeUnresolved) {
            claim.writeUnresolved = false;
            claim.lastFailedWrite = null;
            unresolvedWrites--;
        }
        if (recovery != null && claim.writeAttempts > 0 && !approvedReplay) {
            attempt.cancelExpiry = batchTimer.schedule(() -> {
                synchronized (lock) { batchScheduler.expire(attempt); }
            }, remainingBudget(claim, now));
        }
        batchScheduler.offerReserved(attempt);
        return true;
    }

    void startWrite(Attempt attempt, long now) {
        Claim claim = attempt.claim;
        if (claim.writeAttempts++ == 0) claim.firstWriteAt = now;
        else writeRetries++;
        writeAttempts++;
        if (attempt.approvedReplay) authorizedReplayAttempts++;
    }

    void cancelExpiry(Attempt attempt) {
        if (attempt.cancelExpiry != null) {
            attempt.cancelExpiry.run();
            attempt.cancelExpiry = null;
        }
    }

    boolean expireIfDue(Attempt attempt, long now) {
        if (!attempt.approvedReplay && budgetSpent(attempt.claim, now)) {
            expireWrite(attempt);
            return true;
        }
        return false;
    }

    void expireWrite(Attempt attempt) {
        Claim claim = attempt.claim;
        if (claim.attempt != attempt || aborted) return;
        cancelExpiry(attempt);
        claim.attempt = null;
        exhaust(claim);
    }

    private boolean budgetSpent(Claim claim, long now) {
        return recovery != null && claim.writeAttempts > 0
                && (claim.writeAttempts >= recovery.maxAttempts || remainingBudget(claim, now) <= 0);
    }

    private long remainingBudget(Claim claim, long now) {
        return recovery.retryWindow - (now - claim.firstWriteAt);
    }

    private void exhaust(Claim claim) {
        if (!claim.exhausted) {
            claim.exhausted = true;
            exhaustionCount++;
        }
        if (!claim.writeUnresolved) {
            claim.writeUnresolved = true;
            unresolvedWrites++;
        }
        awaitingVerification.add(claim);
        finishRecoveryAdmission(claim);
        wakeBatchScheduler();
    }

    long verificationDelay(long now) {
        if (verificationInFlight || awaitingVerification.isEmpty()) return Long.MAX_VALUE;
        return verificationDelayed ? Math.max(0, verificationRetryAt - now) : 0;
    }

    List<Attempt> takeVerification() {
        var checks = new ArrayList<Attempt>();
        var waiting = awaitingVerification.iterator();
        while (waiting.hasNext() && checks.size() < 256) {
            Claim claim = waiting.next();
            waiting.remove();
            if (current(claim) && claim.exhausted && claim.attempt == null) {
                claim.attempt = new Attempt(claim, false);
                checks.add(claim.attempt);
            }
        }
        verificationInFlight = !checks.isEmpty();
        verificationDelayed = false;
        return checks;
    }

    void verifyExhausted(SwipeBatchWriter writer, List<Attempt> checks) {
        if (checks.isEmpty()) return;
        Set<String> found = Set.of();
        SQLException failure = null;
        try {
            Set<String> ids = new HashSet<>();
            for (Attempt check : checks) ids.add(check.claim.swipe.eventId());
            found = writer.findCommitted(ids);
        } catch (SQLException unavailable) {
            failure = unavailable;
        }
        synchronized (lock) {
            verificationInFlight = false;
            if (aborted) return;
            boolean retryLookup = false;
            if (failure != null) {
                presenceFailures++;
                if (failure instanceof FencedOutException) closeFencedIntake();
                retryLookup = WriteRecovery.classify(failure, 0).disposition == WriteRecovery.Disposition.RETRY;
            }
            for (Attempt check : checks) {
                Claim claim = check.claim;
                if (!current(claim) || claim.attempt != check) continue;
                if (hasOwnership() && found.contains(claim.swipe.eventId())) {
                    if (postOutcome(check, Outcome.COMMITTED)) presenceConfirmations++;
                } else {
                    // An absent row does not rule out an older transaction whose outcome is unknown.
                    claim.attempt = null;
                    if (failure == null && hasOwnership()) presenceAbsences++;
                    if (retryLookup && writesAllowed()) awaitingVerification.add(claim);
                }
            }
            if (retryLookup) {
                verificationDelayed = true;
                verificationRetryAt = nanoTime.getAsLong() + recovery.breakerCooldown;
            }
            wakeBatchScheduler();
        }
    }

    private Attempt reserveWrite(Claim claim) {
        if (!current(claim) || claim.attempt != null || claim.permanent || !writesAllowed()) {
            return null;
        }
        claim.attempt = new Attempt(claim, false);
        return claim.attempt;
    }

    private void wakeBatchScheduler() {
        if (batchScheduler != null) {
            batchScheduler.writerAvailable();
        }
    }

    void closeFencedIntake() {
        synchronized (lock) {
            writerFenced = true;
            intakeOpen = false;
            wakeSettlementWorkers();
            wakeBatchScheduler();
        }
    }

    /**
     * The caller has classified this attempt as a permanent failure. Queue the correction only
     * after its result has drained and when no earlier attempt could have committed.
     */
    public boolean reconcilePermanentFailure(BatchWriteResult result) {
        Objects.requireNonNull(result);
        synchronized (lock) {
            Claim claim = result.attempt().claim();
            if (result.status() != BatchWriteResult.Status.NOT_COMMITTED || !current(claim)
                    || claim.lastFailedWrite != result.attempt() || claim.attempt != null
                    || claim.permanent || claim.retryScheduled || claim.commitUncertain || !writesAllowed()) {
                return false;
            }
            Attempt correction = new Attempt(claim, false);
            claim.attempt = correction;
            return postOutcome(correction, Outcome.PERMANENT_ROLLBACK, null);
        }
    }

    /** Opens the DLQ handoff step after a permanent rollback has been reconciled on its lane. */
    public Attempt beginFailureHandoff(Claim claim) {
        Objects.requireNonNull(claim);
        synchronized (lock) {
            if (!current(claim) || !claim.permanent || claim.attempt != null) {
                return null;
            }
            claim.attempt = new Attempt(claim, true);
            return claim.attempt;
        }
    }

    /** Writers can post at saturation. Stale attempts and repeat results are discarded. */
    public boolean postOutcome(Attempt attempt, Outcome outcome) {
        return postOutcome(attempt, outcome, null);
    }

    void postBatchResult(BatchWriteResult result) {
        synchronized (lock) {
            if (aborted) return;
            if (!postOutcome(result.attempt(), result.outcome(), result)) {
                throw new IllegalStateException("Lost the reserved batch completion for " + result.eventId());
            }
            if (result.outcome() == Outcome.COMMITTED) {
                confirmedWrites++;
                if (result.status() == BatchWriteResult.Status.ALREADY_PRESENT) {
                    alreadyPresentWrites++;
                }
            } else {
                Claim claim = result.attempt().claim;
                claim.lastFailedWrite = result.attempt();
                claim.writeUnresolved = true;
                if (result.status() == BatchWriteResult.Status.COMMIT_UNKNOWN) {
                    claim.commitUncertain = true;
                }
                unresolvedWrites++;
            }
        }
    }

    private boolean postOutcome(Attempt attempt, Outcome outcome, BatchWriteResult batchResult) {
        Objects.requireNonNull(attempt);
        Objects.requireNonNull(outcome);
        synchronized (lock) {
            Claim claim = attempt.claim;
            if (aborted || !current(claim) || claim.attempt != attempt || attempt.posted
                    || (attempt.failureHandoff && outcome != Outcome.FAILED_AFTER_DURABLE_HANDOFF
                        && outcome != Outcome.RETAIN_FOR_RETRY)
                    || (!attempt.failureHandoff && outcome == Outcome.FAILED_AFTER_DURABLE_HANDOFF)) {
                return false;
            }
            try {
                claim.resort.mailbox.offerCompletion(() -> complete(attempt, outcome, batchResult));
                attempt.posted = true;
                return true;
            } catch (RuntimeException schedulingFailure) {
                fail(schedulingFailure);
                throw schedulingFailure;
            }
        }
    }

    /** One separately bounded control signal per resort, available after intake closes. */
    public boolean postControl(int resortId, Runnable signal) {
        Objects.requireNonNull(signal);
        synchronized (lock) {
            if (executorsClosed) {
                return false;
            }
            try {
                return resort(resortId).mailbox.offerControl(signal);
            } catch (RuntimeException schedulingFailure) {
                fail(schedulingFailure);
                throw schedulingFailure;
            }
        }
    }

    /** Stop admission and force-flush writes from all previously admitted claims. */
    public void closeIntake() {
        synchronized (lock) {
            intakeOpen = false;
            wakeSettlementWorkers();
            if (batchScheduler != null) {
                batchScheduler.drain();
            }
        }
    }

    public boolean isIntakeOpen() {
        synchronized (lock) {
            return canAdmit();
        }
    }

    public RuntimeException failure() {
        synchronized (lock) {
            return failure;
        }
    }

    /** Once intake is paused, held source messages can be returned after ready prefixes drain. */
    public boolean readyToCloseChannels() {
        synchronized (lock) {
            return !intakeOpen && workDrained() && resorts.stream().allMatch(resort ->
                    resort.ackProgress.snapshot(resort.channelGeneration, resort.settlementWorker != null,
                            config.prefetch, nanoTime.getAsLong()).completedUnacknowledged == 0
                    && resort.deliveries.values().stream().noneMatch(delivery ->
                            delivery.state == DeliveryState.INVALID || delivery.state == DeliveryState.CONFLICT));
        }
    }

    private boolean workDrained() {
        return pending.isEmpty() && events.availablePermits() == config.globalCapacity
                && availablePublication == config.publicationCapacity && !arbiterScheduled
                && writerTickets.availablePermits() == config.writerThreads
                && resorts.stream().noneMatch(resort -> resort.parsing || !resort.mailbox.isIdle());
    }

    /** Deadline or fence. Stop initiating work and leave unsettled messages to broker redelivery. */
    public void abort() {
        synchronized (lock) {
            if (executorsClosed) return;
            aborted = true;
            intakeOpen = false;
            executorsClosed = true;
            wakeSettlementWorkers();
            ownedPools.forEach(ExecutorService::shutdownNow);
            if (ownedBatchTimer != null) ownedBatchTimer.shutdownNow();
            if (deadLetterWorker != null) deadLetterWorker.shutdownNow();
        }
    }

    /**
     * Close execution capacity after the caller's drain. An unresolved claim or delivery must
     * first finish or be handled by future channel/deadline shutdown coordination.
     */
    @Override
    public void close() {
        synchronized (lock) {
            closeIntake();
            if (executorsClosed) {
                return;
            }
            if (!workDrained() || resorts.stream().anyMatch(resort -> !resort.deliveries.isEmpty())) {
                throw new IllegalStateException("Pipeline still owns work or delivery records");
            }
            executorsClosed = true;
            ownedPools.forEach(ExecutorService::shutdown);
            if (ownedBatchTimer != null) {
                ownedBatchTimer.shutdown();
            }
            if (deadLetterWorker != null) deadLetterWorker.shutdown();
        }
    }

    private void scheduleParse(Resort resort) {
        if (resort.parsing || resort.holding.isEmpty() || resort.holding.peekFirst().parsed || !canAdmit()) {
            return;
        }
        resort.parsing = true;
        // Capture only the resort. A queued task cannot keep an old channel's body alive.
        try {
            intake.execute(() -> parseHead(resort));
        } catch (RejectedExecutionException rejected) {
            resort.parsing = false;
            fail(rejected);
        }
    }

    private void parseHead(Resort resort) {
        Delivery head;
        synchronized (lock) {
            head = resort.holding.peekFirst();
            if (head == null || !canAdmit()) {
                resort.parsing = false;
                return;
            }
        }
        ValidatedSwipe swipe = null;
        String invalidReason = "Message exceeds the configured body limit";
        try {
            if (head.body != null) {
                swipe = parser.parse(resort.id, head.body);
            }
        } catch (IllegalArgumentException invalid) {
            // The delivery record is retained for the durable failure handoff.
            invalidReason = invalid.getMessage();
        } catch (RuntimeException unexpected) {
            synchronized (lock) {
                resort.parsing = false;
                fail(unexpected);
            }
            return;
        }
        synchronized (lock) {
            resort.parsing = false;
            if (head != resort.holding.peekFirst()) {
                scheduleParse(resort); // The channel changed while this head was being parsed.
            } else if (canAdmit()) {
                head.swipe = swipe;
                head.failureReason = swipe == null ? invalidReason : null;
                head.parsed = true;
                ready.addLast(resort);
                scheduleArbiter();
            }
        }
    }

    // Readiness and the scheduled flag always change under lock, including the idle transition.
    void scheduleArbiter() {
        if (arbiterScheduled || ready.isEmpty() || !canAdmit()) {
            return;
        }
        arbiterScheduled = true;
        enqueueArbiter();
    }

    private void enqueueArbiter() {
        try {
            intake.execute(this::arbitrate);
        } catch (RejectedExecutionException rejected) {
            arbiterScheduled = false;
            fail(rejected);
        }
    }

    private void arbitrate() {
        for (int granted = 0; granted < config.quantumTasks; granted++) {
            synchronized (lock) {
                if (!canAdmit() || !grantOne()) {
                    arbiterScheduled = false;
                    return;
                }
            }
        }
        synchronized (lock) {
            if (!ready.isEmpty() && canAdmit()) {
                enqueueArbiter();
            } else {
                arbiterScheduled = false;
            }
        }
    }

    private boolean grantOne() {
        int candidates = ready.size();
        for (int i = 0; i < candidates; i++) {
            Resort resort = ready.removeFirst();
            Delivery head = resort.holding.peekFirst();
            if (claimOrClassify(head)) {
                resort.holding.removeFirst();
                head.swipe = null;
                scheduleParse(resort);
                return true;
            }
            ready.addLast(resort);
            if (!canAdmit()) {
                return false;
            }
        }
        return false;
    }

    private boolean claimOrClassify(Delivery head) {
        if (head.swipe == null) {
            head.state = DeliveryState.INVALID;
            queueDeliveryDeadLetter(head, null, 0);
            return true;
        }
        String id = head.swipe.eventId();
        if (committed.contains(id)) {
            duplicateDeliveries++;
            markAckReady(head);
            signalAckProgress(head.resort);
            head.body = null;
            return true;
        }
        Claim existing = pending.get(id);
        if (existing != null) {
            if (existing.swipe.sameBusinessPayload(head.swipe)) {
                duplicateDeliveries++;
                attach(existing, head);
                head.body = null;
            } else {
                head.state = DeliveryState.CONFLICT;
                head.failureReason = "Event ID already claimed for a different business payload";
                queueDeliveryDeadLetter(head, id, 0);
            }
            return true;
        }
        Resort resort = head.resort;
        boolean recoveryAdmission = breaker != null && breaker.verifyingRealBatch();
        if (breaker != null && breaker.state() != DatabaseCircuitBreaker.State.CLOSED
                && (!recoveryAdmission || halfOpenAdmission != null || batchScheduler.hasBuffered())) return false;
        if (resort.outstanding == config.resortCapacity || !events.tryAcquire()) {
            return false;
        }
        if (availablePublication < 2) {
            events.release();
            return false;
        }
        Claim claim = new Claim(resort, head.swipe);
        // The event and resort quotas structurally reserve one write and one outcome slot.
        availablePublication -= 2;
        resort.outstanding++;
        pending.put(id, claim);
        attach(claim, head);
        if (recoveryAdmission) halfOpenAdmission = claim;
        try {
            resort.mailbox.offerIntake(() -> aggregate(claim));
            head.body = null;
            return true;
        } catch (RuntimeException schedulingFailure) {
            head.claim = null;
            head.state = DeliveryState.HELD;
            claim.deliveries.clear();
            release(claim);
            fail(schedulingFailure);
            return false;
        }
    }

    private void aggregate(Claim claim) {
        synchronized (lock) {
            if (aborted || !hasOwnership()) {
                intakeOpen = false;
                return;
            }
            claim.started = true;
        }
        work.aggregate(claim);
        synchronized (lock) {
            claim.aggregationFinished = true;
            if (batchScheduler != null) {
                enqueueReservedWrite(claim);
            }
            claim.live.releaseUnused();
            scheduleArbiter();
        }
    }

    private void complete(Attempt attempt, Outcome outcome, BatchWriteResult batchResult) {
        Claim claim = attempt.claim;
        synchronized (lock) {
            if (aborted || (outcome == Outcome.PERMANENT_ROLLBACK && !hasOwnership())) return;
            if (!claim.aggregationFinished) {
                throw new IllegalStateException("Outcome arrived for an incomplete aggregation");
            }
            claim.inCompletion = outcome;
        }
        if (batchResult != null) {
            work.completeWrite(batchResult);
        } else {
            work.complete(claim, outcome);
        }
        synchronized (lock) {
            if (aborted) return;
            claim.inCompletion = null;
            claim.attempt = null;
            finishRecoveryAdmission(claim);
            if (outcome == Outcome.PERMANENT_ROLLBACK) {
                claim.permanent = true;
                if (recovery != null && hasOwnership()) {
                    Attempt handoff = beginFailureHandoff(claim);
                    scheduleClaimDeadLetter(handoff, 0);
                }
            } else if (outcome == Outcome.COMMITTED || outcome == Outcome.FAILED_AFTER_DURABLE_HANDOFF) {
                if (outcome == Outcome.COMMITTED) {
                    committed.add(claim.swipe.eventId());
                }
                for (Delivery delivery : claim.deliveries) {
                    markAckReady(delivery);
                    delivery.claim = null;
                }
                signalAckProgress(claim.resort);
                claim.deliveries.clear();
                release(claim);
                scheduleArbiter();
            }
            if (recovery != null && outcome == Outcome.RETAIN_FOR_RETRY && batchResult != null) {
                recoverWrite(batchResult);
            }
        }
        if (batchResult != null) {
            work.afterWriteResult(batchResult);
        }
    }

    private void finishRecoveryAdmission(Claim claim) {
        if (halfOpenAdmission == claim) {
            halfOpenAdmission = null;
            scheduleArbiter();
        }
    }

    private void recoverWrite(BatchWriteResult result) {
        if (!writesAllowed()) return;
        WriteRecovery action = result.recovery;
        Claim claim = result.attempt().claim;
        if (action.disposition == WriteRecovery.Disposition.INVALID && action.invalidPosition == result.position()) {
            if (reconcilePermanentFailure(result)) {
                claim.permanentFailureReason = action.invalidReason;
                claim.permanentFailureSqlState = result.failure().getSQLState();
            } else {
                exhaust(claim);
            }
        } else if (action.disposition == WriteRecovery.Disposition.INVALID
                || action.disposition == WriteRecovery.Disposition.RETRY) {
            long now = nanoTime.getAsLong();
            if (result.attempt().approvedReplay || budgetSpent(claim, now)) {
                exhaust(claim);
                return;
            }
            long delay = 0;
            boolean backoff = action.disposition == WriteRecovery.Disposition.RETRY;
            if (backoff) {
                claim.retryBackoff = recovery.backoff(claim.retryBackoff);
                delay = Math.min(RecoveryConfig.jitter(claim.retryBackoff), remainingBudget(claim, now));
                backoffSamples++;
                scheduledBackoffNanos += delay;
            }
            claim.retryScheduled = true;
            delayedRetries++;
            batchTimer.schedule(() -> {
                synchronized (lock) {
                    claim.retryScheduled = false;
                    delayedRetries--;
                    long firedAt = nanoTime.getAsLong();
                    if (backoff) observedBackoffNanos += firedAt - now;
                    if (claim.lastFailedWrite == result.attempt() && writesAllowed()) {
                        if (budgetSpent(claim, firedAt)) exhaust(claim);
                        else enqueueReservedWrite(claim);
                    }
                }
            }, delay);
        }
    }

    private void queueDeliveryDeadLetter(Delivery delivery, String eventId, long delay) {
        if (deadLetterWorker != null && !executorsClosed && hasOwnership()) {
            delivery.deadLetterTask = deadLetterWorker.schedule(() -> sendDeliveryDeadLetter(delivery, eventId),
                    delay == 0 ? 0 : RecoveryConfig.jitter(delay), TimeUnit.NANOSECONDS);
        }
    }

    private void sendDeliveryDeadLetter(Delivery delivery, String eventId) {
        long generation;
        DeadLetter letter;
        synchronized (lock) {
            generation = delivery.resort.channelGeneration;
            if (!canDeadLetter() || findDelivery(delivery.resort.id, generation, delivery.tag) != delivery
                    || (delivery.state != DeliveryState.INVALID && delivery.state != DeliveryState.CONFLICT)) return;
            letter = new DeadLetter(eventId, delivery.resort.id, delivery.failureReason, null,
                    0, ++delivery.deadLetterAttempts, delivery.body);
        }
        boolean sent = publishDeadLetter(letter);
        synchronized (lock) {
            if (findDelivery(delivery.resort.id, generation, delivery.tag) != delivery || executorsClosed) return;
            if (sent) {
                markDeadLettered(delivery.resort.id, generation, delivery.tag);
            } else {
                delivery.deadLetterBackoff = recovery.backoff(delivery.deadLetterBackoff);
                queueDeliveryDeadLetter(delivery, eventId, delivery.deadLetterBackoff);
            }
        }
    }

    private void scheduleClaimDeadLetter(Attempt attempt, long delay) {
        if (canDeadLetter()) {
            deadLetterWorker.schedule(() -> sendClaimDeadLetter(attempt),
                    delay == 0 ? 0 : RecoveryConfig.jitter(delay), TimeUnit.NANOSECONDS);
        }
    }

    private void sendClaimDeadLetter(Attempt attempt) {
        Claim claim = attempt.claim;
        long publishAttempt;
        synchronized (lock) {
            if (!canDeadLetter() || !current(claim) || claim.attempt != attempt) return;
            publishAttempt = ++claim.deadLetterAttempts;
        }
        var letter = new DeadLetter(claim.swipe.eventId(), claim.resort.id, claim.permanentFailureReason,
                claim.permanentFailureSqlState, claim.writeAttempts, publishAttempt,
                claim.swipe.json().getBytes(StandardCharsets.UTF_8));
        boolean sent = publishDeadLetter(letter);
        synchronized (lock) {
            if (!canDeadLetter() || !current(claim) || claim.attempt != attempt) return;
            if (sent) {
                postOutcome(attempt, Outcome.FAILED_AFTER_DURABLE_HANDOFF);
            } else {
                claim.deadLetterBackoff = recovery.backoff(claim.deadLetterBackoff);
                scheduleClaimDeadLetter(attempt, claim.deadLetterBackoff);
            }
        }
    }

    private boolean canDeadLetter() {
        return !executorsClosed && hasOwnership();
    }

    private boolean publishDeadLetter(DeadLetter letter) {
        try {
            deadLetters.publish(letter);
            synchronized (lock) { confirmedDeadLetters++; }
            return true;
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            synchronized (lock) { deadLetterFailures++; }
            return false;
        }
    }

    private void release(Claim claim) {
        if (!pending.remove(claim.swipe.eventId(), claim)) {
            throw new IllegalStateException("Claim has already been released");
        }
        if (claim.writeUnresolved) {
            claim.writeUnresolved = false;
            claim.lastFailedWrite = null;
            unresolvedWrites--;
        }
        awaitingVerification.remove(claim);
        finishRecoveryAdmission(claim);
        claim.live.releaseUnused();
        claim.correction.releaseUnused();
        claim.resort.outstanding--;
        events.release();
    }

    private boolean current(Claim claim) {
        return pending.get(claim.swipe.eventId()) == claim;
    }

    private void attach(Claim claim, Delivery delivery) {
        claim.deliveries.add(delivery);
        delivery.claim = claim;
        delivery.state = DeliveryState.ATTACHED;
    }

    private void markAckReady(Delivery delivery) {
        delivery.state = DeliveryState.ACK_READY;
        if (delivery.ackTag != 0) delivery.resort.ackProgress.ready(delivery.ackTag);
    }

    private void signalAckProgress(Resort resort) {
        if (resort.settlementWorker != null) {
            // All deliveries on a claim become ready atomically. Measure the resulting state once.
            resort.ackProgress.updateGap(nanoTime.getAsLong());
            LockSupport.unpark(resort.settlementWorker);
        }
    }

    private void wakeSettlementWorkers() {
        for (Resort resort : resorts) {
            LockSupport.unpark(resort.settlementWorker);
        }
    }

    private Delivery findDelivery(int resort, long generation, long tag) {
        Resort lane = resort(resort);
        return lane.matches(generation) ? lane.deliveries.get(tag) : null;
    }

    private Resort resort(int id) {
        if (id < 1 || id > resorts.size()) {
            throw new IllegalArgumentException("Unconfigured resort " + id);
        }
        return resorts.get(id - 1);
    }

    private boolean canAdmit() {
        if (intakeOpen && !hasOwnership()) {
            intakeOpen = false;
            wakeSettlementWorkers();
        }
        return intakeOpen;
    }

    private boolean hasOwnership() {
        return !writerFenced && ownerActive.getAsBoolean();
    }

    void fail(RuntimeException cause) {
        synchronized (lock) {
            intakeOpen = false;
            wakeSettlementWorkers();
            if (failure == null) {
                failure = cause;
            }
        }
    }

    private static ExecutorService pool(int threads, String name) {
        return Executors.newFixedThreadPool(threads, threadFactory(name));
    }

    private static ThreadFactory threadFactory(String name) {
        AtomicInteger sequence = new AtomicInteger();
        return task -> new Thread(task,
                "consumer-v3-" + name + "-" + sequence.incrementAndGet());
    }

    private static ScheduledThreadPoolExecutor timer(String name) {
        var executor = new ScheduledThreadPoolExecutor(1, threadFactory(name));
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    private final class Resort {
        private final int id;
        private final ResortSerialExecutor mailbox;
        private final AckProgress ackProgress = new AckProgress();
        private final Map<Long, Delivery> deliveries = new LinkedHashMap<>();
        private final ArrayDeque<Delivery> holding = new ArrayDeque<>();
        private long channelGeneration;
        private long lastTag;
        private boolean channelOpen;
        private Thread settlementWorker;
        private boolean parsing;
        private int outstanding;

        private Resort(int id) {
            this.id = id;
            mailbox = new ResortSerialExecutor(aggregation, config, ConsumerPipeline.this::fail);
        }

        private boolean matches(long generation) {
            return channelOpen && generation == channelGeneration;
        }
    }

    private static final class Delivery {
        private final Resort resort;
        private long ackTag;
        private long tag;
        private long deadLetterBackoff;
        private long deadLetterAttempts;
        private ScheduledFuture<?> deadLetterTask;
        private byte[] body;
        private boolean parsed;
        private ValidatedSwipe swipe;
        private String failureReason;
        private Claim claim;
        private DeliveryState state = DeliveryState.HELD;

        private Delivery(Resort resort, byte[] body) {
            this.resort = resort;
            this.body = body;
        }
    }

    public static final class FailureDelivery {
        private final String reason;
        private final byte[] body;

        private FailureDelivery(String reason, byte[] body) {
            this.reason = reason;
            this.body = body;
        }

        public String reason() { return reason; }
        public byte[] body() { return body == null ? null : body.clone(); }
    }

    public final class Claim {
        private final Resort resort;
        private final ValidatedSwipe swipe;
        private final Set<Delivery> deliveries = new HashSet<>();
        private final PublicationCredit live = new PublicationCredit();
        private final PublicationCredit correction = new PublicationCredit();
        private boolean started;
        private boolean aggregationFinished;
        private boolean writeUnresolved;
        private boolean commitUncertain;
        private boolean permanent;
        private boolean retryScheduled;
        private long retryBackoff;
        private long deadLetterBackoff;
        private long writeAttempts;
        private long firstWriteAt;
        private boolean exhausted;
        private long deadLetterAttempts;
        private String permanentFailureReason;
        private String permanentFailureSqlState;
        private Attempt attempt;
        private Attempt lastFailedWrite;
        private Outcome inCompletion;

        private Claim(Resort resort, ValidatedSwipe swipe) {
            this.resort = resort;
            this.swipe = swipe;
        }

        public ValidatedSwipe swipe() { return swipe; }

        /** Called on the resort lane before an ordered live notification takes its credit. */
        public PublicationCredit transferLiveCredit() {
            synchronized (lock) {
                if (!resort.mailbox.ownsCurrentThread() || !current(this) || !started || inCompletion != null) {
                    throw new IllegalStateException("Live credit requires a current aggregation");
                }
                return live.transfer();
            }
        }

        /** Called on the resort lane for the correction after a confirmed permanent failure. */
        public PublicationCredit transferCorrectionCredit() {
            synchronized (lock) {
                if (!resort.mailbox.ownsCurrentThread() || !current(this)
                        || inCompletion != Outcome.PERMANENT_ROLLBACK) {
                    throw new IllegalStateException("Correction credit requires a permanent outcome");
                }
                return correction.transfer();
            }
        }
    }

    public static final class Attempt {
        private final Claim claim;
        private final boolean failureHandoff;
        private boolean posted;
        private boolean approvedReplay;
        private Runnable cancelExpiry;

        private Attempt(Claim claim, boolean failureHandoff) {
            this.claim = claim;
            this.failureHandoff = failureHandoff;
        }

        public Claim claim() { return claim; }
    }

    private enum CreditState { RESERVED, TRANSFERRED, RETURNED }

    /** A transferred reservation survives terminal event settlement until confirmation. */
    public final class PublicationCredit {
        private CreditState state = CreditState.RESERVED;

        private PublicationCredit() {}

        private PublicationCredit transfer() {
            if (state != CreditState.RESERVED || !hasOwnership()) {
                throw new IllegalStateException("Publication credit unavailable");
            }
            state = CreditState.TRANSFERRED;
            return this;
        }

        private void releaseUnused() {
            if (state == CreditState.RESERVED) {
                giveBack();
            }
        }

        public boolean confirm() {
            synchronized (lock) {
                if (state != CreditState.TRANSFERRED) {
                    return false;
                }
                giveBack();
                scheduleArbiter();
                return true;
            }
        }

        private void giveBack() {
            state = CreditState.RETURNED;
            availablePublication++;
        }
    }
}
