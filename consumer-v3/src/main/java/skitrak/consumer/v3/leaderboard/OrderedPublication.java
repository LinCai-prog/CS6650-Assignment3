package skitrak.consumer.v3.leaderboard;

import model.LeaderboardUpdate;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Logger;

/** One I/O lane with FIFO retries. Each queued item owns its existing pipeline credit. */
public final class OrderedPublication implements AutoCloseable {
    @FunctionalInterface
    public interface Sender {
        /** Return only after the transport confirms publication. */
        void publish(LeaderboardUpdate update) throws Exception;
    }

    @FunctionalInterface
    interface Schedule {
        void enqueue(Runnable task, long delayNanos);
    }

    private static final Logger LOG = Logger.getLogger(OrderedPublication.class.getName());
    private final ArrayDeque<Pending> queue = new ArrayDeque<>();
    private final Map<String, Long> lastGenerated = new HashMap<>();
    private final Map<String, Long> lastConfirmed = new HashMap<>();
    private final BooleanSupplier active;
    private final Sender sender;
    private final long retryDelay;
    private final Schedule schedule;
    private final ScheduledThreadPoolExecutor ownedExecutor;
    private boolean scheduled;
    private volatile boolean closed;
    private long generated;
    private long confirmed;
    private long failures;

    public OrderedPublication(BooleanSupplier active, Sender sender, Duration retryDelay) {
        this(active, sender, retryDelay, null);
    }

    OrderedPublication(BooleanSupplier active, Sender sender, Duration retryDelay, Schedule controlledSchedule) {
        this.active = Objects.requireNonNull(active);
        this.sender = Objects.requireNonNull(sender);
        this.retryDelay = Objects.requireNonNull(retryDelay).toNanos();
        if (this.retryDelay <= 0) {
            throw new IllegalArgumentException("Publication retry delay must be positive");
        }
        if (controlledSchedule == null) {
            ownedExecutor = new ScheduledThreadPoolExecutor(1,
                    work -> new Thread(work, "consumer-v3-leaderboard-publisher"));
            schedule = (task, delay) -> ownedExecutor.schedule(task, delay, TimeUnit.NANOSECONDS);
        } else {
            ownedExecutor = null;
            schedule = controlledSchedule;
        }
    }

    synchronized void offer(LeaderboardUpdate update, Runnable confirmCredit) {
        if (closed) {
            throw new IllegalStateException("Publication worker is closed");
        }
        queue.addLast(new Pending(update, Objects.requireNonNull(confirmCredit)));
        lastGenerated.put(key(update), update.getVersion());
        generated++;
        if (active.getAsBoolean() && !scheduled) {
            scheduleNext(0);
        }
    }

    private void scheduleNext(long delay) {
        scheduled = true;
        schedule.enqueue(this::publishHead, delay);
    }

    private void publishHead() {
        Pending head;
        synchronized (this) {
            if (closed || !active.getAsBoolean() || queue.isEmpty()) {
                scheduled = false;
                return;
            }
            head = queue.getFirst();
        }
        boolean sent = false;
        try {
            if (!closed && active.getAsBoolean()) {
                sender.publish(head.update);
                sent = true;
            }
        } catch (Exception e) {
            long count;
            synchronized (this) {
                count = ++failures;
            }
            if (count == 1 || count % 10 == 0) {
                LOG.warning("Leaderboard publication failed: " + e.getClass().getSimpleName());
            }
        }
        synchronized (this) {
            if (sent) {
                queue.removeFirst();
                confirmed++;
                lastConfirmed.put(key(head.update), head.update.getVersion());
            }
        }
        try {
            if (sent) {
                head.confirmCredit.run();
            }
        } finally {
            synchronized (this) {
                if (!closed && active.getAsBoolean() && !queue.isEmpty()) {
                    scheduleNext(sent ? 0 : retryDelay);
                } else {
                    scheduled = false;
                }
            }
        }
    }

    public synchronized Metrics metrics() {
        return new Metrics(generated, confirmed, failures, queue.size(),
                Map.copyOf(lastGenerated), Map.copyOf(lastConfirmed));
    }

    public synchronized boolean isDrained() {
        return queue.isEmpty() && !scheduled;
    }

    private static String key(LeaderboardUpdate update) {
        return update.getResortId() + ":" + update.getDayId();
    }

    @Override
    public synchronized void close() {
        if (!queue.isEmpty() || scheduled) {
            throw new IllegalStateException("Publication still owns outstanding work");
        }
        closed = true;
        if (ownedExecutor != null) {
            ownedExecutor.shutdown();
        }
    }

    /** A later generation recovers a full snapshot after a shutdown deadline. */
    public synchronized void abort() {
        closed = true;
        if (ownedExecutor != null) ownedExecutor.shutdownNow();
    }

    private static final class Pending {
        final LeaderboardUpdate update;
        final Runnable confirmCredit;
        Pending(LeaderboardUpdate update, Runnable confirmCredit) {
            this.update = update;
            this.confirmCredit = confirmCredit;
        }
    }

    public static final class Metrics {
        public final long generated;
        public final long confirmed;
        public final long failedAttempts;
        public final int queued;
        public final Map<String, Long> latestGeneratedVersions;
        public final Map<String, Long> latestConfirmedVersions;
        private Metrics(long generated, long confirmed, long failedAttempts, int queued,
                        Map<String, Long> latestGeneratedVersions, Map<String, Long> latestConfirmedVersions) {
            this.generated = generated;
            this.confirmed = confirmed;
            this.failedAttempts = failedAttempts;
            this.queued = queued;
            this.latestGeneratedVersions = latestGeneratedVersions;
            this.latestConfirmedVersions = latestConfirmedVersions;
        }
    }
}
