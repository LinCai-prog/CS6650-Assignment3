package skitrak.consumer.v3;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import skitrak.consumer.v3.leaderboard.LeaderboardConsumer;
import skitrak.consumer.v3.leaderboard.RabbitLeaderboardTransport;
import skitrak.consumer.v3.pipeline.BatchConfig;
import skitrak.consumer.v3.pipeline.ConsumerPipeline;
import skitrak.consumer.v3.pipeline.PipelineConfig;
import skitrak.consumer.v3.pipeline.RecoveryConfig;
import skitrak.consumer.v3.rabbitmq.RabbitConsumerConnection;
import skitrak.consumer.v3.rabbitmq.RabbitDeadLetters;
import skitrak.consumer.v3.rabbitmq.RabbitSwipeIntake;
import skitrak.consumer.v3.storage.FencedOutException;
import skitrak.consumer.v3.storage.PostgresConsumerStore;
import skitrak.consumer.v3.storage.PostgresConsumerStore.OwnerSession;
import skitrak.consumer.v3.storage.PostgresConsumerStore.StartedOwner;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.logging.Logger;

/** Starts one hydrated v3 owner and supervises its manually recovered broker connection. */
public final class ConsumerRuntime implements AutoCloseable {
    public enum Shutdown { DRAINED, DEADLINE }

    private static final Logger LOG = Logger.getLogger(ConsumerRuntime.class.getName());
    private final OwnerSession writer;
    private final RabbitConsumerConnection broker;
    private final LeaderboardConsumer service;
    private final RabbitSwipeIntake intake;
    private final ScheduledThreadPoolExecutor supervision;
    private final Duration shutdownGrace;
    private Channel snapshotChannel; // Owned by the snapshot supervisor.
    private Shutdown shutdownResult;

    /** The caller owns the JDBC data source and supervises a single active starter. */
    public static ConsumerRuntime start(PostgresConsumerStore store, ConnectionFactory rabbit, Config config)
            throws SQLException {
        Objects.requireNonNull(rabbit);
        Objects.requireNonNull(config);
        return new ConsumerRuntime(store.startOwner(), rabbit, config);
    }

    private ConsumerRuntime(StartedOwner owner, ConnectionFactory rabbit, Config config) {
        broker = new RabbitConsumerConnection(rabbit);
        shutdownGrace = config.shutdownGrace;
        writer = owner.writer();
        BooleanSupplier active = writer::isActive;
        var publisher = new RabbitLeaderboardTransport(broker::openChannel, active);
        var dlq = new RabbitDeadLetters(broker::openChannel, config.deadLetterQueue, config.deadLetterConfirm, active);
        service = new LeaderboardConsumer(config.pipeline, config.batch, owner, publisher, config.reconnect,
                () -> true, config.recovery, dlq);
        intake = new RabbitSwipeIntake(service.pipeline, broker::openChannel, config.ackBatchSize,
                config.ackFlush, config.reconnect);
        // A blocked broker RPC must not delay the database ownership check.
        supervision = new ScheduledThreadPoolExecutor(2, task -> new Thread(task, "consumer-v3-supervisor"));
        supervision.scheduleWithFixedDelay(() -> refreshSnapshots(active), 0, config.reconnect.toNanos(),
                TimeUnit.NANOSECONDS);
        long ownershipInterval = config.ownershipInterval.toNanos();
        supervision.scheduleWithFixedDelay(this::checkOwnership, ownershipInterval, ownershipInterval,
                TimeUnit.NANOSECONDS);
        intake.start();
    }

    private void checkOwnership() {
        if (!writer.isActive()) return;
        try {
            writer.verifyGeneration();
        } catch (FencedOutException fenced) {
            service.pipeline.isIntakeOpen(); // Observe the latch and wake the channel owners.
        } catch (SQLException unavailable) {
            LOG.fine(() -> "Could not check consumer ownership (SQLSTATE " + unavailable.getSQLState() + ")");
        }
    }

    private void refreshSnapshots(BooleanSupplier active) {
        if (!active.getAsBoolean()) {
            closeSnapshotChannel();
            return;
        }
        if (snapshotChannel != null && snapshotChannel.isOpen()) return;
        try {
            snapshotChannel = broker.openChannel();
            RabbitLeaderboardTransport.startSnapshots(snapshotChannel, service.leaderboard);
        } catch (Exception failure) {
            closeSnapshotChannel();
            if (active.getAsBoolean()) {
                LOG.fine(() -> "Snapshot channel unavailable: " + failure.getClass().getSimpleName());
            }
        }
    }

    private void closeSnapshotChannel() {
        Channel previous = snapshotChannel;
        snapshotChannel = null;
        if (previous != null && previous.isOpen()) {
            try {
                previous.abort();
            } catch (Exception failure) {
                LOG.fine(() -> "Snapshot channel close failed: " + failure.getClass().getSimpleName());
            }
        }
    }

    public ConsumerPipeline pipeline() { return service.pipeline; }

    public long generation() { return writer.generation(); }

    /** Pause intake, force partial batches, flush safe ACKs and publications, then close source channels. */
    public synchronized Shutdown shutdown(Duration timeout) throws InterruptedException {
        if (shutdownResult != null) return shutdownResult;
        long deadline = System.nanoTime() + positive(timeout).toNanos();
        try {
            intake.pauseIntake();
            if (await(() -> service.pipeline.readyToCloseChannels() && service.publication.isDrained(), deadline)) {
                intake.requestClose();
                if (await(intake::isStopped, deadline)) {
                    service.close();
                    shutdownResult = Shutdown.DRAINED;
                    return shutdownResult;
                }
            }
            return Shutdown.DEADLINE;
        } finally {
            writer.retire();
            if (shutdownResult == null) {
                shutdownResult = Shutdown.DEADLINE;
                intake.requestClose();
                service.pipeline.abort();
                service.publication.abort();
            }
            supervision.shutdownNow();
            broker.requestClose();
        }
    }

    private static boolean await(BooleanSupplier condition, long deadline) throws InterruptedException {
        while (true) {
            if (Thread.interrupted()) throw new InterruptedException();
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) return false;
            if (condition.getAsBoolean()) return System.nanoTime() - deadline < 0;
            LockSupport.parkNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(5)));
        }
    }

    @Override
    public void close() throws InterruptedException {
        shutdown(shutdownGrace);
    }

    private static Duration positive(Duration value) {
        if (Objects.requireNonNull(value).toNanos() < 1) throw new IllegalArgumentException("Positive delay required");
        return value;
    }

    public static final class Config {
        private final PipelineConfig pipeline;
        private final BatchConfig batch;
        private final RecoveryConfig recovery;
        private final String deadLetterQueue;
        private final Duration deadLetterConfirm;
        private final int ackBatchSize;
        private final Duration ackFlush;
        private final Duration reconnect;
        private final Duration shutdownGrace;
        private final Duration ownershipInterval;

        public Config(PipelineConfig pipeline, BatchConfig batch, RecoveryConfig recovery, String deadLetterQueue,
                      Duration deadLetterConfirm, int ackBatchSize, Duration ackFlush, Duration reconnect,
                      Duration shutdownGrace) {
            this(pipeline, batch, recovery, deadLetterQueue, deadLetterConfirm, ackBatchSize, ackFlush, reconnect,
                    shutdownGrace, Duration.ofSeconds(1));
        }

        public Config(PipelineConfig pipeline, BatchConfig batch, RecoveryConfig recovery, String deadLetterQueue,
                      Duration deadLetterConfirm, int ackBatchSize, Duration ackFlush, Duration reconnect,
                      Duration shutdownGrace, Duration ownershipInterval) {
            this.pipeline = Objects.requireNonNull(pipeline);
            this.batch = Objects.requireNonNull(batch);
            this.recovery = Objects.requireNonNull(recovery);
            this.deadLetterQueue = Objects.requireNonNull(deadLetterQueue);
            this.deadLetterConfirm = positive(deadLetterConfirm);
            this.ackFlush = positive(ackFlush);
            this.reconnect = positive(reconnect);
            this.shutdownGrace = positive(shutdownGrace);
            this.ownershipInterval = positive(ownershipInterval);
            if (deadLetterQueue.isBlank() || deadLetterQueue.matches("resort\\.[0-9]+")
                    || RabbitLeaderboardTransport.SNAPSHOTS.equals(deadLetterQueue)
                    || deadLetterConfirm.toMillis() < 1 || ackBatchSize < 1) {
                throw new IllegalArgumentException("Invalid dead-letter destination, timeout, or ACK batch size");
            }
            this.ackBatchSize = ackBatchSize;
        }
    }
}
