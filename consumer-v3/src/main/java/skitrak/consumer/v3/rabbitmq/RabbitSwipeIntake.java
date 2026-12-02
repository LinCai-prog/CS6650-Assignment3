package skitrak.consumer.v3.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.RecoverableChannel;
import com.rabbitmq.client.RecoverableConnection;
import skitrak.consumer.v3.pipeline.AckMetrics;
import skitrak.consumer.v3.pipeline.ConsumerPipeline;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.logging.Logger;

/** Manual-ACK intake for existing resort queues, with one I/O worker and channel per resort. */
public final class RabbitSwipeIntake implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(RabbitSwipeIntake.class.getName());
    private final ConsumerPipeline pipeline;
    private final Callable<Channel> channels;
    private final List<Lane> lanes = new ArrayList<>();
    private final int batchSize;
    private final long flushNanos;
    private final long reopenNanos;
    private boolean started;
    private volatile boolean closed;

    /** The factory supplies fresh exclusive channels on caller-owned connections with auto-recovery disabled. */
    public RabbitSwipeIntake(ConsumerPipeline pipeline, Callable<Channel> channels,
                            int ackBatchSize, Duration flushInterval, Duration reopenDelay) {
        this.pipeline = Objects.requireNonNull(pipeline);
        this.channels = Objects.requireNonNull(channels);
        flushNanos = Objects.requireNonNull(flushInterval).toNanos();
        reopenNanos = Objects.requireNonNull(reopenDelay).toNanos();
        if (ackBatchSize < 1 || flushNanos < 1 || reopenNanos < 1) {
            throw new IllegalArgumentException("ACK batch size and time limits must be positive");
        }
        batchSize = Math.min(ackBatchSize, pipeline.prefetchPerResort());
        for (int resort = 1; resort <= pipeline.resortCount(); resort++) {
            lanes.add(new Lane(resort));
        }
    }

    public synchronized void start() {
        if (closed || started) {
            throw new IllegalStateException("Swipe intake already started or closed");
        }
        started = true;
        lanes.forEach(lane -> lane.worker.start());
    }

    /** Stop source admission and cancel subscriptions while leaving known-safe ACKs and writes runnable. */
    public void pauseIntake() {
        pipeline.closeIntake();
    }

    public AckMetrics ackMetrics(int resort) { return pipeline.ackMetrics(resort); }

    /**
     * Close the source channels. The caller can pause and drain first; any remaining deliveries
     * are left to RabbitMQ. Stage 6 owns the coordinated shutdown deadline.
     */
    @Override
    public void close() throws InterruptedException {
        requestClose();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        for (Lane lane : lanes) {
            long remaining = deadline - System.nanoTime();
            if (remaining > 0 && lane.worker.isAlive()) {
                TimeUnit.NANOSECONDS.timedJoin(lane.worker, remaining);
            }
            if (lane.worker.isAlive()) {
                throw new IllegalStateException("Swipe channel worker did not stop for resort " + lane.resort);
            }
            if (lane.unclosedChannel) {
                throw new IllegalStateException("Swipe channel could not be closed for resort " + lane.resort);
            }
        }
    }

    public void requestClose() {
        synchronized (this) {
            if (closed) return;
            closed = true;
            pauseIntake();
            lanes.forEach(lane -> LockSupport.unpark(lane.worker));
        }
    }

    public boolean isStopped() {
        return lanes.stream().noneMatch(lane -> lane.worker.isAlive() || lane.unclosedChannel);
    }

    private final class Lane implements Runnable {
        private final int resort;
        private final Thread worker;
        private volatile boolean unclosedChannel;

        Lane(int resort) {
            this.resort = resort;
            worker = new Thread(this, "consumer-v3-swipe-ack-" + resort);
        }

        @Override
        public void run() {
            while (!closed && pipeline.isIntakeOpen()) {
                Channel channel = null;
                long generation = 0;
                try {
                    channel = Objects.requireNonNull(channels.call(), "Swipe channel factory returned null");
                    if (closed) return;
                    if (channel instanceof RecoverableChannel
                            || channel.getConnection() instanceof RecoverableConnection) {
                        LOG.severe("Swipe intake requires automatic recovery to be disabled for resort " + resort);
                        return;
                    }
                    generation = pipeline.openSettlementChannel(resort, worker);
                    if (generation == 0) return;
                    runChannel(new Lease(this, channel, generation));
                } catch (Exception failure) {
                    if (!closed) {
                        LOG.warning("Swipe channel stopped for resort " + resort + ": "
                                + failure.getClass().getSimpleName());
                    }
                } finally {
                    if (generation != 0) {
                        pipeline.invalidateChannel(resort, generation);
                    }
                    unclosedChannel = !abort(channel);
                }
                if (unclosedChannel) {
                    // A successor cannot run while the predecessor may still consume on the same queue.
                    return;
                }
                waitToReconnect();
            }
        }

        private void runChannel(Lease lease) throws IOException {
            Channel channel = lease.channel;
            channel.addShutdownListener(cause -> lease.breakChannel());
            channel.basicQos(pipeline.prefetchPerResort());
            String consumerTag = channel.basicConsume("resort." + resort, false,
                    (tag, delivery) -> lease.receive(delivery), tag -> lease.breakChannel());

            long flushAt = System.nanoTime() + flushNanos;
            boolean cancelled = false;
            while (!closed && !lease.broken && channel.isOpen()) {
                if (!cancelled && !pipeline.isIntakeOpen()) {
                    channel.basicCancel(consumerTag);
                    cancelled = true;
                }
                boolean timed = System.nanoTime() - flushAt >= 0;
                int minimum = timed || cancelled ? 1 : batchSize;
                long tag = pipeline.takeAckPrefix(resort, lease.generation, minimum, batchSize);
                while (tag != 0 && !closed && !lease.broken && channel.isOpen()) {
                    // An exception here ends this channel generation. The tag is never sent again.
                    channel.basicAck(tag, true);
                    if (!pipeline.ackPrefixSent(resort, lease.generation, tag)) {
                        throw new IOException("ACK channel generation changed during send");
                    }
                    tag = pipeline.takeAckPrefix(resort, lease.generation, minimum, batchSize);
                }
                if (timed) {
                    flushAt = System.nanoTime() + flushNanos;
                }
                long wait = flushAt - System.nanoTime();
                if (wait > 0 && !closed && !lease.broken) {
                    LockSupport.parkNanos(wait);
                }
            }
        }

        private void waitToReconnect() {
            long until = System.nanoTime() + reopenNanos;
            while (!closed && pipeline.isIntakeOpen()) {
                long wait = until - System.nanoTime();
                if (wait <= 0) return;
                LockSupport.parkNanos(wait);
            }
        }
    }

    private final class Lease {
        private final Lane lane;
        private final Channel channel;
        private final long generation;
        private volatile boolean broken;

        Lease(Lane lane, Channel channel, long generation) {
            this.lane = lane;
            this.channel = channel;
            this.generation = generation;
        }

        void receive(Delivery delivery) {
            if (closed || broken) return;
            try {
                var state = pipeline.receive(lane.resort, generation, delivery.getEnvelope().getDeliveryTag(),
                        delivery.getBody());
                if (state == ConsumerPipeline.Receipt.FULL || state == ConsumerPipeline.Receipt.STALE_CHANNEL) {
                    // Skipping this tag and accepting a later one could ACK across an untracked delivery.
                    breakChannel();
                } else if (state == ConsumerPipeline.Receipt.CLOSED) {
                    LockSupport.unpark(lane.worker);
                }
            } catch (RuntimeException failure) {
                breakChannel();
            }
        }

        void breakChannel() {
            broken = true;
            LockSupport.unpark(lane.worker);
        }
    }

    private static boolean abort(Channel channel) {
        if (channel == null || !channel.isOpen()) return true;
        try {
            channel.abort();
        } catch (Exception failure) {
            LOG.warning("Swipe channel abort failed: " + failure.getClass().getSimpleName());
        }
        return !channel.isOpen();
    }
}
