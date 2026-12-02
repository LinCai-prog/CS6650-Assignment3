package skitrak.consumer.v3.leaderboard;

import skitrak.consumer.v3.pipeline.BatchConfig;
import skitrak.consumer.v3.pipeline.ConsumerPipeline;
import skitrak.consumer.v3.pipeline.PipelineConfig;
import skitrak.consumer.v3.pipeline.RecoveryConfig;
import skitrak.consumer.v3.storage.PostgresConsumerStore.StartedOwner;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Stage 4 composition root. The caller wires ordered delivery intake and owns transport resources. */
public final class LeaderboardConsumer implements AutoCloseable {
    public final ConsumerPipeline pipeline;
    public final LiveLeaderboard leaderboard;
    public final OrderedPublication publication;

    public LeaderboardConsumer(PipelineConfig config, BatchConfig batches, StartedOwner owner,
                               OrderedPublication.Sender sender, Duration retryDelay) {
        this(config, batches, owner, sender, retryDelay, () -> true, null, null);
    }

    public LeaderboardConsumer(PipelineConfig config, BatchConfig batches, StartedOwner owner,
                               OrderedPublication.Sender sender, Duration retryDelay, BooleanSupplier running,
                               RecoveryConfig recovery, ConsumerPipeline.DeadLetterSink deadLetters) {
        var writer = owner.writer();
        BooleanSupplier active = () -> writer.isActive() && running.getAsBoolean();
        publication = new OrderedPublication(active, sender, retryDelay);
        leaderboard = new LiveLeaderboard(owner.snapshot().generation(), owner.snapshot().totals(),
                active, publication, Clock.systemUTC());
        pipeline = new ConsumerPipeline(config, Objects.requireNonNull(batches), owner, leaderboard,
                recovery, deadLetters);
    }

    @Override
    public void close() {
        pipeline.close();
        publication.close();
    }
}
