package skitrak.consumer.v3.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import skitrak.consumer.v3.pipeline.ConsumerPipeline;
import skitrak.consumer.v3.pipeline.DeadLetter;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/** Dedicated publisher used by the pipeline's single dead-letter I/O worker. */
public final class RabbitDeadLetters implements ConsumerPipeline.DeadLetterSink {
    private final Callable<Channel> channels;
    private final String queueName;
    private final long confirmMillis;
    private final BooleanSupplier active;
    private Channel channel;
    private AtomicBoolean returned;

    public RabbitDeadLetters(Callable<Channel> channels, String queueName, Duration confirmTimeout) {
        this(channels, queueName, confirmTimeout, () -> true);
    }

    public RabbitDeadLetters(Callable<Channel> channels, String queueName, Duration confirmTimeout,
                             BooleanSupplier active) {
        this.channels = Objects.requireNonNull(channels);
        this.queueName = Objects.requireNonNull(queueName);
        this.active = Objects.requireNonNull(active);
        confirmMillis = Objects.requireNonNull(confirmTimeout).toMillis();
        if (queueName.isBlank() || confirmMillis < 1) {
            throw new IllegalArgumentException("Dead-letter queue and confirmation timeout are required");
        }
    }

    @Override
    public void publish(DeadLetter letter) throws Exception {
        try {
            requireActive();
            if (channel == null || !channel.isOpen()) {
                channel = channels.call();
                AtomicBoolean channelReturn = new AtomicBoolean();
                channel.addReturnListener(message -> channelReturn.set(true));
                returned = channelReturn;
                channel.queueDeclare(queueName, true, false, false, null);
                channel.confirmSelect();
            }
            returned.set(false);
            byte[] body = letter.body();
            var headers = new HashMap<String, Object>(Map.of("source-queue", "resort." + letter.resort,
                    "failure-reason", letter.reason, "body-omitted", body == null,
                    "db-write-attempts", letter.writeAttempts, "db-write-retries", Math.max(0, letter.writeAttempts - 1),
                    "dlq-publish-attempt", letter.publishAttempt));
            if (letter.sqlState != null) headers.put("failure-sql-state", letter.sqlState);
            var properties = new AMQP.BasicProperties.Builder().messageId(letter.eventId).deliveryMode(2)
                    .headers(headers).build();
            requireActive();
            channel.basicPublish("", queueName, true, properties, body == null ? new byte[0] : body);
            // RabbitMQ sends basic.return before the confirm for a mandatory unroutable publish.
            channel.waitForConfirmsOrDie(confirmMillis);
            if (returned.get()) throw new IOException("Dead-letter publish was unroutable");
        } catch (Exception failure) {
            Channel previous = channel;
            channel = null;
            if (previous != null) {
                try { previous.abort(); }
                catch (Exception cleanup) { failure.addSuppressed(cleanup); }
            }
            throw failure;
        }
    }

    private void requireActive() throws IOException {
        if (!active.getAsBoolean()) throw new IOException("Dead-letter owner is inactive");
    }
}
