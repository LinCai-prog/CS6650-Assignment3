package skitrak.consumer.v3.leaderboard;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import model.LeaderboardUpdate;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;

/** Uses the A2 topic and snapshot RPC contracts. A3 adds generation probes and metadata. */
public final class RabbitLeaderboardTransport implements OrderedPublication.Sender, AutoCloseable {
    public static final String EXCHANGE = "skitrak.leaderboard.updates";
    public static final String SNAPSHOTS = "skitrak.leaderboard.snapshots";

    private final Callable<Channel> channelFactory;
    private final BooleanSupplier active;
    private Channel publication;

    public RabbitLeaderboardTransport(Callable<Channel> channelFactory, BooleanSupplier active) {
        this.channelFactory = channelFactory;
        this.active = active;
    }

    @Override
    public synchronized void publish(LeaderboardUpdate update) throws Exception {
        try {
            requireActive();
            if (publication == null || !publication.isOpen()) {
                publication = channelFactory.call();
                publication.exchangeDeclare(EXCHANGE, BuiltinExchangeType.TOPIC, true);
                publication.confirmSelect();
            }
            byte[] body = encode(update.toJson());
            requireActive();
            publication.basicPublish(EXCHANGE, "leaderboard." + update.getResortId() + "." + update.getDayId(),
                    false, new AMQP.BasicProperties.Builder().contentType("application/json")
                            .messageId(update.getEventId()).deliveryMode(2).build(), body);
            publication.waitForConfirmsOrDie(5000);
        } catch (Exception failure) {
            try { close(); }
            catch (Exception cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    private void requireActive() {
        if (!active.getAsBoolean()) throw new IllegalStateException("Leaderboard owner is fenced");
    }

    public static String startSnapshots(Channel channel, LiveLeaderboard board) throws java.io.IOException {
        channel.queueDeclare(SNAPSHOTS, true, false, false,
                Map.of("x-message-ttl", 5000, "x-max-length", 1000, "x-overflow", "reject-publish"));
        channel.basicQos(10);
        return channel.basicConsume(SNAPSHOTS, false, (tag, delivery) -> {
            long number = delivery.getEnvelope().getDeliveryTag();
            AMQP.BasicProperties properties = delivery.getProperties();
            if (properties.getReplyTo() == null || properties.getCorrelationId() == null) {
                channel.basicNack(number, false, false);
                return;
            }
            JsonObject response;
            try {
                JsonObject request = JsonParser.parseString(new String(delivery.getBody(), StandardCharsets.UTF_8))
                        .getAsJsonObject();
                response = reply(request, board);
                board.generation();
            } catch (LiveLeaderboard.FencedLeaderboardException fenced) {
                // Remove the obsolete consumer before returning this RPC for an active owner.
                if (channel.isOpen()) {
                    channel.basicCancel(tag);
                    channel.basicNack(number, false, true);
                }
                return;
            } catch (RuntimeException malformed) {
                channel.basicNack(number, false, false);
                return;
            }
            try {
                channel.basicPublish("", properties.getReplyTo(),
                        new AMQP.BasicProperties.Builder().correlationId(properties.getCorrelationId())
                                .contentType("application/json").build(), encode(response));
                channel.basicAck(number, false);
            } catch (java.io.IOException failure) {
                if (channel.isOpen()) channel.basicNack(number, false, true);
            }
        }, tag -> {});
    }

    static JsonObject reply(JsonObject request, LiveLeaderboard board) {
        if (request.has("type") && request.get("type").isJsonPrimitive()
                && "generation_probe".equals(request.get("type").getAsString())) {
            JsonObject response = new JsonObject();
            response.addProperty("type", "generation_probe_reply");
            response.addProperty("generation", board.generation());
            return response;
        }
        String resort = identifier(request, "resortId");
        String day = identifier(request, "dayId");
        if (!resort.matches("[1-9]|10")) {
            throw new IllegalArgumentException("Invalid resort");
        }
        JsonObject response = board.snapshot(resort, day).toSnapshotJson();
        response.remove("correction");
        return response;
    }

    private static String identifier(JsonObject json, String name) {
        if (!json.has(name) || !json.get(name).isJsonPrimitive() || !json.getAsJsonPrimitive(name).isString()) {
            throw new IllegalArgumentException("Invalid snapshot identifier");
        }
        String value = json.get(name).getAsString();
        if (!value.matches("[0-9]+") || Integer.parseInt(value) < 1) {
            throw new IllegalArgumentException("Invalid snapshot identifier");
        }
        return value;
    }

    private static byte[] encode(JsonObject json) {
        return json.toString().getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public synchronized void close() throws Exception {
        Channel previous = publication;
        publication = null;
        if (previous != null && previous.isOpen()) previous.close();
    }
}
