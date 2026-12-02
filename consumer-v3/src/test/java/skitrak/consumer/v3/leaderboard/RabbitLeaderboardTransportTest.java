package skitrak.consumer.v3.leaderboard;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import model.LeaderboardUpdate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "SKITRAK_STAGE4_RABBIT_TEST", matches = "disposable")
class RabbitLeaderboardTransportTest {
    @Test
    void brokersOrderedNotificationsAndAnswersSnapshotAndGenerationRequests() throws Exception {
        var factory = new ConnectionFactory();
        factory.setHost("127.0.0.1");
        factory.setPort(Integer.parseInt(System.getenv("RABBITMQ_PORT")));
        factory.setUsername(System.getenv("RABBITMQ_USERNAME"));
        factory.setPassword(System.getenv("RABBITMQ_PASSWORD"));
        factory.setAutomaticRecoveryEnabled(false);
        var active = new AtomicBoolean(true);
        try (var connection = factory.newConnection(); var subscriber = connection.createChannel();
             var snapshotChannel = connection.createChannel();
             var transport = new RabbitLeaderboardTransport(connection::createChannel, active::get);
             var publication = new OrderedPublication(active::get, transport, Duration.ofMillis(10))) {
            subscriber.exchangeDeclare(RabbitLeaderboardTransport.EXCHANGE, BuiltinExchangeType.TOPIC, true);
            var queue = subscriber.queueDeclare().getQueue();
            subscriber.queueBind(queue, RabbitLeaderboardTransport.EXCHANGE, "leaderboard.1.017");
            var updated = new LinkedBlockingQueue<Delivery>();
            subscriber.basicConsume(queue, true, (tag, delivery) -> updated.add(delivery), tag -> {});
            var board = new LiveLeaderboard(3, List.of(), active::get, publication, Clock.systemUTC());
            RabbitLeaderboardTransport.startSnapshots(snapshotChannel, board);
            for (int i = 1; i <= 3; i++) {
                transport.publish(new LeaderboardUpdate("event-" + i, "1", "017", 3_000_000_000L + i,
                        "source", "aggregate", List.of(Map.entry("42", 100L * i)), 3, i == 3));
            }
            for (int i = 1; i <= 3; i++) {
                Delivery next = updated.poll(5, TimeUnit.SECONDS);
                assertNotNull(next);
                assertEquals("event-" + i, next.getProperties().getMessageId());
                var update = LeaderboardUpdate.fromJson(parse(next));
                assertEquals(3_000_000_000L + i, update.getVersion());
                assertEquals(i == 3, update.isCorrection());
            }

            JsonObject snapshot = rpc(subscriber, "snapshot", "{\"resortId\":\"1\",\"dayId\":\"017\"}");
            assertEquals(3_000_000_000L, LeaderboardUpdate.fromSnapshot(snapshot).getVersion());
            assertTrue(snapshot.getAsJsonArray("top10").isEmpty());
            JsonObject probe = rpc(subscriber, "probe", "{\"type\":\"generation_probe\"}");
            assertEquals("generation_probe_reply", probe.get("type").getAsString());
            assertEquals(3, probe.get("generation").getAsLong());

            active.set(false);
            assertThrows(IllegalStateException.class, () -> transport.publish(new LeaderboardUpdate(
                    "fenced", "1", "017", 3_000_000_004L, null, null, List.of(), 3, false)));
            assertTrue(updated.isEmpty());
            System.out.println("PASS: RabbitMQ confirmed ordered notifications, correlated the snapshot and probe RPC replies, and blocked a locally fenced send.");
        }
    }

    private static JsonObject rpc(Channel channel, String id, String body) throws Exception {
        var queue = channel.queueDeclare().getQueue();
        var replies = new LinkedBlockingQueue<Delivery>();
        channel.basicConsume(queue, true, (tag, delivery) -> replies.add(delivery), tag -> {});
        channel.basicPublish("", RabbitLeaderboardTransport.SNAPSHOTS,
                new AMQP.BasicProperties.Builder().correlationId(id).replyTo(queue).build(),
                body.getBytes(StandardCharsets.UTF_8));
        Delivery reply = replies.poll(5, TimeUnit.SECONDS);
        assertNotNull(reply);
        assertEquals(id, reply.getProperties().getCorrelationId());
        return parse(reply);
    }

    private static JsonObject parse(Delivery message) {
        return JsonParser.parseString(new String(message.getBody(), StandardCharsets.UTF_8)).getAsJsonObject();
    }
}
