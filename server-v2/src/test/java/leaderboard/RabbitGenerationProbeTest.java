package leaderboard;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "SKITRAK_STAGE4_RABBIT_TEST", matches = "disposable")
class RabbitGenerationProbeTest {
    @Test
    void sendsOneCorrelatedProbeAtATimeAndIgnoresTheExpiredReply() throws Exception {
        var factory = new ConnectionFactory();
        factory.setHost("127.0.0.1");
        factory.setPort(Integer.parseInt(System.getenv("RABBITMQ_PORT")));
        factory.setUsername(System.getenv("RABBITMQ_USERNAME"));
        factory.setPassword(System.getenv("RABBITMQ_PASSWORD"));
        var requests = new LinkedBlockingQueue<Delivery>();
        var observed = new LinkedBlockingQueue<Long>();
        try (var connection = factory.newConnection(); var channel = connection.createChannel();
             var host = new RabbitLeaderboardBackplane(update -> fail("Unexpected update"), () -> {},
                     observed::add, 100, 2000)) {
            channel.queueDeclare(RabbitLeaderboardBackplane.SNAPSHOT_QUEUE, true, false, false,
                    Map.of("x-message-ttl", 5000, "x-max-length", 1000, "x-overflow", "reject-publish"));
            channel.basicConsume(RabbitLeaderboardBackplane.SNAPSHOT_QUEUE, true,
                    (tag, delivery) -> requests.add(delivery), tag -> {});
            host.start();
            Delivery first = requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(first);
            assertTrue(new String(first.getBody(), StandardCharsets.UTF_8).contains("generation_probe"));
            assertNull(requests.poll(400, TimeUnit.MILLISECONDS));
            Delivery next = requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(next);
            assertNotEquals(first.getProperties().getCorrelationId(), next.getProperties().getCorrelationId());
            reply(channel, first, 1);
            reply(channel, next, 2);
            assertEquals(2L, observed.poll(5, TimeUnit.SECONDS));
            assertNull(observed.poll());
            System.out.println("PASS: ingest sent one probe at a time and ignored the expired correlation ID.");
        }
    }

    private static void reply(Channel channel, Delivery request, long generation) throws Exception {
        var headers = request.getProperties();
        channel.basicPublish("", headers.getReplyTo(),
                new AMQP.BasicProperties.Builder().correlationId(headers.getCorrelationId()).build(),
                ("{\"type\":\"generation_probe_reply\",\"generation\":" + generation + "}").getBytes(StandardCharsets.UTF_8));
    }
}
