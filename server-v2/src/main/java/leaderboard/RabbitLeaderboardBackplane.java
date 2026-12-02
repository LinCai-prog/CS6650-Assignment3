package leaderboard;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.rabbitmq.client.*;
import model.LeaderboardUpdate;
import rabbitmq.RabbitMQConfig;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/** Dedicated subscriber/RPC connection; the HTTP publisher keeps its channel pool. */
public final class RabbitLeaderboardBackplane implements SnapshotClient, AutoCloseable {
    public static final String EXCHANGE = "skitrak.leaderboard.updates";
    public static final String SNAPSHOT_QUEUE = "skitrak.leaderboard.snapshots";
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor();
    private final Map<String, CompletableFuture<LeaderboardUpdate>> requests = new ConcurrentHashMap<>();
    private final Consumer<LeaderboardUpdate> updates;
    private final Runnable recovered;
    private final LongConsumer generations;
    private final long probeIntervalMs;
    private final long probeTimeoutMs;
    private final AtomicReference<Probe> probe = new AtomicReference<>();
    private ScheduledFuture<?> probeTicker;
    private volatile Connection connection;
    private volatile Channel rpc;
    private volatile String replyQueue;
    private volatile boolean ready;
    private volatile boolean stopped;

    public RabbitLeaderboardBackplane(Consumer<LeaderboardUpdate> updates, Runnable recovered) {
        this(updates, recovered, null, 5000, 2000);
    }

    public RabbitLeaderboardBackplane(Consumer<LeaderboardUpdate> updates, Runnable recovered,
                                     LongConsumer generations, long probeIntervalMs, long probeTimeoutMs) {
        if (probeIntervalMs <= 0 || probeTimeoutMs <= 0) {
            throw new IllegalArgumentException("Probe timings must be positive");
        }
        this.updates = updates;
        this.recovered = recovered;
        this.generations = generations;
        this.probeIntervalMs = probeIntervalMs;
        this.probeTimeoutMs = probeTimeoutMs;
    }
    public void start() { worker.scheduleWithFixedDelay(this::ensureConnected, 0, 3, TimeUnit.SECONDS); }
    public boolean isReady() { return ready && connection != null && connection.isOpen(); }

    private void ensureConnected() {
        if (stopped || isReady()) return;
        disconnect();
        try {
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost(RabbitMQConfig.HOST); factory.setPort(RabbitMQConfig.PORT);
            factory.setUsername(RabbitMQConfig.USERNAME); factory.setPassword(RabbitMQConfig.PASSWORD);
            factory.setVirtualHost(RabbitMQConfig.VHOST);
            factory.setConnectionTimeout(5000); factory.setRequestedHeartbeat(15);
            factory.setAutomaticRecoveryEnabled(false);
            Connection opened = factory.newConnection("skitrak-ingest-leaderboard");
            connection = opened;
            opened.addShutdownListener(cause -> {
                if (connection != opened) return;
                ready = false;
                clearProbe();
                requests.values().forEach(future -> future.completeExceptionally(new IllegalStateException("Backplane disconnected")));
                requests.clear();
            });
            Channel notifications = opened.createChannel();
            notifications.exchangeDeclare(EXCHANGE, BuiltinExchangeType.TOPIC, true);
            String updateQueue = notifications.queueDeclare().getQueue();
            notifications.queueBind(updateQueue, EXCHANGE, "leaderboard.*.*");
            notifications.basicQos(20);
            notifications.basicConsume(updateQueue, false, (tag, delivery) -> {
                try {
                    LeaderboardUpdate update = LeaderboardUpdate.fromJson(JsonParser.parseString(
                            new String(delivery.getBody(), StandardCharsets.UTF_8)).getAsJsonObject());
                    updates.accept(update);
                    notifications.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                } catch (RuntimeException malformed) {
                    notifications.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);
                }
            }, tag -> ready = false);
            Channel replies = opened.createChannel();
            // Snapshot service must exist before this host advertises readiness.
            if (replies.queueDeclarePassive(SNAPSHOT_QUEUE).getConsumerCount() == 0) {
                throw new IllegalStateException("Snapshot service is not ready");
            }
            replyQueue = replies.queueDeclare().getQueue();
            replies.addReturnListener((code, text, exchange, key, properties, body) -> {
                if (connection != opened) return;
                Probe pending = probe.get();
                if (pending != null && pending.id.equals(properties.getCorrelationId())) {
                    pending.reply.completeExceptionally(new IllegalStateException("Generation probe unavailable"));
                    return;
                }
                CompletableFuture<LeaderboardUpdate> request = requests.remove(properties.getCorrelationId());
                if (request != null) request.completeExceptionally(new IllegalStateException("Snapshot service unavailable"));
            });
            replies.basicConsume(replyQueue, true, (tag, delivery) -> {
                if (connection != opened) return;
                String id = delivery.getProperties().getCorrelationId();
                if (id == null) return;
                Probe pending = probe.get();
                if (pending != null && pending.id.equals(id)) {
                    try {
                        var reply = JsonParser.parseString(new String(delivery.getBody(), StandardCharsets.UTF_8))
                                .getAsJsonObject();
                        long generation = reply.get("generation").getAsBigDecimal().longValueExact();
                        if (!"generation_probe_reply".equals(reply.get("type").getAsString())
                                || !LeaderboardUpdate.isValidGeneration(generation)) {
                            throw new IllegalArgumentException("Invalid generation reply");
                        }
                        pending.reply.complete(generation);
                    } catch (RuntimeException invalid) {
                        pending.reply.completeExceptionally(invalid);
                    }
                    return;
                }
                CompletableFuture<LeaderboardUpdate> request = requests.remove(id);
                if (request == null) return;
                try {
                    request.complete(LeaderboardUpdate.fromSnapshot(JsonParser.parseString(
                            new String(delivery.getBody(), StandardCharsets.UTF_8)).getAsJsonObject()));
                } catch (RuntimeException e) { request.completeExceptionally(e); }
            }, tag -> ready = false);
            rpc = replies; ready = true;
            if (generations != null) {
                probeTicker = worker.scheduleWithFixedDelay(this::probeGeneration, 0, probeIntervalMs,
                        TimeUnit.MILLISECONDS);
            }
            recovered.run();
            System.out.println("Leaderboard backplane ready: " + updateQueue);
        } catch (Exception e) {
            disconnect();
            System.err.println("Leaderboard backplane unavailable; retrying: " + e.getClass().getSimpleName());
        }
    }

    private void probeGeneration() {
        Channel channel = rpc;
        if (!isReady() || channel == null) return;
        Probe pending = new Probe();
        if (!probe.compareAndSet(null, pending)) return;
        pending.reply.orTimeout(probeTimeoutMs, TimeUnit.MILLISECONDS).whenComplete((generation, failure) -> {
            if (probe.compareAndSet(pending, null) && failure == null && isReady() && rpc == channel) {
                generations.accept(generation);
            }
        });
        JsonObject request = new JsonObject();
        request.addProperty("type", "generation_probe");
        try {
            publish(channel, pending.id, request, probeTimeoutMs);
        } catch (Exception failure) {
            pending.reply.completeExceptionally(failure);
        }
    }

    private void clearProbe() {
        Probe pending = probe.getAndSet(null);
        if (pending != null) pending.reply.cancel(false);
    }

    private static final class Probe {
        final String id = UUID.randomUUID().toString();
        final CompletableFuture<Long> reply = new CompletableFuture<>();
    }

    @Override
    public CompletableFuture<LeaderboardUpdate> fetch(String resort, String day) {
        CompletableFuture<LeaderboardUpdate> future = new CompletableFuture<>();
        if (!isReady() || requests.size() >= 1000) {
            future.completeExceptionally(new IllegalStateException("Backplane not ready")); return future;
        }
        String id = UUID.randomUUID().toString();
        requests.put(id, future);
        future.orTimeout(5, TimeUnit.SECONDS).whenComplete((value, error) -> requests.remove(id, future));
        try {
            JsonObject request = new JsonObject(); request.addProperty("resortId", resort); request.addProperty("dayId", day);
            publish(rpc, id, request, 5000);
        } catch (Exception e) { future.completeExceptionally(e); }
        return future;
    }

    private void publish(Channel channel, String id, JsonObject request, long expirationMs) throws java.io.IOException {
        String replyTo = replyQueue;
        synchronized (channel) {
            if (channel != rpc || !isReady()) throw new java.io.IOException("Backplane channel changed");
            channel.basicPublish("", SNAPSHOT_QUEUE, true,
                    new AMQP.BasicProperties.Builder().contentType("application/json").replyTo(replyTo)
                            .correlationId(id).expiration(Long.toString(expirationMs)).build(),
                    request.toString().getBytes(StandardCharsets.UTF_8));
        }
    }

    private void disconnect() {
        ready = false;
        clearProbe();
        if (probeTicker != null) {
            probeTicker.cancel(false);
            probeTicker = null;
        }
        Connection previous = connection; connection = null; rpc = null;
        if (previous != null) try { previous.close(); } catch (Exception ignored) { }
        requests.values().forEach(future -> future.completeExceptionally(new IllegalStateException("Backplane unavailable")));
        requests.clear();
    }
    @Override
    public void close() {
        stopped = true; worker.shutdownNow(); disconnect();
    }
}
