package skitrak.consumer.v3;

import com.google.gson.Gson;
import com.rabbitmq.client.ConnectionFactory;
import org.postgresql.ds.PGSimpleDataSource;
import skitrak.consumer.v3.pipeline.BatchConfig;
import skitrak.consumer.v3.pipeline.PipelineConfig;
import skitrak.consumer.v3.pipeline.RecoveryConfig;
import skitrak.consumer.v3.storage.PostgresConsumerStore;
import skitrak.consumer.v3.storage.PostgresWriterPool;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Standalone composition root. The ingest deployment provisions the source queues first. */
public final class ConsumerApplication {
    private static final Gson JSON = new Gson();

    private ConsumerApplication() {}

    public static void main(String[] args) throws Exception {
        var database = new PGSimpleDataSource();
        database.setURL(required("SKITRAK_JDBC_URL"));
        database.setUser(required("SKITRAK_DB_USER"));
        database.setPassword(required("SKITRAK_DB_PASSWORD"));
        database.setConnectTimeout(3);
        database.setSocketTimeout(number("SKITRAK_DB_SOCKET_SECONDS", 15));
        var rabbit = new ConnectionFactory();
        rabbit.setHost(setting("RABBITMQ_HOST", "127.0.0.1"));
        rabbit.setPort(number("RABBITMQ_PORT", 5672));
        rabbit.setUsername(required("RABBITMQ_USERNAME"));
        rabbit.setPassword(required("RABBITMQ_PASSWORD"));
        rabbit.setVirtualHost(setting("RABBITMQ_VHOST", "/"));
        rabbit.setConnectionTimeout(3000);

        int resorts = number("SKITRAK_RESORTS", 10);
        int writers = number("SKITRAK_WRITERS", 4);
        int capacity = number("SKITRAK_GLOBAL_CAPACITY", 4096);
        var pipeline = new PipelineConfig(resorts, number("SKITRAK_PREFETCH", 512),
                number("SKITRAK_MAX_BODY_BYTES", 4096), capacity, number("SKITRAK_RESORT_CAPACITY", 512),
                number("SKITRAK_PUBLICATION_CAPACITY", Math.multiplyExact(2, capacity)),
                number("SKITRAK_INTAKE_THREADS", 4), number("SKITRAK_AGGREGATION_THREADS", 4), writers,
                number("SKITRAK_COMPLETION_BURST", 8), number("SKITRAK_QUANTUM_TASKS", 32),
                millis("SKITRAK_QUANTUM_MS", 2));
        var batch = new BatchConfig(BatchConfig.Mode.valueOf(
                setting("SKITRAK_BATCH_MODE", "MIXED").toUpperCase(Locale.ROOT)),
                number("SKITRAK_BATCH_SIZE", 500), millis("SKITRAK_FLUSH_MS", 100));
        var recovery = new RecoveryConfig(millis("SKITRAK_RETRY_INITIAL_MS", 100), millis("SKITRAK_RETRY_CAP_MS", 5000),
                number("SKITRAK_BREAKER_THRESHOLD", 3), millis("SKITRAK_BREAKER_COOLDOWN_MS", 2000),
                number("SKITRAK_ATTEMPTS", 6), millis("SKITRAK_RETRY_WINDOW_MS", 30000));
        var grace = millis("SKITRAK_SHUTDOWN_MS", 30000);
        var config = new ConsumerRuntime.Config(pipeline, batch, recovery, setting("SKITRAK_DLQ", "skitrak.swipes.dlq"),
                millis("SKITRAK_DLQ_CONFIRM_MS", 2000), number("SKITRAK_ACK_BATCH_SIZE", 64),
                millis("SKITRAK_ACK_FLUSH_MS", 50), millis("SKITRAK_RECONNECT_MS", 250), grace,
                millis("SKITRAK_OWNERSHIP_CHECK_MS", 1000));
        var stopped = new CountDownLatch(1);
        try (var pool = PostgresWriterPool.open(database, number("SKITRAK_WRITE_CONNECTIONS", writers + 2),
                millis("SKITRAK_CHECKOUT_MS", 2000));
             var runtime = ConsumerRuntime.start(new PostgresConsumerStore(pool, 1000), rabbit, config)) {
            var shutdown = new Thread(() -> {
                try {
                    ConsumerRuntime.Shutdown outcome = runtime.shutdown(grace);
                    System.out.println("SKITRAK_SHUTDOWN " + outcome);
                    report(runtime, pool, resorts);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    // Closing here also handles normal JVM shutdown, where main may not run its finally block.
                    pool.close();
                    stopped.countDown();
                }
            }, "consumer-v3-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdown);
            System.out.println("SKITRAK_READY generation=" + runtime.generation());
            try {
                long interval = millis("SKITRAK_REPORT_MS", 2000).toMillis();
                while (!stopped.await(interval, TimeUnit.MILLISECONDS)) {
                    report(runtime, pool, resorts);
                    if (runtime.pipeline().failure() != null) {
                        throw new IllegalStateException("Consumer pipeline stopped", runtime.pipeline().failure());
                    }
                }
            } finally {
                if (stopped.getCount() != 0) {
                    try { Runtime.getRuntime().removeShutdownHook(shutdown); }
                    catch (IllegalStateException jvmShuttingDown) { /* The hook owns shutdown. */ }
                }
            }
        }
    }

    private static void report(ConsumerRuntime runtime, com.zaxxer.hikari.HikariDataSource pool, int resorts) {
        var pipeline = runtime.pipeline();
        var acks = new java.util.LinkedHashMap<Integer, Object>();
        for (int id = 1; id <= resorts; id++) acks.put(id, pipeline.ackMetrics(id));
        var connections = pool.getHikariPoolMXBean();
        var poolStats = Map.of("active", connections.getActiveConnections(), "idle", connections.getIdleConnections(),
                "total", connections.getTotalConnections(), "waiting", connections.getThreadsAwaitingConnection());
        System.out.println("SKITRAK_METRICS " + JSON.toJson(Map.of("timestamp", Instant.now().toString(),
                "generation", runtime.generation(), "batch", pipeline.batchMetrics(), "recovery",
                pipeline.recoveryMetrics(), "acks", acks, "jdbcPool", poolStats)));
    }

    private static String setting(String key, String fallback) { return System.getenv().getOrDefault(key, fallback); }
    private static String required(String key) {
        String value = setting(key, "");
        if (value.isBlank()) throw new IllegalArgumentException(key + " is required");
        return value;
    }
    private static int number(String key, int fallback) {
        int value = Integer.parseInt(setting(key, Integer.toString(fallback)));
        if (value < 1) throw new IllegalArgumentException(key + " must be positive");
        return value;
    }
    private static Duration millis(String key, int fallback) { return Duration.ofMillis(number(key, fallback)); }
}
