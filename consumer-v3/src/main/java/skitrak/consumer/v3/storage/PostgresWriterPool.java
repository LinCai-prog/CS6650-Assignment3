package skitrak.consumer.v3.storage;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.Objects;

/** A dedicated, caller-owned pool for startup recovery and the generation-bound writers. */
public final class PostgresWriterPool {
    private PostgresWriterPool() {}

    public static HikariDataSource open(DataSource physicalSource, int maxConnections, Duration checkoutTimeout) {
        var config = new HikariConfig();
        config.setDataSource(Objects.requireNonNull(physicalSource));
        config.setMaximumPoolSize(maxConnections);
        config.setConnectionTimeout(Objects.requireNonNull(checkoutTimeout).toMillis());
        return new HikariDataSource(config);
    }
}
