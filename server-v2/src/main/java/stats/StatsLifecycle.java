package stats;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.postgresql.ds.PGSimpleDataSource;

import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;
import javax.servlet.annotation.WebListener;

@WebListener
public final class StatsLifecycle implements ServletContextListener {
    private HikariDataSource pool;

    @Override
    public void contextInitialized(ServletContextEvent event) {
        String url = System.getenv("SKITRAK_JDBC_URL");
        if (url == null || url.isBlank()) return;

        var source = new PGSimpleDataSource();
        source.setURL(url);
        source.setUser(System.getenv("SKITRAK_DB_USER"));
        source.setPassword(System.getenv("SKITRAK_DB_PASSWORD"));
        source.setConnectTimeout(3);
        source.setSocketTimeout(10);
        var config = new HikariConfig();
        config.setDataSource(source);
        config.setReadOnly(true);
        config.setMinimumIdle(0);
        config.setMaximumPoolSize(Integer.parseInt(System.getenv().getOrDefault("SKITRAK_READ_CONNECTIONS", "4")));
        config.setConnectionTimeout(2000);
        // Allow the ingest and live leaderboard paths to start during a PostgreSQL outage.
        config.setInitializationFailTimeout(-1);
        pool = new HikariDataSource(config);
        event.getServletContext().setAttribute(StatsQueries.class.getName(), new StatsQueries(pool));
    }

    @Override
    public void contextDestroyed(ServletContextEvent event) {
        event.getServletContext().removeAttribute(StatsQueries.class.getName());
        if (pool != null) pool.close();
    }
}
