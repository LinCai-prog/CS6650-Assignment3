package stats;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

final class StatsQueries {
    private final DataSource pool;

    StatsQueries(DataSource pool) { this.pool = pool; }

    JsonObject skier(String skierId) throws SQLException {
        try (var connection = pool.getConnection()) {
            return skier(connection, skierId);
        }
    }

    private JsonObject skier(Connection connection, String skierId) throws SQLException {
        var rows = query(connection, "SELECT * FROM skitrak.skier_stats(?)", skierId);
        long runs = 0;
        long vertical = 0;
        for (JsonElement row : rows) {
            runs += row.getAsJsonObject().get("totalRuns").getAsLong();
            vertical += row.getAsJsonObject().get("totalVertical").getAsLong();
        }
        var response = new JsonObject();
        response.addProperty("skierId", skierId);
        response.addProperty("consistency", "committed");
        response.addProperty("totalRuns", runs);
        response.addProperty("totalVertical", vertical);
        response.add("perResortDay", rows);
        return response;
    }

    JsonObject metrics(String skierId, String resortId, String dayId, Instant start, Instant end,
                       String bucket, int limit) throws SQLException {
        var from = start.atOffset(ZoneOffset.UTC);
        var until = end.atOffset(ZoneOffset.UTC);
        try (var connection = pool.getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            try {
                var metrics = new JsonObject();
                metrics.addProperty("startTime", start.toString());
                metrics.addProperty("endTime", end.toString());
                metrics.addProperty("bucket", bucket);
                metrics.addProperty("resortId", resortId);
                metrics.addProperty("dayId", dayId);
                metrics.addProperty("limit", limit);
                metrics.add("skierStats", skier(connection, skierId));
                metrics.add("resortLeaderboard", query(connection,
                        "SELECT * FROM skitrak.resort_leaderboard(?, ?, ?)", resortId, dayId, limit));
                metrics.add("visitedResorts", query(connection, "SELECT * FROM skitrak.visited_resorts(?)", skierId));
                metrics.add("activeSkierCount", query(connection, "SELECT skitrak.active_skier_count(?, ?) AS count",
                        from, until).get(0).getAsJsonObject().get("count"));
                var rates = query(connection, "SELECT * FROM skitrak.swipe_rate(?, ?, CAST(? AS interval))",
                        from, until, "1 " + bucket);
                long swipes = 0;
                for (JsonElement row : rates) swipes += row.getAsJsonObject().get("swipeCount").getAsLong();
                metrics.add("swipeRate", rates);
                metrics.addProperty("persistedSwipes", swipes);
                metrics.add("topSkiers", query(connection, "SELECT * FROM skitrak.top_skiers(?, ?, ?)", from, until, limit));
                metrics.add("topResorts", query(connection, "SELECT * FROM skitrak.top_resorts(?, ?, ?)", from, until, limit));
                metrics.add("skierParticipation", query(connection,
                        "SELECT * FROM skitrak.skier_participation(?, ?)", from, until));
                connection.commit();
                return metrics;
            } catch (SQLException | RuntimeException failure) {
                try { connection.rollback(); }
                catch (SQLException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }
    }

    private static JsonArray query(Connection connection, String sql, Object... parameters) throws SQLException {
        var result = new JsonArray();
        try (var statement = connection.prepareStatement(sql)) {
            statement.setQueryTimeout(5);
            for (int i = 0; i < parameters.length; i++) statement.setObject(i + 1, parameters[i]);
            try (var rows = statement.executeQuery()) {
                var metadata = rows.getMetaData();
                int columns = metadata.getColumnCount();
                String[] labels = new String[columns];
                for (int i = 0; i < columns; i++) labels[i] = camelCase(metadata.getColumnLabel(i + 1));
                while (rows.next()) {
                    var row = new JsonObject();
                    for (int i = 0; i < columns; i++) {
                        Object value = rows.getObject(i + 1);
                        if (value instanceof Number) row.addProperty(labels[i], (Number) value);
                        else if (value instanceof java.sql.Timestamp) {
                            row.addProperty(labels[i], rows.getObject(i + 1, OffsetDateTime.class).toInstant().toString());
                        } else row.addProperty(labels[i], value == null ? null : value.toString());
                    }
                    result.add(row);
                }
            }
        }
        return result;
    }

    private static String camelCase(String label) {
        var result = new StringBuilder();
        boolean uppercase = false;
        for (char letter : label.toCharArray()) {
            if (letter == '_') uppercase = true;
            else {
                result.append(uppercase ? Character.toUpperCase(letter) : letter);
                uppercase = false;
            }
        }
        return result.toString();
    }
}
