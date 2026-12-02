package stats;

import com.google.gson.JsonObject;

import javax.servlet.ServletContext;
import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.regex.Pattern;

@WebServlet("/metrics")
public final class StatsServlet extends HttpServlet {
    private static final Pattern ID = Pattern.compile("[0-9]+");
    private static final Instant MIN_TIME = Instant.parse("0001-01-01T00:00:00Z");
    private static final Instant MAX_TIME = Instant.parse("9999-12-31T23:59:59Z");

    public static void skier(ServletContext context, String skierId, HttpServletResponse response) throws IOException {
        respond(context, response, queries -> queries.skier(positiveId(skierId, "skierId")));
    }

    @Override
    protected void doGet(HttpServletRequest request, HttpServletResponse response) throws IOException {
        respond(getServletContext(), response, queries -> {
            String skier = positiveId(value(request, "skierId", "1"), "skierId");
            String resort = value(request, "resortId", "1");
            if (!resort.matches("[1-9]|10")) throw new IllegalArgumentException("resortId must be in 1..10");
            String day = positiveId(value(request, "dayId", "1"), "dayId");
            int limit = Integer.parseInt(positiveId(value(request, "limit", "100"), "limit"));
            if (limit > 1000) throw new IllegalArgumentException("limit must be in 1..1000");
            String bucket = value(request, "bucket", "minute");
            if (!bucket.equals("minute") && !bucket.equals("second")) {
                throw new IllegalArgumentException("bucket must be second or minute");
            }
            Instant start = time(request, "startTime");
            Instant end = time(request, "endTime");
            Duration max = bucket.equals("second") ? Duration.ofHours(6) : Duration.ofDays(31);
            if (!start.isBefore(end) || Duration.between(start, end).compareTo(max) > 0) {
                throw new IllegalArgumentException("Invalid window for the selected bucket");
            }
            return queries.metrics(skier, resort, day, start, end, bucket, limit);
        });
    }

    private static void respond(ServletContext context, HttpServletResponse response, Query work) throws IOException {
        response.setContentType("application/json");
        response.setCharacterEncoding("UTF-8");
        response.setHeader("Cache-Control", "no-store");
        var queries = (StatsQueries) context.getAttribute(StatsQueries.class.getName());
        if (queries == null) {
            error(response, 503, "PostgreSQL statistics are unavailable");
            return;
        }
        try {
            JsonObject result = work.execute(queries);
            response.getWriter().write(result.toString());
        } catch (IllegalArgumentException invalid) {
            error(response, 400, invalid.getMessage());
        } catch (SQLException unavailable) {
            context.log("Statistics query unavailable (SQLSTATE " + unavailable.getSQLState() + ")");
            error(response, 503, "PostgreSQL statistics are unavailable");
        }
    }

    private static String positiveId(String value, String name) {
        try {
            if (ID.matcher(value).matches() && Integer.parseInt(value) > 0) return value;
        } catch (NumberFormatException invalid) {
            // Out-of-range IDs cannot match the ingest contract.
        }
        throw new IllegalArgumentException(name + " must be a positive integer");
    }

    private static Instant time(HttpServletRequest request, String name) {
        String raw = request.getParameter(name);
        if (raw == null) throw new IllegalArgumentException(name + " is required");
        try {
            Instant parsed = Instant.parse(raw);
            if (parsed.isBefore(MIN_TIME) || parsed.isAfter(MAX_TIME)) {
                throw new IllegalArgumentException(name + " must have a UTC year in 1..9999");
            }
            return parsed;
        }
        catch (DateTimeParseException invalid) { throw new IllegalArgumentException(name + " must be an ISO-8601 instant"); }
    }

    private static String value(HttpServletRequest request, String name, String fallback) {
        String raw = request.getParameter(name);
        return raw == null ? fallback : raw;
    }

    private static void error(HttpServletResponse response, int status, String message) throws IOException {
        response.setStatus(status);
        var body = new JsonObject();
        body.addProperty("error", message);
        response.getWriter().write(body.toString());
    }

    @FunctionalInterface
    private interface Query { JsonObject execute(StatsQueries queries) throws SQLException; }
}
