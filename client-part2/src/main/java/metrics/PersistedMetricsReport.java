package metrics;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;

public final class PersistedMetricsReport {
    private PersistedMetricsReport() {}

    public static void collect(HttpClient client, String baseUrl, String mode, int day, Instant started)
            throws IOException, InterruptedException {
        if (!Boolean.parseBoolean(System.getenv("SKITRAK_REPORT_METRICS"))) return;
        var parameters = new LinkedHashMap<String, String>();
        parameters.put("startTime", option("START_TIME", started.toString()));
        parameters.put("endTime", option("END_TIME", Instant.now().toString()));
        parameters.put("skierId", option("SKIER_ID", "1"));
        parameters.put("resortId", option("RESORT_ID", "1"));
        parameters.put("dayId", option("DAY_ID", Integer.toString(day)));
        parameters.put("bucket", option("BUCKET", "minute"));
        String query = parameters.entrySet().stream()
                .map(pair -> pair.getKey() + "=" + URLEncoder.encode(pair.getValue(), StandardCharsets.UTF_8))
                .collect(java.util.stream.Collectors.joining("&"));
        var request = HttpRequest.newBuilder(URI.create(baseUrl.replaceAll("/+$", "") + "/metrics?" + query))
                .timeout(Duration.ofSeconds(20)).GET().build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        System.out.println("PERSISTED_METRICS HTTP " + response.statusCode() + " " + response.body());
        if (response.statusCode() != 200) throw new IOException("Metrics API returned " + response.statusCode());
        Files.writeString(Path.of("persisted_metrics_" + mode + ".json"), response.body() + "\n");
    }

    private static String option(String name, String fallback) {
        return System.getenv().getOrDefault("LOAD_METRICS_" + name, fallback);
    }
}
