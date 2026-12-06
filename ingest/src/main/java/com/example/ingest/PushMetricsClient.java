package com.example.ingest;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Пуш метрик микробатча в Pushgateway (Prometheus): valid/invalid счётчики. */
public class PushMetricsClient {

    private final String pushgatewayUrl;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    public PushMetricsClient(String pushgatewayUrl) {
        this.pushgatewayUrl = pushgatewayUrl;
    }

    /** text/plain exposition format: metric value; job/instance groupings в пути. */
    public void pushBatchMetrics(long validCount, long invalidCount, long batchId) {
        String body = "# TYPE orders_ingest_valid_total counter\n"
                + "# TYPE orders_ingest_invalid_total counter\n"
                + "orders_ingest_valid_total " + validCount + "\n"
                + "orders_ingest_invalid_total " + invalidCount + "\n";
        String path = pushgatewayUrl + "/metrics/job/spark_ingest/instance/batch_" + batchId;
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(path))
                    .header("Content-Type", "text/plain")
                    .PUT(HttpRequest.BodyPublishers.ofString(body)).build();
            http.send(req, HttpResponse.BodyHandlers.discarding());
        } catch (Exception e) {
            // Наблюдаемость не должна ломать ингест: ошибка пуша — только лог.
            System.err.println("[metrics] push failed: " + e.getMessage());
        }
    }
}
