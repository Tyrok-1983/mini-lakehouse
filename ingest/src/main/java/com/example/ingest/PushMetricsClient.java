package com.example.ingest;

import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Gauge;
import io.prometheus.client.exporter.PushGateway;

import java.net.URL;

/**
 * Пуш метрик ингеста в Pushgateway через клиент Prometheus simpleclient.
 * Кумулятивные итоги с запуска, постоянная группировка job=spark_ingest:
 * Pushgateway хранит серии до ручного удаления, поэтому группировка по батчу
 * создавала бы утекающие серии, а обнуляемые counter — бесконечные reset'ы.
 */
public class PushMetricsClient {

    private final PushGateway gateway;
    private final CollectorRegistry registry = new CollectorRegistry();
    private final Gauge valid = Gauge.build()
            .name("orders_ingest_valid_total")
            .help("Кумулятивное число валидных событий с запуска ингеста")
            .register(registry);
    private final Gauge invalid = Gauge.build()
            .name("orders_ingest_invalid_total")
            .help("Кумулятивное число некорректных событий с запуска ингеста")
            .register(registry);

    /**
     * Создаёт клиент пуша с параметрами из конфигурации.
     * URL собирается из host:port из application.properties (pushgateway.url).
     *
     * @param props загруженные свойства приложения
     */
    public PushMetricsClient(AppProperties props) {
        String hostPort = hostPort(props.getString("pushgateway.url", "PUSHGATEWAY_URL"));
        int colon = hostPort.indexOf(':');
        String host = colon < 0 ? hostPort : hostPort.substring(0, colon);
        int port = colon < 0 ? 9091 : Integer.parseInt(hostPort.substring(colon + 1));
        try {
            gateway = new PushGateway(new URL("http://" + host + ":" + port));
        } catch (java.net.MalformedURLException e) {
            throw new IllegalStateException("Некорректный адрес Pushgateway: " + hostPort, e);
        }
    }

    /**
     * Пушит накопленные итоги валидных/невалидных событий.
     * pushAdd заменяет серии той же группы (эквивалент pushReplace нового клиента).
     * Ошибка пуша не ломает ингест: наблюдаемость — необязательный канал.
     *
     * @param validTotal   кумулятивное число валидных событий с запуска
     * @param invalidTotal кумулятивное число некорректных событий с запуска
     */
    public void pushTotals(long validTotal, long invalidTotal) {
        valid.set(validTotal);
        invalid.set(invalidTotal);
        try {
            gateway.pushAdd(registry, "spark_ingest", null);
        } catch (Exception e) {
            System.err.println("[metrics] push failed: " + e.getMessage());
        }
    }

    /** Выделяет host:port из http(s)://-URL: клиенту нужны хост и порт отдельно. */
    private static String hostPort(String url) {
        return url.replaceFirst("^https?://", "").replaceAll("/.*$", "");
    }
}
