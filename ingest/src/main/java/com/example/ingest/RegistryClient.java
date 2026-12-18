package com.example.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Клиент Schema Registry: чтение последней версии контракта с ретраями.
 * Используется ингестом на старте, чтобы зафиксировать версию контракта потока.
 */
public class RegistryClient {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String baseUrl;
    private final int requestTimeoutMs;
    private final int maxAttempts;
    private final long pauseMinMs;
    private final long pauseMaxMs;
    private final HttpClient http;

    /**
     * Создаёт клиент реестра с параметрами из конфигурации.
     *
     * @param props загруженные свойства приложения
     */
    public RegistryClient(AppProperties props) {
        this.baseUrl = props.getString("schema.registry.url", "SCHEMA_REGISTRY_URL");
        this.requestTimeoutMs = props.getInt("schema.registry.request-timeout-ms", null);
        this.maxAttempts = props.getInt("schema.registry.max-attempts", null);
        this.pauseMinMs = props.getLong("schema.registry.retry-pause-min-ms", null);
        this.pauseMaxMs = props.getLong("schema.registry.retry-pause-max-ms", null);
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(props.getInt("schema.registry.connect-timeout-ms", null)))
                .build();
    }

    /**
     * GET /subjects/&lt;subject&gt;/versions/latest — JSON со схемой контракта.
     * 404 = субъект ещё не зарегистрирован генератором (гонка старта) — ретраится
     * с растущей паузой до pauseMaxMs (~6 минут запаса). Прочие 4xx — финальная
     * ошибка (баг конфигурации, ждать бессмысленно). Соединительные ошибки ретраятся.
     *
     * @param subject имя субъекта контракта, например orders-events-value
     * @return текст JSON-схемы
     */
    public String fetchLatestSchema(String subject) {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/subjects/" + subject + "/versions/latest"))
                .timeout(Duration.ofMillis(requestTimeoutMs))
                .GET().build();
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200) {
                    if (attempt > 1) {
                        System.out.println("[ingest] схема получена с попытки " + attempt);
                    }
                    return extractSchema(resp.body());
                }
                if (resp.statusCode() == 404) {
                    logRetry(attempt, "контракт ещё не зарегистрирован (404) — ждём генератор");
                } else {
                    throw new IllegalStateException("Registry вернул " + resp.statusCode() + ": " + resp.body());
                }
            } catch (IllegalStateException e) {
                throw e;
            } catch (java.io.IOException e) {
                logRetry(attempt, "Registry недоступен (соединение): " + e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Поток прерван при запросе схемы из Registry", e);
            }
            sleep(Math.min(pauseMinMs * attempt, pauseMaxMs));
        }
        throw new RuntimeException("Схема контракта недоступна: генератор не зарегистрировал контракты вовремя");
    }

    /** Достаёт значение поля schema из ответа Registry средствами Jackson. */
    static String extractSchema(String body) {
        try {
            JsonNode node = MAPPER.readTree(body).get("schema");
            if (node == null || !node.isTextual()) {
                throw new IllegalStateException("Поле schema не найдено в ответе Registry");
            }
            return node.asText();
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Не удалось разобрать ответ Registry", e);
        }
    }

    /** Диагностика ретрая раз в 5 попыток. */
    private void logRetry(int attempt, String what) {
        if (attempt % 5 == 0) {
            System.out.println("[ingest] " + what + ", попытка " + attempt + "/" + maxAttempts);
        }
    }

    /** Пауза с восстановлением флага прерывания. */
    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
