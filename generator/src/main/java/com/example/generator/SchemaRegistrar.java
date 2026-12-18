package com.example.generator;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

/**
 * Регистрация контрактов v1/v2 в Schema Registry и управление режимом совместимости.
 * Сценарий демо: v1 и v2 при режиме NONE, затем BACKWARD и демонстративная
 * попытка несовместимой v3 — Registry отвечает 409.
 * Схемы читаются из resources (schemas/*.json), параметры — из application.properties.
 */
public class SchemaRegistrar {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String baseUrl;
    private final String subject;
    private final int maxAttempts;
    private final long retryPauseMs;
    private final int requestTimeoutMs;
    private final HttpClient http;

    /**
     * Создаёт клиент реестра с параметрами из конфигурации.
     *
     * @param props загруженные свойства приложения
     */
    public SchemaRegistrar(AppProperties props) {
        this.baseUrl = props.getString("schema.registry.url", "SCHEMA_REGISTRY_URL");
        this.subject = props.getString("schema.registry.subject", null);
        this.maxAttempts = props.getInt("schema.registry.max-attempts", null);
        this.retryPauseMs = props.getLong("schema.registry.retry-pause-ms", null);
        this.requestTimeoutMs = props.getInt("schema.registry.request-timeout-ms", null);
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(props.getInt("schema.registry.connect-timeout-ms", null)))
                .build();
    }

    /**
     * Включает режим NONE на время первичной регистрации v1/v2: Confluent считает
     * добавление свойств в открытую модель (без additionalProperties:false) несовместимым
     * в BACKWARD, а регистрация базовых версий должна пройти без ограничений.
     */
    public void setCompatibilityNone() {
        setCompatibility("NONE");
    }

    /** Включает BACKWARD: новые версии схемы не должны ломать читателей предыдущей. */
    public void setCompatibilityBackward() {
        setCompatibility("BACKWARD");
    }

    /** Регистрирует контракт v1 из ресурса schemas/order-event-v1.json. */
    public void registerV1() {
        register(loadSchema("/schemas/order-event-v1.json"));
    }

    /** Регистрирует контракт v2 из ресурса schemas/order-event-v2.json. */
    public void registerV2() {
        register(loadSchema("/schemas/order-event-v2.json"));
    }

    /**
     * Демонстрация контракта: несовместимая v3 (amount строго число, без null)
     * должна быть отвергнута Registry ошибкой 409.
     *
     * @return true, если Registry неожиданно принял схему (демо-контракт сломан)
     */
    public boolean tryRegisterIncompatibleV3() {
        try {
            register(loadSchema("/schemas/order-event-v3-incompatible.json"));
            return true;
        } catch (RuntimeException e) {
            System.out.println("[Ожидаемо] Registry отверг несовместимую v3: " + e.getMessage());
            return false;
        }
    }

    /** Меняет режим совместимости subject'а (PUT /config/&lt;subject&gt;). */
    private void setCompatibility(String level) {
        HttpRequest req = requestBuilder(baseUrl + "/config/" + subject)
                .PUT(HttpRequest.BodyPublishers.ofString(json(Map.of("compatibility", level))))
                .build();
        send(req);
    }

    /** Регистрирует новую версию схемы (POST /subjects/&lt;subject&gt;/versions). */
    private void register(String schema) {
        HttpRequest req = requestBuilder(baseUrl + "/subjects/" + subject + "/versions")
                .POST(HttpRequest.BodyPublishers.ofString(json(Map.of("schemaType", "JSON", "schema", schema))))
                .build();
        send(req);
    }

    /** Сериализует JSON-тело запроса средствами Jackson. */
    private static String json(Map<String, String> payload) {
        try {
            return MAPPER.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Не удалось сериализовать запрос к Registry", e);
        }
    }

    /** Единый конструктор запросов: заголовки и таймаут на весь запрос. */
    private HttpRequest.Builder requestBuilder(String url) {
        return HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofMillis(requestTimeoutMs))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json");
    }

    /**
     * Ретраи ТОЛЬКО на 5xx и соединительные ошибки: реестр после старта ещё
     * инициализирует Kafka-хранилище (_schemas). 4xx — финальный ответ:
     * 409 для несовместимой v3 ретраить нельзя, иначе демо зависнет.
     */
    private void send(HttpRequest req) {
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() / 100 == 2) {
                    return;
                }
                if (resp.statusCode() / 100 == 5) {
                    logRetry(attempt, "реестр ещё инициализируется (" + resp.statusCode() + ")");
                } else {
                    throw new IllegalStateException("Schema Registry вернул " + resp.statusCode() + ": " + resp.body());
                }
            } catch (IllegalStateException e) {
                throw e;
            } catch (java.io.IOException e) {
                logRetry(attempt, "реестр недоступен (соединение)");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Поток прерван во время запроса к Schema Registry", e);
            }
            sleep(retryPauseMs);
        }
        throw new RuntimeException("Schema Registry недоступен после " + maxAttempts + " попыток");
    }

    /** Диагностика ретрая раз в 5 попыток, чтобы не засорять лог. */
    private void logRetry(int attempt, String what) {
        if (attempt % 5 == 0) {
            System.out.println("[generator] " + what + ", попытка " + attempt + "/" + maxAttempts);
        }
    }

    /** Читает JSON-схему из ресурса модуля. */
    private static String loadSchema(String resourcePath) {
        try (InputStream in = SchemaRegistrar.class.getResourceAsStream(resourcePath)) {
            if (in == null) {
                throw new IllegalStateException("Ресурс схемы не найден: " + resourcePath);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Не удалось прочитать схему " + resourcePath, e);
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
