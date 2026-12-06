package com.example.generator;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Регистрация контрактов v1/v2 в Schema Registry + включение BACKWARD-совместимости. */
public class SchemaRegistrar {

    private final String baseUrl;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public SchemaRegistrar(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    private static final String SCHEMA_V1 = """
            {
              "$schema": "https://json-schema.org/draft/2020-12/schema",
              "title": "OrderEvent",
              "type": "object",
              "required": ["order_id", "customer_id", "amount", "created_at"],
              "properties": {
                "order_id":    {"type": "integer"},
                "customer_id": {"type": "integer"},
                "amount":      {"type": ["number", "null"]},
                "created_at":  {"type": "string", "format": "date-time"}
              }
            }""";

    private static final String SCHEMA_V2 = """
            {
              "$schema": "https://json-schema.org/draft/2020-12/schema",
              "title": "OrderEvent",
              "type": "object",
              "required": ["order_id", "customer_id", "amount", "created_at"],
              "properties": {
                "order_id":    {"type": "integer"},
                "customer_id": {"type": "integer"},
                "amount":      {"type": ["number", "null"]},
                "created_at":  {"type": "string", "format": "date-time"},
                "payment_method": {"type": ["string", "null"], "enum": ["CARD", "SBP", "CASH", null]},
                "device":         {"type": ["string", "null"], "enum": ["MOBILE", "DESKTOP", "KIOSK", null]}
              }
            }""";

    /** Несовместимая v3: amount объявлен строго числом — ломает BACKWARD с v1 (number|null). */
    private static final String SCHEMA_V3_INCOMPATIBLE = """
            {
              "$schema": "https://json-schema.org/draft/2020-12/schema",
              "title": "OrderEvent",
              "type": "object",
              "required": ["order_id", "customer_id", "amount", "created_at"],
              "properties": {
                "order_id":    {"type": "integer"},
                "customer_id": {"type": "integer"},
                "amount":      {"type": "number"},
                "created_at":  {"type": "string", "format": "date-time"}
              }
            }""";

    public void setCompatibilityBackward() {
        String body = "{\"compatibility\": \"BACKWARD\"}";
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/config/orders-events-value"))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .PUT(HttpRequest.BodyPublishers.ofString(body)).build();
        send(req);
    }

    public void registerV1() { register(SCHEMA_V1); }
    public void registerV2() { register(SCHEMA_V2); }

    /** Демонстрация отказа: несовместимая v3 должна получить 409 от Registry. */
    public boolean tryRegisterIncompatibleV3() {
        try {
            register(SCHEMA_V3_INCOMPATIBLE);
            return true;
        } catch (RuntimeException e) {
            System.out.println("[Ожидаемо] Registry отверг несовместимую v3: " + e.getMessage());
            return false;
        }
    }

    private void register(String schema) {
        String body = "{\"schemaType\": \"JSON\", \"schema\": " + jsonEscape(schema) + "}";
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/subjects/orders-events-value/versions"))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        send(req);
    }

    /**
     * Ретраи ТОЛЬКО для 5xx и соединительных ошибок — реестр после старта ещё
     * инициализирует своё Kafka-хранилище (_schemas) и может отвечать 5xx.
     * 4xx — финальный ответ: 409 для несовместимой v3 это ожидаемое поведение
     * демо, ретраить его нельзя (иначе демо зависнет).
     */
    private void send(HttpRequest req) {
        for (int attempt = 1; attempt <= 30; attempt++) {
            try {
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() / 100 == 2) {
                    return;
                }
                if (resp.statusCode() / 100 == 5) {
                    if (attempt % 5 == 0) {
                        System.out.println("[generator] реестр ещё инициализируется ("
                                + resp.statusCode() + "), попытка " + attempt + "/30");
                    }
                    sleep(2000L);
                    continue;
                }
                // 4xx — окончательный ответ (в т.ч. 409 для демо несовместимой v3)
                throw new IllegalStateException("Schema Registry вернул " + resp.statusCode() + ": " + resp.body());
            } catch (IllegalStateException e) {
                throw e;
            } catch (java.io.IOException e) {
                if (attempt % 5 == 0) {
                    System.out.println("[generator] реестр недоступен (соединение), попытка " + attempt + "/30");
                }
                sleep(2000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Поток прерван во время запроса к Schema Registry", e);
            }
        }
        throw new RuntimeException("Schema Registry недоступен после 30 попыток");
    }


    private static String jsonEscape(String s) {
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\t", "\\t") + "\"";
    }

    /** Пауза с гашением прерывания: InterruptedException не прокидывается,
     *  чтобы вызовы sleep не требовали checked-деклараций в вызывающих методах. */
    private static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    /** NONE на время первичной регистрации v1/v2: Confluent считает добавление
     *  свойств в открытую модель (без additionalProperties:false) несовместимым
     *  BACKWARD, а поле registration должно пройти без ограничений. */
    public void setCompatibilityNone() {
        String body = "{\"compatibility\": \"NONE\"}";
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/config/orders-events-value"))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .PUT(HttpRequest.BodyPublishers.ofString(body)).build();
        send(req);
    }

}
