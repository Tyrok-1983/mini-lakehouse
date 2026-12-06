package com.example.ingest;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Клиент Schema Registry: чтение последней схемы контракта с ретраями. */
public class RegistryClient {

    private final String baseUrl;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public RegistryClient(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    /** GET /subjects/<subject>/versions/latest -> JSON со схемой. Ретраи: 5 попыток, экспоненциальная пауза. */
    /**
     * GET /subjects/<subject>/versions/latest -> JSON со схемой.
     * 404 = субъект ещё не зарегистрирован генератором (гонка старта) — ретраится
     * до 40 попыток с паузами до 10 сек (~6 минут запаса), каждые 5 попыток — лог.
     * Прочие 4xx — окончательная ошибка (это баг конфигурации, ждать бессмысленно).
     * Соединительные ошибки — ретраятся тем же циклом.
     */
    public String fetchLatestSchema(String subject) {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/subjects/" + subject + "/versions/latest"))
                .GET().build();
        for (int attempt = 1; attempt <= 40; attempt++) {
            try {
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200) {
                    if (attempt > 1) {
                        System.out.println("[ingest] схема получена с попытки " + attempt);
                    }
                    return extractSchema(resp.body());
                }
                if (resp.statusCode() == 404) {
                    if (attempt % 5 == 0) {
                        System.out.println("[ingest] контракт ещё не зарегистрирован (404), попытка "
                                + attempt + "/40 — ждём регистрацию генератором");
                    }
                } else {
                    throw new IllegalStateException("Registry вернул " + resp.statusCode() + ": " + resp.body());
                }
            } catch (IllegalStateException e) {
                throw e; // прочие 4xx — финальные
            } catch (Exception e) {
                if (attempt % 5 == 0) {
                    System.out.println("[ingest] Registry недоступен (соединение), попытка " + attempt + "/40: "
                            + e.getMessage());
                }
            }
            sleep(Math.min(500L * attempt, 10_000L));
        }
        throw new RuntimeException("Схема контракта недоступна: за ~6 минут генератор не зарегистрировал контракты");
    }


    static String extractSchema(String body) {
        // Тело Registry: {"subject":..,"version":..,"schema":"<escaped schema>"} — вырезаем значение поля schema
        int idx = body.indexOf("\"schema\"");
        if (idx < 0) throw new IllegalStateException("Поле schema не найдено в ответе Registry");
        int start = body.indexOf('"', idx + 9) + 1;
        StringBuilder sb = new StringBuilder();
        for (int i = start; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '\\') { i++; sb.append(body.charAt(i)); continue; }
            if (c == '"') break;
            if (c == '\n') sb.append('\n');
            else sb.append(c);
        }
        return sb.toString();
    }

    private static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
