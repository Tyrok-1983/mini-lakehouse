package com.example.generator;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Фабрика событий. Контракт v1: order_id, customer_id, amount, created_at.
 * Контракт v2 (BACKWARD): плюс payment_method и device — эволюция схемы в одном сценарии.
 */
public class EventFactory {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final AtomicLong orderIdSeq = new AtomicLong(1);
    private final long startTs = System.currentTimeMillis();

    /**
     * Валидное событие v1; каждое M-е — событие v2 (с новыми полями).
     *
     * @param seq     номер события во внешнем счётчике
     * @param v2Every период событий v2; 0 — всегда v1
     * @return событие в JSON
     */
    public String next(int seq, int v2Every) {
        long orderId = orderIdSeq.getAndIncrement();
        Map<String, Object> event = base(orderId);
        if (v2Every > 0 && seq % v2Every == 0) {
            event.put("payment_method", pick("CARD", "SBP", "CASH"));
            event.put("device", pick("MOBILE", "DESKTOP", "KIOSK"));
        }
        return toJson(event);
    }

    /** Некорректное событие: ломаный JSON без закрывающей скобки — уходит в invalid-маршрут ингеста. */
    public String nextInvalid() {
        long orderId = orderIdSeq.get();
        return "{\"order_id\":" + orderId + ",\"customer_id\":\"not-a-number\",\"amount\":\"12,5\"";
    }

    /** Валидный JSON с amount = null: нарушает nullability бизнес-правил, но не синтаксис JSON. */
    public String nextNullAmount() {
        Map<String, Object> event = base(orderIdSeq.getAndIncrement());
        event.put("amount", null);
        return toJson(event);
    }

    /** Собирает базовые поля события v1 со случайными значениями. */
    private Map<String, Object> base(long orderId) {
        long ts = startTs + Math.abs(System.nanoTime() % 1_000_000);
        return new HashMap<>(Map.of(
                "order_id", orderId,
                "customer_id", ThreadLocalRandom.current().nextLong(100, 500),
                "amount", Math.round(ThreadLocalRandom.current().nextDouble(10, 5000) * 100) / 100.0,
                "created_at", Instant.ofEpochMilli(ts).toString()
        ));
    }

    /** Случайно выбирает один из переданных вариантов. */
    private static String pick(String... options) {
        return options[ThreadLocalRandom.current().nextInt(options.length)];
    }

    /** Сериализует событие в JSON; ошибка — баг, а не потоковое событие. */
    private static String toJson(Map<String, Object> event) {
        try {
            return MAPPER.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Не удалось сериализовать событие", e);
        }
    }
}
