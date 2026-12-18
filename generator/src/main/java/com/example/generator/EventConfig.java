package com.example.generator;

import lombok.Builder;
import lombok.Value;

/**
 * Конфигурация генератора. Значения только из application.properties и env —
 * литералов в коде нет. Заполняется в {@link GeneratorApp#main}.
 */
@Value
@Builder
public class EventConfig {
    /** Адреса bootstrap-брокеров Kafka. */
    String bootstrapServers;
    /** URL Schema Registry для регистрации контрактов. */
    String schemaRegistryUrl;
    /** Имя топика событий. */
    String topic;
    /** Пауза между событиями, мс. */
    long intervalMs;
    /** Каждое N-е событие — некорректное; 0 — некорректных нет. */
    int invalidEvery;
    /** Каждое M-е событие — контракт v2; 0 — только v1. */
    int v2Every;
}
