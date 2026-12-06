package com.example.generator;

import lombok.Builder;
import lombok.Value;

/** Конфигурация генератора (только env — без программных дефолтов в коде пайплайна). */
@Value
@Builder
public class EventConfig {
    String bootstrapServers;
    String schemaRegistryUrl;
    String topic;
    long intervalMs;
    int invalidEvery;   // каждое N-е событие — некорректное
    int v2Every;        // каждое M-е событие после прогрева — контракт v2
}
