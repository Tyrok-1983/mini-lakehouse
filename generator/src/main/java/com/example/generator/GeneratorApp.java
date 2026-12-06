package com.example.generator;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Properties;

public class GeneratorApp {

    public static void main(String[] args) throws Exception {
        EventConfig config = EventConfig.builder()
                .bootstrapServers(env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
                .schemaRegistryUrl(env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"))
                .topic(env("KAFKA_TOPIC", "orders.events"))
                .intervalMs(Long.parseLong(env("EVENT_INTERVAL_MS", "1000")))
                .invalidEvery(Integer.parseInt(env("INVALID_EVERY", "20")))
                .v2Every(Integer.parseInt(env("V2_EVERY", "50")))
                .build();

        SchemaRegistrar registrar = new SchemaRegistrar(config.getSchemaRegistryUrl());
        registrar.setCompatibilityNone();
        registrar.registerV1();
        registrar.registerV2();
        registrar.setCompatibilityBackward();
        registrar.tryRegisterIncompatibleV3();


        // Демонстрация контракта: несовместимая v3 отвергается Registry (409).
        if (Boolean.parseBoolean(env("TRY_INCOMPATIBLE", "true"))) {
            registrar.tryRegisterIncompatibleV3();
        }

        Producer<String, String> producer = new KafkaProducer<>(producerProps(config));
        EventFactory factory = new EventFactory();

        System.out.println("Генератор запущен: топик=" + config.getTopic()
                + ", интервал=" + config.getIntervalMs() + "ms");

        int seq = 0;
        while (true) {
            seq++;
            String value;
            if (config.getInvalidEvery() > 0 && seq % config.getInvalidEvery() == 0) {
                value = (seq % (config.getInvalidEvery() * 2) == 0)
                        ? factory.nextNullAmount() : factory.nextInvalid();
                System.out.println("[INVALID] seq=" + seq);
            } else {
                value = factory.next(seq, config.getV2Every());
            }
            producer.send(new ProducerRecord<>(config.getTopic(), String.valueOf(seq), value),
                    (md, ex) -> {
                        if (ex != null) System.err.println("Ошибка отправки: " + ex.getMessage());
                    });
            Thread.sleep(config.getIntervalMs());
        }
    }

    private static Properties producerProps(EventConfig config) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        return p;
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v;
    }
}
