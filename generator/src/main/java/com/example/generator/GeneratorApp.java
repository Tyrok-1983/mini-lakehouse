package com.example.generator;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * Точка входа генератора: конфигурация из application.properties (с env-переопределением),
 * регистрация контрактов в Schema Registry и публикация событий в Kafka в бесконечном цикле.
 * Каждое N-е событие — некорректное (поочерёдно ломаный JSON и null amount), каждое M-е — контракт v2.
 */
public class GeneratorApp {

    /**
     * Запускает генератор.
     *
     * @param args не используются; вся конфигурация — из properties и окружения
     * @throws Exception при невозможности зарегистрировать контракты или создать producer
     */
    public static void main(String[] args) throws Exception {
        AppProperties props = AppProperties.load();

        EventConfig config = EventConfig.builder()
                .bootstrapServers(props.getString("kafka.bootstrap-servers", "KAFKA_BOOTSTRAP_SERVERS"))
                .schemaRegistryUrl(props.getString("schema.registry.url", "SCHEMA_REGISTRY_URL"))
                .topic(props.getString("kafka.topic", "KAFKA_TOPIC"))
                .intervalMs(props.getLong("generator.interval-ms", "EVENT_INTERVAL_MS"))
                .invalidEvery(props.getInt("generator.invalid-every", "INVALID_EVERY"))
                .v2Every(props.getInt("generator.v2-every", "V2_EVERY"))
                .build();

        SchemaRegistrar registrar = new SchemaRegistrar(props);
        registrar.setCompatibilityNone();
        registrar.registerV1();
        registrar.registerV2();
        registrar.setCompatibilityBackward();

        // Демонстрация контракта: несовместимая v3 отвергается Registry (409).
        // Ранее вызов выполнялся и вне проверки флага — TRY_INCOMPATIBLE=false не работал.
        if (props.getBoolean("generator.try-incompatible", "TRY_INCOMPATIBLE")) {
            registrar.tryRegisterIncompatibleV3();
        }

        Producer<String, String> producer = new KafkaProducer<>(producerProps(config, props));
        EventFactory factory = new EventFactory();

        System.out.println("Генератор запущен: топик=" + config.getTopic()
                + ", интервал=" + config.getIntervalMs() + "ms");

        try {
            int seq = 0;
            while (true) {
                seq++;
                String value = isInvalidSeq(seq, config.getInvalidEvery())
                        ? invalidValue(factory, seq, config.getInvalidEvery())
                        : factory.next(seq, config.getV2Every());
                producer.send(new ProducerRecord<>(config.getTopic(), String.valueOf(seq), value),
                        (md, ex) -> {
                            if (ex != null) System.err.println("Ошибка отправки: " + ex.getMessage());
                        });
                Thread.sleep(config.getIntervalMs());
            }
        } finally {
            // Флешим и закрываем: без этого хвост неотправленных событий теряется при остановке.
            producer.flush();
            producer.close();
        }
    }

    /**
     * Определяет, должно ли событие с номером seq быть некорректным.
     *
     * @param seq          номер события, начиная с 1
     * @param invalidEvery период некорректных событий (0 = не генерировать)
     * @return true для каждого invalidEvery-го события
     */
    static boolean isInvalidSeq(int seq, int invalidEvery) {
        return invalidEvery > 0 && seq % invalidEvery == 0;
    }

    /**
     * Выбирает тип некорректного события: каждое второе в серии — null amount
     * (валидный JSON, нарушающий бизнес-правила), остальные — ломаный JSON.
     */
    static String invalidValue(EventFactory factory, int seq, int invalidEvery) {
        System.out.println("[INVALID] seq=" + seq);
        return seq % (invalidEvery * 2) == 0 ? factory.nextNullAmount() : factory.nextInvalid();
    }

    /** Настройки producer'а: гарантия доставки all, идемпотентность, String-сериализаторы. */
    private static Properties producerProps(EventConfig config, AppProperties props) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, props.getString("producer.acks", null));
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, props.getBoolean("producer.enable-idempotence", null));
        return p;
    }
}
