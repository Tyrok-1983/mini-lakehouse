package com.example.ingest;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.StructType;

import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.spark.sql.functions.*;

/**
 * Spark Structured Streaming: Kafka -> Iceberg raw.
 * exactly-once: чекпойнты на персистентном volume; дубль в raw после рестарта
 * разгребается MERGE на clean-слое (см. jobs.CleanJob).
 * Невалидные события маршрутизируются в raw.orders_invalid — пайплайн не останавливается.
 */
public class KafkaToIceberg {

    /** Кумулятивные итоги по валидным и некорректным событиям с запуска ингеста. */
    private static final AtomicLong VALID_TOTAL = new AtomicLong();
    private static final AtomicLong INVALID_TOTAL = new AtomicLong();

    /**
     * Запускает ингест.
     *
     * @param args не используются; вся конфигурация — из properties и окружения
     * @throws Exception при ошибке старта стриминга или ожидании топика
     */
    public static void main(String[] args) throws Exception {
        AppProperties props = AppProperties.load();

        String catalog = props.getString("iceberg.catalog-name", null);
        String bootstrap = props.getString("kafka.bootstrap-servers", "KAFKA_BOOTSTRAP_SERVERS");
        String topic = props.getString("kafka.topic", "KAFKA_TOPIC");
        String subject = props.getString("schema.registry.subject", null);
        String checkpointDir = props.getString("ingest.checkpoint-dir", "CHECKPOINT_DIR");
        PushMetricsClient pushClient = new PushMetricsClient(props);

        SparkSession spark = SparkSession.builder()
                .master(props.getString("spark.master", "SPARK_MASTER"))
                .appName("kafka-to-iceberg-ingest")
                .config("spark.sql.catalog." + catalog, "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog." + catalog + ".type", "jdbc")
                .config("spark.sql.catalog." + catalog + ".uri", props.getString("iceberg.jdbc.uri", "ICEBERG_JDBC_URI"))
                .config("spark.sql.catalog." + catalog + ".warehouse",
                        props.getString("iceberg.warehouse", "ICEBERG_WAREHOUSE"))
                .config("spark.sql.catalog." + catalog + ".io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
                .config("spark.sql.catalog." + catalog + ".jdbc.driver", "org.postgresql.Driver")
                .config("spark.sql.catalog." + catalog + ".jdbc.user", props.getString("iceberg.jdbc.user", "ICEBERG_JDBC_USER"))
                .config("spark.sql.catalog." + catalog + ".jdbc.password",
                        props.getString("iceberg.jdbc.password", "ICEBERG_JDBC_PASSWORD"))
                .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog." + catalog + ".s3.endpoint", props.getString("s3.endpoint", "S3_ENDPOINT"))
                .config("spark.sql.catalog." + catalog + ".client.region", props.getString("s3.region", "S3_REGION"))
                .config("spark.sql.catalog." + catalog + ".s3.path-style-access", props.getString("s3.path-style", "S3_PATH_STYLE"))
                .config("spark.sql.catalog." + catalog + ".s3.access-key-id", props.getString("s3.access-key", "S3_ACCESS_KEY"))
                .config("spark.sql.catalog." + catalog + ".s3.secret-access-key", props.getString("s3.secret-key", "S3_SECRET_KEY"))
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        // Контракт читаем из Registry (логируется для мониторинга); DDL парсинга
        // фиксирован ниже — поля v2 допускают null (совместимо с v1).
        RegistryClient registry = new RegistryClient(props);
        String contract = registry.fetchLatestSchema(subject);
        System.out.println("[ingest] контракт из Registry: "
                + contract.substring(0, Math.min(120, contract.length())) + "...");

        // Топик создаёт генератор своим producer'ом — ждём его появления,
        // иначе Spark-источник падает на UnknownTopicOrPartitionException.
        waitForTopic(bootstrap, topic,
                props.getInt("ingest.topic-wait.max-attempts", null),
                props.getLong("ingest.topic-wait.pause-ms", null));

        Dataset<Row> stream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrap)
                .option("subscribe", topic)
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "true")
                .load();

        Dataset<Row> parsed = stream.select(
                col("key").as("kafka_key"),
                col("value").cast("string").as("raw_value"),
                col("timestamp").as("kafka_ts"));

        Dataset<Row> validated = parsed
                .withColumn("parsed", from_json(col("raw_value"), StructType.fromDDL(jsonSchemaDdl())))
                .withColumn("is_valid",
                        col("parsed").isNotNull()
                                .and(col("parsed.order_id").isNotNull())
                                .and(col("parsed.amount").isNotNull()));

        StreamingQuery query = validated.writeStream()
                .foreachBatch((Dataset<Row> batch, Long id) ->
                        processBatch(batch, catalog, pushClient))
                .option("checkpointLocation", checkpointDir)
                .trigger(Trigger.ProcessingTime(props.getString("ingest.trigger-interval", null)))
                .start();

        try {
            query.awaitTermination();
        } catch (Exception e) {
            throw new IllegalStateException("Ингест завершился с ошибкой (см. cause)", e);
        }
    }

    /**
     * Обрабатывает один микробатч: валидные — в raw.orders, некорректные — в
     * raw.orders_invalid, пуш кумулятивных метрик. Счётчики считаются одним agg
     * по батчу — JSON не перепарсивается вторым действием.
     *
     * @param batch      микробатч с колонками raw_value/is_valid/parsed
     * @param catalog    имя Iceberg-каталога
     * @param pushClient клиент пуша метрик
     */
    private static void processBatch(Dataset<Row> batch, String catalog, PushMetricsClient pushClient) {
        Row counts = batch.agg(
                count(when(col("is_valid"), 1)).alias("valid_cnt"),
                count(when(not(col("is_valid")), 1)).alias("invalid_cnt")).first();
        long validInBatch = counts.getLong(0);
        long invalidInBatch = counts.getLong(1);

        if (validInBatch > 0) {
            batch.where(col("is_valid"))
                    .select(
                            col("parsed.order_id").as("order_id"),
                            col("parsed.customer_id").as("customer_id"),
                            col("parsed.amount").as("amount"),
                            col("parsed.payment_method").as("payment_method"),
                            col("parsed.device").as("device"),
                            to_timestamp(col("parsed.created_at")).as("created_at"),
                            current_timestamp().as("ingest_ts"),
                            col("kafka_key").as("source_key"))
                    .write().format("iceberg").mode("append").saveAsTable(catalog + ".raw.orders");
            VALID_TOTAL.addAndGet(validInBatch);
        }
        if (invalidInBatch > 0) {
            batch.where(not(col("is_valid")))
                    .select(
                            col("raw_value").as("raw_value"),
                            lit("SCHEMA_VIOLATION").as("reason"),
                            current_timestamp().as("ingest_ts"))
                    .write().format("iceberg").mode("append").saveAsTable(catalog + ".raw.orders_invalid");
            INVALID_TOTAL.addAndGet(invalidInBatch);
        }
        pushClient.pushTotals(VALID_TOTAL.get(), INVALID_TOTAL.get());
    }

    /**
     * DDL парсинга: поля v2 допускают null — совместимо с отсутствующими в событиях v1.
     * В коде сознательно: это маппинг контракта в типы Spark, не tunable-конфиг.
     *
     * @return DDL-строка схемы события
     */
    static String jsonSchemaDdl() {
        return "order_id BIGINT, customer_id BIGINT, amount DECIMAL(12,2), created_at STRING, "
                + "payment_method STRING, device STRING";
    }

    /**
     * Ждёт появления топика у брокера: до maxAttempts попыток с паузой pauseMs.
     *
     * @param bootstrap   адреса брокеров Kafka
     * @param topic       имя топика
     * @param maxAttempts предельное число попыток
     * @param pauseMs     пауза между попытками, мс
     */
    private static void waitForTopic(String bootstrap, String topic, int maxAttempts, long pauseMs) {
        try (AdminClient admin = AdminClient.create(
                java.util.Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                try {
                    if (admin.describeTopics(Set.of(topic)).all().get().containsKey(topic)) {
                        System.out.println("[ingest] топик " + topic + " готов");
                        return;
                    }
                } catch (Exception e) {
                    if (attempt % 10 == 0) {
                        System.out.println("[ingest] топика " + topic + " ещё нет (попытка " + attempt + "/"
                                + maxAttempts + "): " + e.getMessage());
                    }
                }
                sleep(pauseMs);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Не удалось дождаться топика " + topic, e);
        }
        throw new IllegalStateException("Топик " + topic + " не появился за отведённое время");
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
