package com.example.ingest;


import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import java.util.Set;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.StructType;

import java.util.concurrent.atomic.AtomicLong;

import static org.apache.spark.sql.functions.*;

/**
 * Spark Structured Streaming: Kafka -> Iceberg raw.
 * exactly-once: чекпойнты на персистентном volume; дубль в raw после рестарта
 * разгребается MERGE на clean-слое (см. jobs.CleanJob).
 * Невалидные события маршрутизируются в raw.orders_invalid — пайплайн не останавливается.
 */
public class KafkaToIceberg {

    private static final String CATALOG = "lakehouse";

    public static void main(String[] args) throws Exception {
        String master = env("SPARK_MASTER", "local[*]");
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        String topic = env("KAFKA_TOPIC", "orders.events");
        String registryUrl = env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081");
        String checkpointDir = env("CHECKPOINT_DIR", "/opt/spark/checkpoints/orders");
        String jdbcUri = env("ICEBERG_JDBC_URI", "jdbc:postgresql://catalog-db:5432/iceberg");
        String warehouse = env("ICEBERG_WAREHOUSE", "s3://lakehouse/warehouse");
        String s3Endpoint = env("S3_ENDPOINT", "http://minio:9000");
        String pushgatewayUrl = env("PUSHGATEWAY_URL", "http://pushgateway:9091");

        SparkSession spark = SparkSession.builder()
                .master(master)
                .appName("kafka-to-iceberg-ingest")
                .config("spark.sql.catalog." + CATALOG, "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog." + CATALOG + ".type", "jdbc")
                .config("spark.sql.catalog." + CATALOG + ".uri", jdbcUri)
                .config("spark.sql.catalog." + CATALOG + ".warehouse", warehouse)
                .config("spark.sql.catalog." + CATALOG + ".io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
                .config("spark.sql.catalog." + CATALOG + ".jdbc.driver", "org.postgresql.Driver")
                .config("spark.sql.catalog." + CATALOG + ".jdbc.user", env("ICEBERG_JDBC_USER", "trino"))
                .config("spark.sql.catalog." + CATALOG + ".jdbc.password", env("ICEBERG_JDBC_PASSWORD", "trino"))
                .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog." + CATALOG + ".s3.endpoint", s3Endpoint)
                .config("spark.sql.catalog." + CATALOG + ".client.region", env("S3_REGION", "us-east-1"))
                .config("spark.sql.catalog." + CATALOG + ".s3.path-style-access", env("S3_PATH_STYLE", "true"))
                .config("spark.sql.catalog." + CATALOG + ".s3.access-key-id", env("S3_ACCESS_KEY", "minioadmin"))
                .config("spark.sql.catalog." + CATALOG + ".s3.secret-access-key", env("S3_SECRET_KEY", "minioadmin"))
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        // Контракт читаем из Registry (логируется версия/поля для мониторинга);
        // DDL парсинга фиксирован ниже — поля v2 допускают null (совместимо с v1).
        RegistryClient registry = new RegistryClient(registryUrl);
        String contract = registry.fetchLatestSchema("orders-events-value");
        System.out.println("[ingest] контракт из Registry: " + contract.substring(0, Math.min(120, contract.length())) + "...");

        // Топик создаёт генератор своим producer'ом — ждём его появления,
        // иначе Spark-источник падает на UnknownTopicOrPartitionException.
        waitForTopic(bootstrap, topic);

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

        AtomicLong batchId = new AtomicLong(0);
        long[] counters = new long[2];

        StreamingQuery query = validated.writeStream()
                .foreachBatch((Dataset<Row> batch, Long id) -> {
                    batchId.set(id);
                    counters[0] = 0;
                    counters[1] = 0;

                    Dataset<Row> valid = batch.where(col("is_valid"))
                            .select(
                                    col("parsed.order_id").as("order_id"),
                                    col("parsed.customer_id").as("customer_id"),
                                    col("parsed.amount").as("amount"),
                                    col("parsed.payment_method").as("payment_method"),
                                    col("parsed.device").as("device"),
                                    to_timestamp(col("parsed.created_at")).as("created_at"),
                                    current_timestamp().as("ingest_ts"),
                                    col("kafka_key").as("source_key"));

                    Dataset<Row> invalid = batch.where(not(col("is_valid")))
                            .select(
                                    col("raw_value").as("raw_value"),
                                    lit("SCHEMA_VIOLATION").as("reason"),
                                    current_timestamp().as("ingest_ts"));

                    if (!valid.isEmpty()) {
                        valid.write().format("iceberg").mode("append").saveAsTable(CATALOG + ".raw.orders");
                        counters[0] = valid.count();
                    }
                    if (!invalid.isEmpty()) {
                        invalid.write().format("iceberg").mode("append").saveAsTable(CATALOG + ".raw.orders_invalid");
                        counters[1] = invalid.count();
                    }
                    new PushMetricsClient(pushgatewayUrl).pushBatchMetrics(counters[0], counters[1], batchId.get());
                })
                .option("checkpointLocation", checkpointDir)
                .trigger(Trigger.ProcessingTime("10 seconds"))
                .outputMode("append")
                .start();

                try {
                    query.awaitTermination();
                } catch (Exception e) {
                    throw new IllegalStateException("Ингест завершился с ошибкой (см. cause)", e);
                }
    }

    /** DDL парсинга: голый список полей (формат StructType.fromDDL);
     *  поля v2 допускают null — совместимо с отсутствующими в событиях v1. */
    static String jsonSchemaDdl() {
        return "order_id BIGINT, customer_id BIGINT, amount DECIMAL(12,2), created_at STRING, "
                + "payment_method STRING, device STRING";
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v;
    }

    /** Ждёт появления топика у брокера: до 60 попыток с паузой 5 сек (запас 5 минут). */
    private static void waitForTopic(String bootstrap, String topic) {
        try (AdminClient admin = AdminClient.create(
                java.util.Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            for (int attempt = 1; attempt <= 60; attempt++) {
                try {
                    if (admin.describeTopics(Set.of(topic)).all().get().containsKey(topic)) {
                        System.out.println("[ingest] топик " + topic + " готов");
                        return;
                    }
                } catch (Exception e) {
                    if (attempt % 10 == 0) {
                        System.out.println("[ingest] топика " + topic + " ещё нет (попытка " + attempt + "/60): "
                                + e.getMessage());
                    }
                }
                sleep(5000L);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Не удалось дождаться топика " + topic, e);
        }
        throw new IllegalStateException("Топик " + topic + " не появился за 5 минут");
    }

    private static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
