package com.example.jobs;

import org.apache.spark.sql.SparkSession;

/**
 * Clean-слой: MERGE INTO по идемпотентному ключу order_id.
 * Дубль в raw (после рестарта ингеста) не порождает дубль в clean.
 * Дублируемая строка из raw с меньшим ingest_ts не перезатирает более свежую.
 */
public class CleanJob {

    /** Выполняет MERGE raw.orders → clean.orders по order_id и логирует итоговый размер clean-слоя. */
    public static void main(String[] args) {
        SparkSession spark = SparkBootstrap.newSession(JobsConfig.fromProperties(), "clean-orders");
        try {
            spark.sql("""
                MERGE INTO lakehouse.clean.orders AS t
                USING (
                    SELECT order_id, customer_id, amount, payment_method, device, created_at, ingest_ts
                    FROM (
                        SELECT order_id, customer_id, amount, payment_method, device, created_at, ingest_ts,
                               row_number() OVER (PARTITION BY order_id ORDER BY ingest_ts DESC) AS rn
                        FROM lakehouse.raw.orders
                    ) ranked
                    WHERE rn = 1
                ) AS s
                ON t.order_id = s.order_id
                WHEN MATCHED AND s.ingest_ts > t.ingest_ts THEN
                    UPDATE SET t.customer_id = s.customer_id,
                               t.amount = s.amount,
                               t.payment_method = s.payment_method,
                               t.device = s.device,
                               t.created_at = s.created_at,
                               t.ingest_ts = s.ingest_ts
                WHEN NOT MATCHED THEN
                    INSERT (order_id, customer_id, amount, payment_method, device, created_at, ingest_ts)
                    VALUES (s.order_id, s.customer_id, s.amount, s.payment_method, s.device, s.created_at, s.ingest_ts)
                """);

            long merged = spark.sql("SELECT count(*) FROM lakehouse.clean.orders").first().getLong(0);
            System.out.println("[clean] строк в clean.orders: " + merged);
        } finally {
            spark.stop();
        }
    }
}
