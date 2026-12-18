package com.example.jobs;

import org.apache.spark.sql.SparkSession;

/** Идемпотентное создание слоёв raw/clean/agg и invalid-таблицы. */
public class CreateTables {

    /** Создаёт схемы и таблицы, если их ещё нет; повторный запуск безопасен. */
    public static void main(String[] args) {
        SparkSession spark = SparkBootstrap.newSession(JobsConfig.fromProperties(), "create-tables");
        try {
            spark.sql("CREATE SCHEMA IF NOT EXISTS lakehouse.raw");
            spark.sql("CREATE SCHEMA IF NOT EXISTS lakehouse.clean");
            spark.sql("CREATE SCHEMA IF NOT EXISTS lakehouse.agg");

            spark.sql("""
                CREATE TABLE IF NOT EXISTS lakehouse.raw.orders (
                    order_id       BIGINT,
                    customer_id    BIGINT,
                    amount         DECIMAL(12,2),
                    payment_method STRING,
                    device         STRING,
                    created_at     TIMESTAMP,
                    ingest_ts      TIMESTAMP,
                    source_key     STRING
                )
                PARTITIONED BY (DAY(created_at))
                COMMENT 'Сырой поток: скрытое партиционирование по дате'
                """);

            spark.sql("""
                CREATE TABLE IF NOT EXISTS lakehouse.raw.orders_invalid (
                    raw_value  STRING,
                    reason     STRING,
                    ingest_ts  TIMESTAMP
                )
                PARTITIONED BY (DAY(ingest_ts))
                COMMENT 'Некорректные события: пайплайн не останавливается'
                """);

            spark.sql("""
                CREATE TABLE IF NOT EXISTS lakehouse.clean.orders (
                    order_id       BIGINT,
                    customer_id    BIGINT,
                    amount         DECIMAL(12,2),
                    payment_method STRING,
                    device         STRING,
                    created_at     TIMESTAMP,
                    ingest_ts      TIMESTAMP
                )
                PARTITIONED BY (DAY(created_at))
                COMMENT 'Очищенный слой: MERGE по order_id (идемпотентно)'
                """);

            spark.sql("""
                CREATE TABLE IF NOT EXISTS lakehouse.agg.daily_revenue (
                    day     DATE,
                    revenue DECIMAL(16,2),
                    orders  BIGINT
                )
                PARTITIONED BY (DAY(day))
                COMMENT 'Агрегаты для аналитиков: публикация только после DQ-шлюза'
                """);

            System.out.println("Таблицы созданы/подтверждены (идемпотентно).");
        } finally {
            spark.stop();
        }
    }
}
