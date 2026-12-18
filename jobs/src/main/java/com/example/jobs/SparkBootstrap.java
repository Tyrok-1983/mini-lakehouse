package com.example.jobs;

import org.apache.spark.sql.SparkSession;

/**
 * Единая инициализация SparkSession с JDBC-каталогом Iceberg и native S3.
 * Все значения — из {@link JobsConfig} (properties + env), литералов в коде нет.
 */
public final class SparkBootstrap {

    private SparkBootstrap() { }

    /**
     * Создаёт или возвращает сессию с настроенным каталогом lakehouse.
     *
     * @param cfg     конфигурация джобов
     * @param appName имя приложения (видно в UI Spark)
     * @return готовая SparkSession
     */
    public static SparkSession newSession(JobsConfig cfg, String appName) {
        return SparkSession.builder()
                .master(cfg.getMaster())
                .appName(appName)
                .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.lakehouse.type", "jdbc")
                .config("spark.sql.catalog.lakehouse.uri", cfg.getJdbcUri())
                .config("spark.sql.catalog.lakehouse.warehouse", cfg.getWarehouse())
                .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
                .config("spark.sql.catalog.lakehouse.jdbc.driver", "org.postgresql.Driver")
                .config("spark.sql.catalog.lakehouse.jdbc.user", cfg.getJdbcUser())
                .config("spark.sql.catalog.lakehouse.jdbc.password", cfg.getJdbcPassword())
                .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog.lakehouse.s3.endpoint", cfg.getS3Endpoint())
                .config("spark.sql.catalog.lakehouse.client.region", cfg.getS3Region())
                .config("spark.sql.catalog.lakehouse.s3.path-style-access", String.valueOf(cfg.isS3PathStyle()))
                .config("spark.sql.catalog.lakehouse.s3.access-key-id", cfg.getS3AccessKey())
                .config("spark.sql.catalog.lakehouse.s3.secret-access-key", cfg.getS3SecretKey())
                .config("spark.sql.session.timeZone", cfg.getSparkTimezone())
                .getOrCreate();
    }
}
