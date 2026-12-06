package com.example.jobs;

import org.apache.spark.sql.SparkSession;

/** Единая инициализация SparkSession с JDBC-каталогом Iceberg и native S3. */
public final class SparkBootstrap {

    private SparkBootstrap() { }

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
                .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
                .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
                .config("spark.sql.catalog.lakehouse.s3.access-key-id", cfg.getS3AccessKey())
                .config("spark.sql.catalog.lakehouse.s3.secret-access-key", cfg.getS3SecretKey())
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate();
    }
}
