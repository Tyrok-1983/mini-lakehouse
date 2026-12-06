package com.example.jobs;

import lombok.Value;

/** Конфигурация jobs из env. */
@Value
public class JobsConfig {
    String jdbcUri;
    String jdbcUser;
    String jdbcPassword;
    String warehouse;
    String s3Endpoint;
    String s3AccessKey;
    String s3SecretKey;
    String master;
    String pushgatewayUrl;

    public static JobsConfig fromEnv() {
        return new JobsConfig(
                env("ICEBERG_JDBC_URI", "jdbc:postgresql://catalog-db:5432/iceberg"),
                env("ICEBERG_JDBC_USER", "trino"),
                env("ICEBERG_JDBC_PASSWORD", "trino"),
                env("ICEBERG_WAREHOUSE", "s3://lakehouse/warehouse"),
                env("S3_ENDPOINT", "http://minio:9000"),
                env("S3_ACCESS_KEY", "minioadmin"),
                env("S3_SECRET_KEY", "minioadmin"),
                env("SPARK_MASTER", "local[*]"),
                env("PUSHGATEWAY_URL", "http://pushgateway:9091"));
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v;
    }
}
