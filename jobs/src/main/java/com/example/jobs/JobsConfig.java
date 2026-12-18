package com.example.jobs;

import lombok.Value;

/**
 * Конфигурация джобов: значения только из application.properties и env,
 * литералов в коде нет. Собирается в {@link #fromProperties()}.
 */
@Value
public class JobsConfig {
    /** URI JDBC-каталога Iceberg. */
    String jdbcUri;
    /** Пользователь каталога. */
    String jdbcUser;
    /** Пароль каталога. */
    String jdbcPassword;
    /** Корень warehouse (S3-путь). */
    String warehouse;
    /** Эндпоинт S3-совместимого хранилища. */
    String s3Endpoint;
    /** Регион S3-клиента. */
    String s3Region;
    /** Path-style доступ (обязателен для MinIO). */
    boolean s3PathStyle;
    /** Access key хранилища. */
    String s3AccessKey;
    /** Secret key хранилища. */
    String s3SecretKey;
    /** Spark master (local[*] в демо). */
    String master;
    /** URL Pushgateway. */
    String pushgatewayUrl;
    /** Таймзона сессии Spark. */
    String sparkTimezone;

    /** Собирает конфигурацию из application.properties с env-переопределением. */
    public static JobsConfig fromProperties() {
        AppProperties p = AppProperties.load();
        return new JobsConfig(
                p.getString("iceberg.jdbc.uri", "ICEBERG_JDBC_URI"),
                p.getString("iceberg.jdbc.user", "ICEBERG_JDBC_USER"),
                p.getString("iceberg.jdbc.password", "ICEBERG_JDBC_PASSWORD"),
                p.getString("iceberg.warehouse", "ICEBERG_WAREHOUSE"),
                p.getString("s3.endpoint", "S3_ENDPOINT"),
                p.getString("s3.region", "S3_REGION"),
                p.getBoolean("s3.path-style", "S3_PATH_STYLE"),
                p.getString("s3.access-key", "S3_ACCESS_KEY"),
                p.getString("s3.secret-key", "S3_SECRET_KEY"),
                p.getString("spark.master", "SPARK_MASTER"),
                p.getString("pushgateway.url", "PUSHGATEWAY_URL"),
                p.getString("spark.timezone", null));
    }
}
