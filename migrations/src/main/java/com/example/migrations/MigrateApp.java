package com.example.migrations;

import org.flywaydb.core.Flyway;

/**
 * Точка входа прогонщика миграций Flyway.
 * Управляет ТОЛЬКО схемой ops: схема public — метаданные JDBC-каталога Iceberg,
 * её Flyway не касается. История живёт в ops.flyway_schema_history: повторный
 * запуск идемпотентен, восстановление каталога из бэкапа возвращает и историю.
 * cleanDisabled(true) — защита от случайного разрушения схемы.
 */
public class MigrateApp {

    /**
     * Прогоняет миграции до актуального состояния.
     *
     * @param args не используются; вся конфигурация — из properties и окружения
     */
    public static void main(String[] args) {
        AppProperties props = AppProperties.load();

        Flyway.configure()
                .dataSource(props.getString("db.jdbc.uri", "DB_JDBC_URI"),
                        props.getString("db.user", "DB_USER"),
                        props.getString("db.password", "DB_PASSWORD"))
                .schemas(props.getString("flyway.schemas", null))
                .table(props.getString("flyway.history-table", null))
                .connectRetries(props.getInt("flyway.connect-retries", null))
                .cleanDisabled(true)
                .load()
                .migrate();

        System.out.println("[migrations] схема актуальна");
    }
}
