package com.example.jobs;

import com.example.jobs.dq.*;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

/**
 * Agg-слой: агрегаты публикуются ТОЛЬКО после прохождения DQ-шлюза.
 * Провал проверки — публикация не выполняется, пайплайн завершается ошибкой
 * (Airflow перезапустит задачу; алерт DQ_FAILED виден в мониторинге).
 * Результаты каждого прогона (включая провалы) пишутся в ops.dq_runs
 * PostgreSQL-каталога — схема создана миграциями Flyway (модуль migrations).
 */
public class AggJob {

    /** Считывает метрики за отчётный период, прогоняет их через DQ-шлюз, записывает аудит и публикует daily_revenue только при полном прохождении проверок. */
    public static void main(String[] args) {
        AppProperties props = AppProperties.load();
        int windowDays = props.getInt("agg.window-days", null);
        JobsConfig cfg = JobsConfig.fromProperties();
        SparkSession spark = SparkBootstrap.newSession(cfg, "agg-daily");
        try {
            // Снимок метрик за отчётный период:
            Row metricsRow = spark.sql("""
                SELECT
                    avg(CASE WHEN order_id IS NULL OR amount IS NULL THEN 1.0 ELSE 0.0 END) AS nullability_ratio,
                    (count(*) - count(distinct order_id)) / CAST(count(*) AS DOUBLE) AS dup_ratio
                FROM lakehouse.clean.orders
                WHERE created_at >= date_sub(current_date(), %d)
                """.formatted(windowDays)).first();
            Object[] metrics = new Object[] { metricsRow.get(0), metricsRow.get(1) };

            long newCount = spark.sql("""
                SELECT count(*) FROM lakehouse.clean.orders
                WHERE created_at >= date_sub(current_date(), %d)
                """.formatted(windowDays)).first().getLong(0);
            long prevCount = spark.sql("""
                SELECT count(*) FROM lakehouse.clean.orders
                WHERE created_at >= date_sub(current_date(), %d)
                  AND created_at <  date_sub(current_date(), %d)
                """.formatted(windowDays * 2, windowDays)).first().getLong(0);

            double volumeJump = prevCount == 0 ? 1.0 : (double) newCount / prevCount;

            DqGateway gateway = new DqGateway(DqChecks.fromProperties());
            DqInput input = DqInput.builder()
                    .nullabilityRatio(metrics[0] == null ? 1.0 : ((Number) metrics[0]).doubleValue())
                    .dupRatio(metrics[1] == null ? 1.0 : ((Number) metrics[1]).doubleValue())
                    .volumeJumpRatio(volumeJump)
                    .build();

            List<DqResult> results = gateway.evaluate(input);
            results.forEach(r -> System.out.println("[dq] " + r.getMessage()));

            // Аудит пишется ДО решения о публикации: провал тоже должен остаться в истории.
            persistDqResults(results, cfg);

            if (!gateway.allPassed(results)) {
                System.out.println("[dq] ПУБЛИКАЦИЯ AGG ЗАБЛОКИРОВАНА: DQ_FAILED");
                throw new IllegalStateException("DQ-шлюз не пропустил публикацию agg");
            }

            spark.sql("""
                INSERT OVERWRITE lakehouse.agg.daily_revenue
                SELECT CAST(created_at AS DATE) AS day,
                       SUM(amount) AS revenue,
                       COUNT(*) AS orders
                FROM lakehouse.clean.orders
                GROUP BY 1
                """);
            System.out.println("[agg] daily_revenue опубликован");
        } finally {
            spark.stop();
        }
    }

    /**
     * Записывает результаты DQ-прогона в ops.dq_runs (PostgreSQL каталога).
     * Ошибка записи не блокирует пайплайн: аудит — наблюдаемость, а не бизнес-путь.
     *
     * @param results результаты всех правил прогона
     * @param cfg     конфигурация с JDBC-параметрами каталога
     */
    private static void persistDqResults(List<DqResult> results, JobsConfig cfg) {
        try (Connection conn = DriverManager.getConnection(cfg.getJdbcUri(), cfg.getJdbcUser(), cfg.getJdbcPassword());
             PreparedStatement stmt = conn.prepareStatement(
                     "INSERT INTO ops.dq_runs (rule_name, actual_value, threshold, passed, message) "
                             + "VALUES (?, ?, ?, ?, ?)")) {
            for (DqResult r : results) {
                stmt.setString(1, r.getRuleName());
                stmt.setBigDecimal(2, BigDecimal.valueOf(r.getActualValue()));
                stmt.setBigDecimal(3, BigDecimal.valueOf(r.getThreshold()));
                stmt.setBoolean(4, r.isPassed());
                stmt.setString(5, r.getMessage());
                stmt.addBatch();
            }
            stmt.executeBatch();
            System.out.println("[dq] аудит прогона записан в ops.dq_runs: " + results.size() + " правил(а)");
        } catch (SQLException e) {
            System.err.println("[dq] не удалось записать аудит в ops.dq_runs: " + e.getMessage());
        }
    }
}
