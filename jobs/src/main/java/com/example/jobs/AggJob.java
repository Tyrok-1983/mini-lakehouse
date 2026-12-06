package com.example.jobs;

import com.example.jobs.dq.*;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.List;

/**
 * Agg-слой: агрегаты публикуются ТОЛЬКО после прохождения DQ-шлюза.
 * Провал проверки -> публикация не выполняется, пайплайн завершается ошибкой
 * (Airflow перезапустит задачу; алерт DQ_FAILED виден в мониторинге).
 */
public class AggJob {

    public static void main(String[] args) {
        SparkSession spark = SparkBootstrap.newSession(JobsConfig.fromEnv(), "agg-daily");
        try {
            // Снимок метрик за интервал (последние сутки):
            Row metricsRow = spark.sql("""
                SELECT
                    avg(CASE WHEN order_id IS NULL OR amount IS NULL THEN 1.0 ELSE 0.0 END) AS nullability_ratio,
                    (count(*) - count(distinct order_id)) / CAST(count(*) AS DOUBLE) AS dup_ratio
                FROM lakehouse.clean.orders
                WHERE created_at >= date_sub(current_date(), 1)
                """).first();
            Object[] metrics = new Object[] { metricsRow.get(0), metricsRow.get(1) };

            long newCount = spark.sql("""
                SELECT count(*) FROM lakehouse.clean.orders
                WHERE created_at >= date_sub(current_date(), 1)
                """).first().getLong(0);
            long prevCount = spark.sql("""
                SELECT count(*) FROM lakehouse.clean.orders
                WHERE created_at >= date_sub(current_date(), 2)
                  AND created_at <  date_sub(current_date(), 1)
                """).first().getLong(0);

            double volumeJump = prevCount == 0 ? 1.0 : (double) newCount / prevCount;

            DqGateway gateway = new DqGateway(DqChecks.fromEnv());
            DqInput input = DqInput.builder()
                    .nullabilityRatio(metrics[0] == null ? 1.0 : ((Number) metrics[0]).doubleValue())
                    .dupRatio(metrics[1] == null ? 1.0 : ((Number) metrics[1]).doubleValue())
                    .volumeJumpRatio(volumeJump)
                    .build();

            List<DqResult> results = gateway.evaluate(input);
            results.forEach(r -> System.out.println("[dq] " + r.getMessage()));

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
}
