package com.example.jobs;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.spark.sql.SparkSession;

/**
 * Обслуживание таблиц Iceberg: компакция мелких parquet (rewrite_data_files),
 * expire_snapshots с retention из конфига и delete_orphan_files.
 * API Iceberg 1.9.2: RewriteDataFiles.Result (раньше RewriteDataFilesActionResult),
 * deleteOrphanFiles() (раньше removeOrphanFiles()),
 * planFiles() возвращает CloseableIterable&lt;FileScanTask&gt;.
 */
public class MaintenanceJob {

    /** Выполняет компакцию, expire_snapshots и delete_orphan_files для raw.orders. */
    public static void main(String[] args) {
        long retentionDays = AppProperties.load().getLong("maintenance.retention-days", null);
        SparkSession spark = SparkBootstrap.newSession(JobsConfig.fromProperties(), "iceberg-maintenance");
        try {
            Catalog catalog = Spark3Util.loadIcebergCatalog(spark, "lakehouse");
            Table orders = catalog.loadTable(TableIdentifier.of("raw", "orders"));

            long filesBefore = countDataFiles(orders);

            RewriteDataFiles.Result result =
                    SparkActions.get(spark).rewriteDataFiles(orders).execute();

            long filesAfter = countDataFiles(orders);
            System.out.println("[maintenance] rewrite_data_files: файлов до=" + filesBefore
                    + ", после=" + filesAfter
                    + (result != null ? ", переписано=" + result.rewrittenDataFilesCount() : ""));

            SparkActions.get(spark).expireSnapshots(orders)
                    .expireOlderThan(System.currentTimeMillis() - retentionDays * 24 * 3600 * 1000)
                    .execute();
            SparkActions.get(spark).deleteOrphanFiles(orders).execute();

            System.out.println("[maintenance] expire_snapshots (" + retentionDays
                    + " дн.) и delete_orphan_files выполнены");
        } catch (Exception e) {
            throw new RuntimeException("Maintenance не выполнен", e);
        } finally {
            spark.stop();
        }
    }

    /** Подсчитывает число файлов данных таблицы через planFiles(). */
    private static long countDataFiles(Table table) {
        long[] count = {0};
        try (CloseableIterable<FileScanTask> files = table.newScan().planFiles()) {
            files.forEach(task -> count[0]++);
        } catch (Exception e) {
            throw new RuntimeException("Не удалось прочитать файлы таблицы", e);
        }
        return count[0];
    }
}
