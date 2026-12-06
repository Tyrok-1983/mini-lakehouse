-- Этап 1, часть 2: второй пакет, time travel по литеральному snapshot_id,
-- список снапшотов, аналитика по дням.
INSERT INTO iceberg.demo.orders VALUES
  (4, 103, 340.00, TIMESTAMP '2026-12-06 14:20:00'),
  (5, 104,  75.30, TIMESTAMP '2026-12-06 16:45:00');

SELECT count(*) AS rows_v1
FROM iceberg.demo.orders
FOR VERSION AS OF __FIRST_SNAPSHOT_ID__;

SELECT committed_at, snapshot_id, operation, summary['total-records'] AS total_records
FROM iceberg.demo."orders$snapshots"
ORDER BY committed_at ASC;

SELECT CAST(created_at AS DATE) AS day, SUM(amount) AS revenue, COUNT(*) AS orders
FROM iceberg.demo.orders
GROUP BY 1
ORDER BY 1;
