-- Этап 1, часть 1: схема, таблица со скрытым партиционированием,
-- первый пакет вставок, захват snapshot_id (его подставит stage1_demo.sh).
CREATE SCHEMA IF NOT EXISTS iceberg.demo;

DROP TABLE IF EXISTS iceberg.demo.orders;
CREATE TABLE iceberg.demo.orders (
  order_id    BIGINT,
  customer_id BIGINT,
  amount      DECIMAL(12,2),
  created_at  TIMESTAMP
)
COMMENT 'Демо-таблица этапа 1: скрытое партиционирование по дате'
WITH (partitioning = ARRAY['DAY(created_at)']);


INSERT INTO iceberg.demo.orders VALUES
  (1, 100, 250.00,  TIMESTAMP '2026-12-05 10:15:00'),
  (2, 101,  99.90,  TIMESTAMP '2026-12-05 12:30:00'),
  (3, 102, 1200.50, TIMESTAMP '2026-12-06 09:05:00');

SELECT snapshot_id
FROM iceberg.demo."orders$snapshots"
ORDER BY committed_at DESC
LIMIT 1;
