#!/bin/sh
# Демо эволюции схемы: контракт v2 (новые поля payment_method, device) в Registry,
# ingest пишет в ту же таблицу; Trino читает v1 и v2 вместе — старые строки с NULL.
set -eu
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

echo "== 1. События v2 уже идут от генератора (V2_EVERY). Clean обновляет clean-слой =="
docker compose --profile tools run --rm spark-jobs --class com.example.jobs.CleanJob /opt/spark-jobs/jobs.jar

echo "== 2. Trino: события v1 и v2 в одной таблице; v1-строки — NULL в новых полях =="
docker exec -i lakehouse-trino trino --execute \
  "SELECT order_id, amount, payment_method, device FROM iceberg.clean.orders ORDER BY order_id LIMIT 10"

echo "== 3. Отказ несовместимой v3 виден в логах генератора: Registry вернул 409 =="
docker logs lakehouse-generator 2>&1 | grep -i "отверг" || echo "-- v3 не регистрировалась (TRY_INCOMPATIBLE=false?) --"

echo "== Критерий: без миграции данных, обе версии читаются одним запросом =="
