#!/bin/sh
# Демо maintenance: компакция raw.orders + замер файлов до/после.
set -eu
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

echo "== 1. Файлов в raw.orders до компакции (после микробатчей — много мелких) =="
docker exec -i lakehouse-trino trino --execute \
  "SELECT count(*) AS files_before FROM iceberg.raw.\"orders\$files\""

echo "== 2. Компакция + expire_snapshots + orphan files =="
docker compose --profile tools run --rm spark-jobs --class com.example.jobs.MaintenanceJob /opt/spark-jobs/jobs.jar

echo "== 3. Файлов после компакции =="
docker exec -i lakehouse-trino trino --execute \
  "SELECT count(*) AS files_after FROM iceberg.raw.\"orders\$files\""

echo "== Критерий: files_after < files_before, критерий stage1 (rows_v1=3) не сломан =="
sh scripts/stage1_demo.sh
