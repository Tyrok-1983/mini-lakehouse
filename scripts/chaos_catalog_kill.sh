#!/bin/sh
# Хаос-тест отказа каталога: kill catalog-db -> пайплайн останавливается ->
# восстановление; данные в MinIO не теряются (S3 — источник истины данных).
set -eu
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

echo "== 1. Бэкап метаданных каталога (включая схему ops и историю Flyway) =="
docker exec lakehouse-catalog-db pg_dump -U trino iceberg > /tmp/iceberg_catalog_backup.sql
echo "-- бэкап сохранён: /tmp/iceberg_catalog_backup.sql --"

echo "== 2. Kill каталога =="
docker kill lakehouse-catalog-db

echo "== 3. Попытка clean при мёртвом каталоге (ожидаем отказ, без порчи данных) =="
docker compose --profile tools run --rm spark-jobs --class com.example.jobs.CleanJob /opt/spark-jobs/jobs.jar || echo "-- ожидаемо: джоба упала на недоступном каталоге --"

echo "== 4. Восстановление каталога =="
docker compose up -d catalog-db
sleep 15
# База поднимается с прежним volume; COPY поверх живых таблиц падает с
# "duplicate key" — разворачиваем бэкап в пустую схему. Сбрасываем и public
# (метаданные Iceberg), и ops (операционные таблицы): бэкап содержит обе схемы,
# после восстановления история Flyway указывает, что миграции уже применены.
docker exec -i lakehouse-catalog-db psql -U trino -d iceberg \
  -c "DROP SCHEMA IF EXISTS public CASCADE; DROP SCHEMA IF EXISTS ops CASCADE; CREATE SCHEMA public;"
docker exec -i lakehouse-catalog-db psql -U trino -d iceberg < /tmp/iceberg_catalog_backup.sql

echo "== 5. Clean после восстановления =="
docker compose --profile tools run --rm spark-jobs --class com.example.jobs.CleanJob /opt/spark-jobs/jobs.jar

echo "== Критерий: каталог восстановлен, clean работает, parquet в MinIO цел =="
