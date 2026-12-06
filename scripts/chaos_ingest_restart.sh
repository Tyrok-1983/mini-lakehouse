#!/bin/sh
# Хаос-тест exactly-once: kill spark-ingest посреди микробатча -> рестарт ->
# проверка, что дублей в clean нет (MERGE разгребает возможный дубль в raw).
set -eu
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

echo "== 1. До рестарта: строк в clean =="
docker compose --profile tools run --rm spark-jobs --class com.example.jobs.CleanJob /opt/spark-jobs/jobs.jar
docker exec -i lakehouse-trino trino --execute "SELECT count(*) AS clean_before FROM iceberg.clean.orders"

echo "== 2. Kill spark-ingest посреди работы =="
docker kill lakehouse-spark-ingest
echo "-- контейнер убит; чекпойнты остались на volume --"

echo "== 3. Рестарт ингеста =="
docker compose up -d spark-ingest
sleep 45

echo "== 4. Повторный clean + подсчёт =="
docker compose --profile tools run --rm spark-jobs --class com.example.jobs.CleanJob /opt/spark-jobs/jobs.jar
docker exec -i lakehouse-trino trino --execute "SELECT count(*) AS clean_after FROM iceberg.clean.orders"

echo "== Критерий: чистых строк не меньше, дублей по order_id нет =="
docker exec -i lakehouse-trino trino --execute "SELECT count(*) AS dups FROM (SELECT order_id FROM iceberg.clean.orders GROUP BY order_id HAVING count(*) > 1)"
