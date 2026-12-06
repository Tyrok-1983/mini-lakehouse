#!/bin/sh
# Энд-ту-энд демо: генератор -> Kafka -> ingest -> raw -> clean -> agg -> Trino.
# Предусловие: docker compose up --build -d.
#
# На Windows — через WSL или Git Bash:
#   wsl bash scripts/e2e_demo.sh
#   & "C:\Program Files\Git\bin\bash.exe" scripts/e2e_demo.sh
set -eu
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

# JAR джобов зашит в образе spark-jobs (см. command сервиса tables-init в compose)
JOB_JAR="/opt/spark-jobs/jobs.jar"

wait_trino() {
  i=0
  until docker exec -i lakehouse-trino trino --execute "SELECT 1" >/dev/null 2>&1; do
    i=$((i + 1))
    if [ "$i" -ge 60 ]; then
      echo "Trino не отвечает более 5 минут — смотрите: docker logs lakehouse-trino --tail 20"
      exit 1
    fi
    sleep 5
  done
}

wait_raw() {
  # Ждём данные в raw вместо слепого sleep: ингест коммитит батч примерно раз в 10 секунд.
  i=0
  while :; do
    n=$(docker exec lakehouse-trino trino --execute "SELECT COUNT(*) FROM iceberg.raw.orders" 2>/dev/null | tr -d '"')
    case "$n" in ''|*[!0-9]*) n=0 ;; esac
    if [ "$n" -gt 0 ]; then
      echo "  в raw.orders строк: $n"
      return 0
    fi
    i=$((i + 1))
    if [ "$i" -ge 24 ]; then
      echo "raw.orders пуст после 2 минут — проверьте generator и spark-ingest:"
      echo "  docker logs lakehouse-generator --tail 20"
      echo "  docker logs lakehouse-spark-ingest --tail 20"
      exit 1
    fi
    sleep 5
  done
}

run_job() {
  cls="com.example.jobs.$1"
  echo "-- $cls"
  docker compose --profile tools run --rm spark-jobs --class "$cls" "$JOB_JAR"
}

echo "== 1. Проверка Trino =="
wait_trino

echo "== 2. Ожидание наполнения raw (генератор уже пишет в Kafka) =="
wait_raw

echo "== 3. Clean (MERGE по order_id) =="
run_job CleanJob

echo "== 4. Agg за DQ-шлюзом =="
run_job AggJob

echo "== 5. Результат в Trino: агрегаты по дням =="
docker exec -i lakehouse-trino trino --catalog iceberg <<'SQL'
SELECT day, revenue, orders FROM iceberg.agg.daily_revenue ORDER BY day;
SELECT count(*) AS invalid_records FROM iceberg.raw.orders_invalid;
SQL

echo "== Критерий: агрегаты посчитаны, некорректные события — в invalid-таблице =="
