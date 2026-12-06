#!/bin/sh
# Демо этапа 1: MinIO + Iceberg + Trino, time travel.
# Предусловие: docker compose up --build -d (и готовый Trino, 1-2 мин).
# POSIX sh — работает в docker:27 и любом базовом окружении CI.
set -eu

# Запуск из любого cwd: всегда возвращаемся в корень репозитория
cd "$(dirname "$0")/.."

SNAP=$(docker exec -i lakehouse-trino trino --catalog iceberg --output-format CSV_UNQUOTED \
      < sql/stage1_part1.sql | tail -n 1)

case "$SNAP" in
  ''|*[!0-9]*) echo "Не удалось получить snapshot_id: '$SNAP'" >&2; exit 1 ;;
esac
echo "== Первый снапшот: $SNAP =="

sed "s/__FIRST_SNAPSHOT_ID__/$SNAP/" sql/stage1_part2.sql \
  | docker exec -i lakehouse-trino trino --catalog iceberg

echo "== Критерий этапа 1: rows_v1 = 3, выручка по дням посчитана =="
