# Verification Report v2.7.3

Зона исправления: docker-compose.yml — сервисы minio и minio-init переведены
с Docker Hub (репозитории удалены 2026-09) на quay.io с корректными тегами:
- minio: quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z
- minio-init: quay.io/minio/mc:RELEASE.2025-08-13T08-35-41Z
Комментарий в compose содержит запасные зеркала Docker Hub.

Проверки: YAML парсится, 14 сервисов (minio, minio-init, catalog-db, trino,
kafka, schema-registry, tables-init, generator, spark-ingest, spark-jobs,
pushgateway, prometheus, grafana, airflow); обе замены единичные; сети/зависимости
и healthcheck не тронуты; регрессии v2.6.x-v2.7.2 на месте.

Граница: пулл образов не выполнялся (среда без docker). Контрольная точка —
docker compose up --build -d у пользователя.
