# Verification Report v2.7.8

Зоны исправления:
1. jobs/src/main/java/com/example/jobs/SparkBootstrap.java (строка 24):
   spark.sql.catalog.lakehouse.s3.region -> .client.region (us-east-1).
2. ingest/src/main/java/com/example/ingest/KafkaToIceberg.java (строка 48):
   spark.sql.catalog.<CATALOG>.s3.region -> .client.region; env(S3_REGION)
   сохранён. CATALOG=lakehouse — проверено.
3. ingest/Dockerfile и jobs/Dockerfile: FROM apache/spark:3.5.1 ->
   apache/spark:3.5.1-scala2.12-java17-ubuntu (дельта v2.7.7 накатана;
   подтверждена живым прогоном пользователя: Java version 17.0.10).

Диагноз по логу пользователя: tables-init упал на
JdbcTableOperations.doCommit -> S3FileIO.newOutputFile —
"Unable to load region from any of the providers" (AWS SDK v2).
Причина: регион задавался ключом s3.region; S3FileIO читает регион
только из client.region (apache/iceberg#7749, ответ мейнтейнера).
s3.region — ключ Trino, Iceberg его игнорирует. Trino-конфиг не тронут.

Проверки: client.region в обоих файлах; s3.region вне комментариев — 0;
java17-тег в обоих Dockerfile; --class до jar в обеих командах и в
compose; зеркала MinIO (tobi312/minio, netiedge/minio-mc); compose —
14 сервисов; package<->path по всем Java-файлам; регрессии всех фиксов
v2.6.0-v2.7.7.

Граница: Docker/JDK в среде верификации нет — реальный build и запуск
за пользователем. Контрольная точка: docker compose up --build -d,
ожидание tables-init exit 0, далее stage1_demo.sh (rows_v1 = 3).