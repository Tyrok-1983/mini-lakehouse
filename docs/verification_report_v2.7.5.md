# Verification Report v2.7.5

Зоны исправления:
1) ingest/Dockerfile и jobs/Dockerfile: bitnami/spark:3.5.1 -> apache/spark:3.5.1,
   путь spark-submit /opt/bitnami/spark/bin -> /opt/spark/bin;
2) pom.xml ingest/jobs: maven.compiler.source/target 21 -> 17
   (Spark 3.5.x не поддерживает Java 21; в apache/spark:3.5.x JDK 17);
3) docker-compose.yml: MinIO на зеркала Docker Hub (tobi312/minio,
   netiedge/minio-mc) — правки v2.7.4, накатанные в v2.7.5.

Проверки (14): apache/spark в обоих Dockerfile, bitnami в image/FROM — 0
(в комментариях миграции — намеренно), target 17 в ingest/jobs и 21 в
generator, скан Java 18+ конструкций — 0, quay в image-строках compose — 0,
14 сервисов, регрессии фиксов v2.6.0-v2.7.2, sh -n 6 скриптов, py_compile
3 DAG-ов, гигиена.

Граница верификации: JDK и Docker в среде нет — компиляция и пуллы не
выполнялись. Контрольная точка: docker compose up --build -d.
