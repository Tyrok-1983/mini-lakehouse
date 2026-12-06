# Verification Report v2.7.6

Зона исправления: запуск Spark-джобов в контейнерах.
1. jobs/Dockerfile: ENTRYPOINT [spark-submit] + CMD [--driver-memory 1g,
   --class com.example.jobs.CleanJob, /opt/spark-jobs/jobs.jar].
   compose: tables-init command = [--driver-memory 1g, --class
   com.example.jobs.CreateTables, /opt/spark-jobs/jobs.jar].
2. ingest/Dockerfile: из CMD удалена пара --master ${SPARK_MASTER}
   (exec-форма не подставляет ${ENV}; код читает SPARK_MASTER сам).
3. compose: mem_limit tables-init 1536m.

Проверки: оба Dockerfile без ${ в exec-форме; --class стоит ДО пути jar
в CMD и compose command; compose парсится, 14 сервисов; minio/mc на зеркалах
Docker Hub; apache/spark:3.5.1 в обоих рантаймах; регрессии v2.6.x-v2.7.5.
Граница: реальный docker compose up — контрольная точка за пользователем.
