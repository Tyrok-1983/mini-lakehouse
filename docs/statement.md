# Постановка: Проект 6 — Mini-Lakehouse платформа (финальная, v2)

## Цель
Lakehouse-платформа: поток событий Kafka -> Iceberg (MinIO), трансформации Spark,
аналитика Trino, оркестрация Airflow 3 (assets), наблюдаемость Prometheus/Grafana.
Замена классическому Hadoop-стеку. Акцент: эксплуатация таблиц Iceberg
(компакция, снапшоты, retention) и exactly-once на пути Kafka -> Iceberg.

## Замена стека
| Было | Стало | Зачем |
|---|---|---|
| HDFS | MinIO (S3) | объектное хранилище |
| Hive-таблицы | Iceberg + JDBC-каталог (REST — шаблон) | ACID, time travel, эволюция схемы |
| MapReduce/HiveQL | Spark (батч) + Trino (запросы) | два движка |
| YARN | Docker Compose | оркестрация |
| Airflow 2 | Airflow 3 (assets) | 2.x EOL с апреля 2026 |

## Слои
- raw: Spark Structured Streaming, чекпойнты на volume, скрытое партиционирование DAY(created_at).
- clean: MERGE INTO по order_id — дубль в raw после рестарта ингеста не портит слой.
- agg: публикуется ТОЛЬКО после DQ-шлюза (nullability, доля дублей, скачок объёма).
- invalid: некорректные события — в отдельную таблицу, пайплайн не останавливается.

## Контракт входного потока
Schema Registry (Confluent 7.9), JSON-схемы v1/v2, BACKWARD-совместимость.
Несовместимая v3 демонстративно отвергается Registry (409).

## Обслуживание таблиц (maintenance)
rewrite_data_files (компакция микробатчей) + expire_snapshots (retention 7 дней)

## Отказоустойчивость (каждый паттерн подтверждён тестом)
- kill spark-ingest посреди микробатча -> рестарт -> дублей в clean нет (MERGE).
- Чекпойнты — на персистентном volume (иначе — дубли в raw; тест показывает оба сценария).
- Отказ каталога: kill catalog-db -> пайплайн останавливается -> бэкап метаданных ->
  восстановление; данные в MinIO не теряются.
- Airflow: ретраи с экспоненциальной задержкой, catchup, идемпотентные джобы.

## Наблюдаемость
Prometheus + Pushgateway + Grafana: счётчики валидных/невалидных событий микробатчей,
готовность сервисов. DQ-метрики — при провале шлюза (DQ_FAILED в логах и алерт).

## Безопасность (минимум)
File-based RBAC Trino: analyst — read-only на iceberg (читает agg), engineer — full.
Конфиг: trino/etc/access-control.json.

## Стек и версии (декабрь 2026)
Spark 3.5.4 LTS (обоснование: стабильность + LTS; связки Spark 4.x + Iceberg 1.10+ рабочие),
Iceberg 1.9.2, формат v2 (консервативно: v3 требует проверки совместимости всех движков),
Trino 484, Kafka 4.0 (KRaft), Schema Registry Confluent 7.9, Airflow 3.0.2, Java 21, Lombok.

## Ограничения по ресурсам
Spark local[*] одним контейнером; лимиты памяти у всех сервисов (~7 ГБ ядро,
~9 ГБ со всеми профилями); Spark-джобы — on demand (профиль tools).

## Pet vs промышленное решение
Стенд — учебный масштаб; прод отличают K8s, реальный S3, HA-каталог, мультиброкерная
Kafka, SSO/RLS, cost management. Граница честно зафиксирована в README.

## Этапы (реализованы в одном выпуске v2.0.0)
1. MinIO + Iceberg + Trino, time travel демо — scripts/stage1_demo.sh
2. Kafka + Schema Registry -> Spark Structured Streaming -> raw
3. Clean (MERGE) / agg (DQ-шлюз), эволюция схемы
4. Airflow 3: assets, maintenance-DAG
5. Хаос-тесты: exactly-once, отказ каталога
6. Наблюдаемость, RBAC, README «pet vs prod»
