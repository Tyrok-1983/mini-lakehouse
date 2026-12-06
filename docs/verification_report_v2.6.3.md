# Verification Report v2.6.3

Дата: 2026-12-06

## Контекст

Локальная сборка модуля ingest падала на `start()` — checked `TimeoutException`
не был закрыт. Исправление: `main` объявляет `throws Exception` (обоснование в VERSIONS).

## Результаты

| # | Группа проверок | Результат |
|---|---|---|
| 1 | KafkaToIceberg: main throws Exception | PASS |
| 2 | KafkaToIceberg: StreamingQuery query = ...start() (объявление строки 85) | PASS |
| 3 | KafkaToIceberg: try/catch вокруг awaitTermination | PASS |
| 4 | KafkaToIceberg: баланс скобок / парентезов | PASS |
| 5 | Скан 18 Java-файлов: main без throws не содержит checked-рисков | PASS |
| 6 | RegistryClient: литерал '\n' одинарный (фикс сохранён) | PASS |
| 7 | EventFactory: изменяемая карта (фикс сохранён) | PASS |
| 8 | from_json(StructType), Trigger.ProcessingTime (фиксы сохранены) | PASS |
| 9 | package<->путь всех Java-файлов (main+test) | PASS |
| 10 | docker-compose: 14 сервисов, mem_limit, build: ./trino | PASS |
| 11 | iceberg.properties: 4 обязательных JDBC-свойства + fs.native-s3.enabled | PASS |
| 12 | iceberg.properties: io-impl=S3FileIO, схема s3:// | PASS |
| 13 | config.properties: access-control.config-files | PASS |
| 14 | RBAC: analyst — SELECT только на agg (catalogs/schemas/tables, ключ user) | PASS |
| 15 | Spark-конфиг: io-impl=S3FileIO в обоих модулях | PASS |
| 16 | failOnDataLoss=true, IcebergSparkSessionExtensions | PASS |
| 17 | Скрипты: sh -n все 6 | PASS |
| 18 | DAG: py_compile все 3 | PASS |
| 19 | Kafka KRaft: полный набор KAFKA_* env | PASS |
| 20 | Schema Registry: compat=backward, 409-сценарий v3 | PASS |
| 21 | SQL этапа 1: синтаксис Trino, плейсхолдер подставляется в stage1_demo.sh | PASS |
| 22 | README: этапы (6 чекбоксов), битых ссылок нет, порты покрыты | PASS |
| 23 | README: упоминание docs/interview_prep.txt | PASS |
| 24 | VERSIONS: запись v2.6.3 присутствует | PASS |
| 25 | Гигиена: нет TODO/огрызков, __pycache__ не в архиве | PASS |
| 26 | Архив: обратное чтение, число файлов, целостность | PASS |

## Граница проверки

- Java/Spark не компилировался в среде верификации — JDK/зависимости отсутствуют.
  Фикс проверен статически (декларация throws покрывает все checked-пути: start ->
  TimeoutException; awaitTermination -> StreamingQueryException в catch).
  Контрольная точка: `mvn clean install` локально.
- Docker в среде верификации недоступен.
