# Отчёт верификации v2.6.2

Дата: 2026-12-06. Проход: пересборка v2.6.2 из v2.6.1 с двумя правками по реальному логу сборки.

| Группа проверок | Результат |
|---|---|
| RegistryClient: литерал = одинарный escape (2 бэкслеша в строке 52) | PASS |
| RegistryClient: соседние ветки экранирования не тронуты (строка 50) | PASS |
| KafkaToIceberg: StreamingQuery присваивание перед start() | PASS |
| KafkaToIceberg: try/catch вокруг awaitTermination() | PASS |
| KafkaToIceberg: импорт StreamingQuery | PASS |
| Регрессии: from_json(StructType), Trigger.ProcessingTime, EventFactory (HashMap) | PASS |
| package ↔ путь по всем Java-файлам | PASS |
| iceber.properties: iceberg.catalog.type=jdbc (Trino 484) | PASS |
| compose: 14 сервисов, лимиты, build:./trino | PASS |
| RBAC: analyst SELECT agg.*, engineer/trino полные | PASS |
| Spark: io-impl=S3FileIO, схема s3://, failOnDataLoss | PASS |
| Скрипты: sh -n | PASS |
| DAG-и: py_compile | PASS |
| KRaft-конфиг Kafka | PASS |
| 409-сценарий генератора | PASS |
| SQL этапа 1 (снапшот через метатаблицу, подстановка sed) | PASS |

Граница: Docker в среде верификации недоступен, Java/Spark не компилировался.
