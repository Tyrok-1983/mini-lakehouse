# Отчёт верификации v2.6.1 (фикс компиляции ingest, 2026-12-06)

## Источник находок
Реальный Maven-прогон пользователя (модуль ingest): 2 ошибки компиляции в
KafkaToIceberg.java. Обе исправлены; подтверждено, что паттерн не повторяется
в других модулях.

## Исправления
| # | Файл | Дефект | Фикс |
|---|---|---|---|
| 1 | ingest/.../KafkaToIceberg.java:72 | from_json получал String вместо StructType | StructType.fromDDL(jsonSchemaDdl()) + импорт StructType |
| 2 | ingest/.../KafkaToIceberg.java:115 | processingTime вызывался без Trigger | Trigger.ProcessingTime(...) + импорт Trigger |

## Контроль
- 18 статических проверок (состав, фикс, compile-risk скан, package<->путь,
  compose, конфиги Trino, RBAC, Spark io-impl, скрипты, DAG-и, гигиена) — PASS.
- Ложный FAIL чекера (счётчик сервисов зацепил секцию volumes) — исправлен чекер:
  сервисов 15, волюмов 5.

## Граница проверки
JDK в среде верификации нет — компиляция не перегонялась. Контрольная точка:
повторный `mvn clean install` модуля ingest после замены файла.

