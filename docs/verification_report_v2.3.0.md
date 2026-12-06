# Отчёт верификации v2.3.0 (седьмой полный проход, 2026-12-06)

## Методика
Полный статический проход по всем 60 файлам: YAML/XML/JSON-валидность,
синтаксис SQL и скриптов, сверка конфигов Trino и Spark с официальной
документацией Trino 484, кросс-ссылки, RBAC-структура.

## Результаты
| # | Проверка | Результат |
|---|---|---|
| 1 | access-control.config-files (не access-control.file) | НАЙДЕНО И ИСПРАВЛЕНО |
| 2 | RBAC: analyst только agg (трёхуровневые правила, deny-by-default) | НАЙДЕНО И ИСПРАВЛЕНО |
| 3 | Spark: io-impl=S3FileIO для схемы s3:// (оба модуля) | НАЙДЕНО И ИСПРАВЛЕНО (блокер) |
| 4 | fs.native-s3.enabled=true в iceberg.properties | OK (подтверждено доками) |
| 5 | iceberg.properties: 4 обязательных JDBC-свойства | OK |
| 6 | Spark-каталог: type=jdbc, uri, extensions | OK |
| 7-25 | Полный пакет: YAML/compose/Dockerfiles/pom/Java/Airflow/скрипты/SQL/кросс-ссылки/CI/доки/env | OK |

## Граница проверки
Живой запуск стека не выполнялся: Docker в окружении верификации недоступен.
Первый реальный прогон (`docker compose up --build -d`, затем
`sh scripts/stage1_demo.sh`, `sh scripts/e2e_demo.sh`) — финальный тест.
Критерий этапа 1: rows_v1 = 3. Java/Spark не компилировался: сборка и юнит-тесты
прогоняются внутри Docker-образов.
