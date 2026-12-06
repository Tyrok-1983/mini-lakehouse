# Отчёт верификации v2.4.0 (восьмой полный проход, 2026-12-06)

## Методика
Полный статический проход: YAML/XML/JSON, sh -n, py_compile, package<->путь,
конфиги Trino/Spark против официальной документации Trino 484, кросс-ссылки,
зоны прошлых проходов перепроверены с исправленными чекерами.

## Результаты
| # | Проверка | Результат |
|---|---|---|
| 1 | Trino-запросы скриптов: каталог iceberg (не lakehouse) | НАЙДЕНО И ИСПРАВЛЕНО (8 вхождений, 4 скрипта) |
| 2 | Spark-каталог lakehouse в Java сохранён | OK |
| 3 | YAML compose: 14 сервисов, mem_limit у всех, build ./trino | OK |
| 4 | depends_on: healthy/completed_successfully | OK |
| 5 | iceberg.properties: driver-class/url/catalog-name/warehouse-dir | OK |
| 6 | config.properties: access-control.config-files | OK |
| 7 | RBAC: analyst — SELECT только agg.* | OK |
| 8 | io-impl=S3FileIO (ingest + jobs) | OK |
| 9 | sh -n всех 6 скриптов | OK |
| 10 | py_compile всех 3 DAG-ов | OK |
| 11 | package<->путь всех Java-файлов | OK |
| 12 | pom XML-валидность | OK |
| 13 | SQL: WITH (partitioning=ARRAY[...]), литерал снапшота, total-records | OK |
| 14 | CI: DinD-переменные, dind-сервис | OK |
| 15 | Кросс-ссылки (топик, контейнеры, env) | OK |
| 16 | TODO/заглушки в коде (без docs) | Не найдены |
| 17 | Мусор компиляции в архиве | Отсутствует |

## Граница проверки
Живой запуск стека не выполнялся: Docker в окружении верификации недоступен.
Первый реальный прогон (docker compose up --build -d, затем
sh scripts/stage1_demo.sh, sh scripts/e2e_demo.sh) — финальный тест.
Критерий этапа 1: rows_v1 = 3. Java/Spark не компилировался: сборка и
юнит-тесты прогоняются внутри Docker-образов.
