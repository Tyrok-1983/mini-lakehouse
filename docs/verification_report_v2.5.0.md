# Отчёт верификации v2.5.0 (десятый полный проход, 2026-12-06)

## Методика
Полный статический проход: YAML/XML/JSON, синтаксис скриптов и DAG-ов,
конфиги Trino и Spark по официальным докам 484, кросс-ссылки, RBAC,
env-контракт, гигиена репозитория. Чекеры выверены по находкам предыдущих
проходов (пути конфигов trino/etc/, container_name, package main/test,
плейсхолдер снапшота, RBAC-структура с ключом user).

## Результаты
| # | Группа проверок | Результат |
|---|---|---|
| 1 | README: секция Этапы (6 чекбоксов) | НАЙДЕНО И ИСПРАВЛЕНО |
| 2 | README: битая ссылка на несохранённый отчёт | НАЙДЕНО И ИСПРАВЛЕНО |
| 3 | YAML: docker-compose.yml, .gitlab-ci.yml | OK |
| 4 | Compose: 14 сервисов, mem_limit у всех, depends_on, build ./trino | OK |
| 5 | CI: DinD (DOCKER_HOST/TLS_CERTDIR, service dind, after_script) | OK |
| 6 | trino/etc/iceberg.properties: 4 обязательных JDBC-свойства + fs.native-s3.enabled | OK |
| 7 | trino/etc/config.properties: access-control.config-files | OK |
| 8 | RBAC: analyst — SELECT только agg.* (ключ user, три уровня) | OK |
| 9 | Spark: io-impl=S3FileIO в ingest и jobs, схема s3:// согласована | OK |
| 10 | Spark-каталог: type=jdbc, uri, jdbc.driver, extensions | OK |
| 11 | Java: package↔путь по всем модулям (main+test) | OK |
| 12 | pom.xml (x3): XML, iceberg-aws-bundle, Lombok | OK |
| 13 | SQL stage1: WITH (partitioning = ARRAY[...]), плейсхолдер снапшота (sed в demo) | OK |
| 14 | Скрипты: sh -n все 6; каталог iceberg во всех Trino-контекстах | OK |
| 15 | Кросс-ссылки: топик orders.events, container_name, пути скриптов | OK |
| 16 | Airflow: 3 DAG (py_compile, bytecode в /tmp) | OK |
| 17 | Kafka KRaft: полный набор настроек | OK |
| 18 | Генератор: 409-сценарий v3 перехватывается (RuntimeException) | OK |
| 19 | Доки: перекрёстные ссылки валидны | OK |
| 20 | Гигиена: без __pycache__/.pyc, без TODO/заглушек в коде | OK |

## Граница проверки
Живой запуск не выполнялся: Docker в окружении верификации недоступен.
Первый реальный прогон (`docker compose up --build -d`, затем
`sh scripts/stage1_demo.sh` — критерий rows_v1 = 3, затем `sh scripts/e2e_demo.sh`)
— финальный тест. Java/Spark компилируется и тестируется внутри Docker-образов.
