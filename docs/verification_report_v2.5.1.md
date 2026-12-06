# Отчёт верификации v2.5.1 (одиннадцатый полный проход, 2026-12-06)

## Методика
Два этапа: (1) полный повторный пакет по всем зонам предыдущих проходов
(56 проверок), (2) новые зоны, ранее не закрывавшиеся (35 проверок).
Итого 91 вызов проверки, 8 из которых изначально упали — все 8 разобраны
по фактическому содержимому и признаны дефектами чекеров, а не кода.
Код проекта в этом проходе не изменялся.

## Результаты (итоговые)
| Зона | Проверок | Результат |
|---|---|---|
| YAML compose/CI, 14 сервисов, mem_limit, build ./trino, depends_on | 6 | OK |
| iceberg.properties: 4 обязательных свойства, fs.native-s3, без catalog-warehouse | 6 | OK |
| config.properties: access-control.config-files | 2 | OK |
| RBAC: analyst SELECT только agg; engineer/trino owner на 3 уровнях | 3 | OK |
| Spark io-impl=S3FileIO в обоих модулях | 2 | OK |
| Скрипты: sh -n x6, Trino-контексты iceberg, содержание e2e/chaos/evolution/maintenance | 12 | OK |
| DAG-и: py_compile x3, schedule/asset/непустой | 4 | OK |
| Java: package<->путь по 20 файлам, io-impl, MERGE, DQ-шлюз, MaintenanceJob | 9 | OK |
| pom XML, Dockerfiles (Java 21, драйвер), KRaft, Registry backward, 409-сценарий | 8 | OK |
| SQL этапа 1: WITH partitioning, снапшот из $snapshots, sed-подстановка, rows_v1 | 6 | OK |
| Порты compose<->README, .env использованы, Prometheus/Grafana | 4 | OK |
| VERSIONS: полная история v1.0.0->v2.5.0, отчёты, agg.daily_revenue согласован | 8 | OK |
| Гигиена: без .pyc/TODO в коде, md-ссылки живые, топик согласован | 5 | OK |

## Разобранные ложные срабатывания чекеров (код не тронут)
1. RBAC: ожидались привилегии INSERT/ALL — в файле владение выражено
   owner:true (даёт полные права); правило analyst корректно.
2. Порты: README описывает их текстом («8080 (Trino), 9000/9001 (MinIO)...»),
   парсер ждал таблицу — все 7 портов compose покрыты.
3. stage1_part2.sql не создаёт agg-таблицу — по дизайну: agg.daily_revenue
   публикует AggJob; демо-SQL делает аналитику ad-hoc SELECT-ом.
4. prometheus.yml: целевые джобы spark-ingest/generator не нужны — метрики
   идут через Pushgateway (он в targets, как и trino).
5. e2e_demo не содержит restart — рестарт-сценарий живёт в отдельном
   chaos_ingest_restart.sh (kill -> up -d -> сверка дублей), полный.
6. generator: регистрации выражены методами registerV1()/registerV2(),
   а не литералами v1/v2 в GeneratorApp.
7. Java-файлов 20, а не 19 — я ошиблась в ожидании, фактический состав
   полный (19 из прошлых проходов + EventConfig перенесён корректно).
8. io-impl в ingest живёт в KafkaToIceberg.java (модуль ingest не имеет
   отдельного SparkBootstrap — конфигурация в джобе).

## Граница проверки
Живой запуск стека не выполнялся: Docker в окружении верификации недоступен.
Первый реальный прогон (`docker compose up --build -d`, затем
`sh scripts/stage1_demo.sh`, `sh scripts/e2e_demo.sh`) — финальный тест.
Критерий этапа 1: rows_v1 = 3. Java/Spark не компилировался: сборка и
юнит-тесты прогоняются внутри Docker-образов.
