# Mini-Lakehouse платформа (Pet-проект 6)

**Что это:** учебно-демонстрационная lakehouse-платформа в Docker Compose: поток событий
идёт из генератора в Kafka, попадает в Apache Iceberg на MinIO, чистится и агрегируется
Spark-джобами, анализируется через Trino; оркестрация — Airflow 3 (data-aware через
assets), наблюдаемость — Prometheus/Grafana.

**Зачем нужен:**
- показать современную замену классическому Hadoop-стеку (HDFS + YARN + Hive + MapReduce)
  на связке S3-совместимое хранилище + Iceberg + Spark/Trino;
- продемонстрировать на практике свойства Iceberg: ACID-транзакции, time travel,
  скрытое партиционирование, эволюцию схемы без миграции данных, компакцию и retention;
- воспроизводимо доказать exactly-once на пути Kafka → Iceberg (kill-and-restart тест);
- показать промышленные паттерны: DQ-шлюз перед публикацией агрегатов,
  invalid-маршрутизация вместо падения пайплайна, контракт потока через Schema Registry,
  RBAC на SQL-движке, метрики микробатчей.

Постановка — `docs/statement.md`, архитектура — `docs/c4/`, история версий — `VERSIONS.md`.
Подготовка к собеседованию: `docs/interview_prep.txt` (44 вопроса с ответами).


## Этапы

- [x] Этап 1. Демо raw/clean/agg на валидном наборе — `sh scripts/stage1_demo.sh`
      (критерий: `rows_v1 = 3`).
- [x] Этап 2. Энд-ту-энд на живом потоке (Kafka → Iceberg → Trino) — `sh scripts/e2e_demo.sh`.
- [x] Этап 3. Хаос-тесты: kill-and-restart ингеста (`chaos_ingest_restart.sh`),
      kill каталога (`chaos_catalog_kill.sh`).
- [x] Этап 4. Эволюция схемы v1 → v2 (BACKWARD), несовместимая v3 отвергается (409) —
      `sh scripts/schema_evolution_demo.sh`.
- [x] Этап 5. Обслуживание таблиц: компакция и expire_snapshots выполняются джобой
      `MaintenanceJob` (запускается DAG-ом `iceberg_maintenance` и вручную). Чистка
      orphan files — известное ограничение (см. «Известные ограничения»).
- [x] Этап 6. Наблюдаемость (Prometheus/Grafana) и оркестрация (Airflow 3, assets) —
      профили `observability` / `orchestration`.

## Архитектура и потоки данных

```
generator (Java) ──> Kafka (orders.events) ──> spark-ingest (Structured Streaming)
                                                     │  валидные → raw.orders
                                                     │  некорректные → raw.orders_invalid
                                                     │  метрики → Pushgateway → Prometheus
                                                     ▼
                                     CleanJob (MERGE по order_id) → clean.orders
                                                     ▼
                                     DQ-шлюз (nulls, дубли, скачок объёма)
                                                     ▼
                                     AggJob → agg.daily_revenue → Trino (SELECT)
```

- **raw** — поток из Kafka пишется Spark Structured Streaming; чекпойнты на персистентном
  volume (основа exactly-once); партиционирование — скрытое, `DAY(created_at)`.
- **clean** — слой без дублей: `MERGE INTO` по `order_id`. Дубль в raw после рестарта
  ингеста разгребается здесь — слой не портится.
- **agg** — публикуется только после DQ-шлюза: проверяются nullability, доля дублей и
  резкий скачок объёма; провал шлюза — публикация не происходит (DQ_FAILED в логах).
- **invalid** — некорректные события уходят в отдельную таблицу, пайплайн не останавливается.

## Из чего состоит

| Компонент | Версия | Роль |
|---|---|---|
| MinIO | release 2025-09 | S3-совместимое хранилище данных (замена HDFS) |
| PostgreSQL 16 | 16 | JDBC-каталог Iceberg (шаблон REST-каталога — в `trino/etc`) |
| Trino | 484 (собственный образ) | SQL-движок к Iceberg, минимальный RBAC; образ добавляет PostgreSQL JDBC-драйвер в плагин iceberg (`trino/Dockerfile`) |
| Iceberg | 1.9.2, формат v2 | табличный формат (time travel, MERGE, компакция) |
| Kafka | 4.0 (KRaft) | поток событий `orders.events` |
| Schema Registry | Confluent 7.9 | контракт входного потока; BACKWARD-совместимость; несовместимая v3 демонстративно отвергается (409) |
| Spark | 3.5.4 (LTS, local mode) | ингест (Structured Streaming) + батч-джобы |
| Airflow | 3.0.2 | data-aware оркестрация (assets) — профиль `orchestration` |
| Prometheus / Pushgateway / Grafana | текущие | метрики и дашборды — профиль `observability` |

Модули кода (Java 21, Lombok):
- `generator/` — генератор событий заказов (v1/v2 по контракту из Registry, демо-отказ v3);
- `ingest/` — Spark Structured Streaming: Kafka → raw (+ invalid), метрики микробатчей;
- `jobs/` — `CreateTables`, `CleanJob` (MERGE), `AggJob` (DQ-шлюз), `MaintenanceJob`
  (компакция + expire_snapshots), пакет `dq/` с юнит-тестами.

Скрипты (`scripts/`), SQL (`sql/`), DAG-и (`airflow/dags/`), наблюдаемость
(`observability/`), CI (`.gitlab-ci.yml`), C4-диаграммы (`docs/c4/`).

## Слои и таблицы

| Слой | Таблица | Кто пишет |
|---|---|---|
| raw | `iceberg.raw.orders` (+ `iceberg.raw.orders_invalid`) | Spark Structured Streaming |
| clean | `iceberg.clean.orders` | Spark CleanJob (MERGE) |
| agg | `iceberg.agg.daily_revenue` | Spark AggJob (после DQ-шлюза) |

Имена каталогов: таблицы одни и те же, но «каталог» в Spark и в Trino называется по-разному,
и это не косметика, а источник самой частой ошибки настройки:
- внутри Spark-джобов каталог называется `lakehouse` (регистрируется джобами);
- в Trino каталог виден как `iceberg` (по имени файла `trino/etc/catalog/iceberg.properties`).

**Важно:** параметр `iceberg.jdbc-catalog.catalog-name` в `iceberg.properties` обязан
совпадать со Spark-именем — сейчас это `lakehouse`. JDBC-каталог Iceberg хранит записи о
таблицах в Postgres с привязкой к имени каталога, поэтому при `catalog-name=iceberg` Trino
стартует нормально, но не находит ни схем, ни таблиц (`Schema 'raw' does not exist`), хотя
данные в MinIO и метастор в полном порядке. Файл в репозитории уже содержит правильное
значение; если правили его прямо в живом контейнере — перенесите правку в репозиторий,
иначе пересборка стека откатит её.

## Что требуется

Только Docker (Docker Compose v2, Docker Engine 27+ — используется и `docker compose`,
и `docker exec` в скриптах). Ресурсы: ~7 ГБ RAM на ядро стека; профили `observability` и
`orchestration` добавляют ~2 ГБ. Сводка «что выключить, чтобы уложиться в 8 ГБ» — ниже.
Java/Maven локально не нужны: сборка идёт внутри Docker-образов, юнит-тесты DQ
прогоняются прямо при сборке.

## Порядок запуска

**Шаг 1.** Поднять ядро стека (первый раз — сборка образов, 5–15 мин):
```bash
docker compose up --build -d
```
**Шаг 2.** Подождать готовности Trino (1–2 мин после старта), затем:
```bash
bash scripts/stage1_demo.sh            # демо этапа 1: Iceberg + time travel
```
**Шаг 3.** Энд-ту-энд: генератор уже пишет в Kafka; джобы чистят и агрегируют:
```bash
sh scripts/e2e_demo.sh
```
**Шаг 4.** Хаос-тесты и эволюция схемы (каждый — самодостаточный):
```bash
sh scripts/chaos_ingest_restart.sh    # exactly-once: kill ингеста → рестарт → дублей нет
sh scripts/chaos_catalog_kill.sh      # отказ каталога: стоп → бэкап → восстановление
sh scripts/schema_evolution_demo.sh   # эволюция схемы v1 → v2 без миграции данных
```
**Шаг 5.** (опционально) Оркестрация и наблюдаемость:
```bash
docker compose --profile orchestration up -d airflow   # UI: http://localhost:8088 (admin/admin)
docker compose --profile observability up -d           # Grafana: 3000, Prometheus: 9090
```

Скрипты POSIX sh, запускаются из любого каталога (сами возвращаются в корень репозитория).

**Airflow 3:** `clean_orders` — cron каждые 10 минут, публикует ассет
`iceberg://clean.orders`; `agg_orders` — срабатывает по ассету (data-aware, не по крону);
`iceberg_maintenance` — ежедневная компакция/retention.

**Наблюдаемость:** `orders_ingest_valid_total` / `orders_ingest_invalid_total` — счётчики
микробатчей (Pushgateway → Prometheus); Grafana datasource настроен автоматически.

## Как протестировать — критерии по каждому демо

| Скрипт | Что показывает | Критерий успеха |
|---|---|---|
| `stage1_demo.sh` | Iceberg из Trino: скрытое партиционирование, time travel (`FOR VERSION AS OF` с захваченным snapshot_id) | `rows_v1 = 3`, выручка по дням посчитана |
| `e2e_demo.sh` | Полный путь: генератор → Kafka → ingest → clean (MERGE) → agg (DQ-шлюз) → Trino | агрегаты по дням выведены, некорректные события — в `raw.orders_invalid` |
| `chaos_ingest_restart.sh` | exactly-once: kill посреди микробатча, рестарт на чекпойнтах | `clean_after >= clean_before`, дублей по `order_id` нет (`dups = 0`) |
| `chaos_catalog_kill.sh` | отказоустойчивость: kill PostgreSQL-каталога, пайплайн останавливается, восстановление из бэкапа | данные в MinIO не потеряны, пайплайн продолжает работу |
| `schema_evolution_demo.sh` | v1 и v2 читаются одним запросом, старые строки — с NULL в новых полях; Registry отвергает несовместимую v3 (409) | без миграции данных обе версии видны; 409 — в логах генератора |

Обслуживание таблиц (компакция + expire_snapshots) выполняется джобой `MaintenanceJob`:
DAG-ом `iceberg_maintenance` по расписанию или вручную. Быстрая проверка результата
компакции — число файлов данных в raw:

```powershell
docker --% exec lakehouse-trino trino --execute "SELECT COUNT(*) FROM iceberg.raw.""orders$files"""
```

Механика time travel: `stage1_demo.sh` захватывает `snapshot_id` из метатаблицы
`orders$snapshots` после первого пакета и подставляет литералом в `FOR VERSION AS OF`
(в Trino 484 — литеральный snapshot id, см. `docs/verification_report_v2.1.0.md`).

### Быстрая проверка живого стенда без скриптов

Ингест коммитит батч примерно каждые 10 секунд, поэтому счётчик raw растёт на глазах,
а в метатаблице снапшотов копится история `append`-коммитов. На PowerShell проверено
такими командами (SQL — в двойных кавычках, идентификатор метатаблицы — в экранированных):

```powershell
docker --% exec lakehouse-trino trino --execute "SELECT COUNT(*) FROM iceberg.raw.orders"
docker --% exec lakehouse-trino trino --execute "SELECT snapshot_id, committed_at, operation FROM iceberg.raw.\"orders$snapshots\""
docker --% exec lakehouse-trino trino --execute "SELECT COUNT(*) FROM iceberg.raw.orders FOR VERSION AS OF <snapshot_id_из_списка>"
```

Ожидание: счётчик растёт между запусками; в `$snapshots` — снапшоты примерно каждые 10 с
с операцией `append`; запрос `FOR VERSION AS OF` по самому раннему снапшоту возвращает
заметно меньшее число строк, чем текущий счётчик, — состояние таблицы на тот момент,
без копий данных и DELETE.

Юнит-тесты DQ-шлюза (`jobs/src/test/.../dq/DqGatewayTest.java`) запускаются автоматически
при сборке образа `spark-jobs` — отдельно ничего запускать не нужно.

## Порты и RBAC

Порты: 8080 (Trino), 9000/9001 (MinIO), 8081 (Schema Registry), 9090 (Prometheus),
3000 (Grafana), 8088 (Airflow). Конфликт — изменить левую часть маппинга в
`docker-compose.yml`. `TRINO_URL` в `.env` — для внешнего SQL-клиента (DBeaver/JDBC),
внутри стека не используется.

RBAC (file-based, `trino/etc/access-control.json`, deny-by-default): `analyst` — только
SELECT на `iceberg.agg.*`; `engineer` и сервис-пользователь `trino` (под ним работают
CLI-скрипты демо) — полные права.

## Ограничения по ресурсам

Лимиты памяти заданы у всех сервисов (`docker-compose.yml`). Ядро — ~7 ГБ RAM; профили
добавляют ~2 ГБ. Чтобы уложиться в 8 ГБ: профили не запускать (по умолчанию выключены),
Spark-джобы — on demand (профиль `tools` запускается командой и завершается).

## Известные ограничения

- **Orphan files не чистятся.** Действие `DeleteOrphanFiles` из Iceberg обходит
  расположение таблицы через Hadoop FileSystem API, которому нужен драйвер схемы `s3`
  (библиотека `hadoop-aws`), — без него шаг падает с
  `No FileSystem for scheme "s3"`. Компакция и expire_snapshots работают и идут раньше,
  поэтому данные и история таблиц в порядке; последствие — в MinIO могут оставаться
  неубранные файлы осиротевших снапшотов. Закрывается добавлением `hadoop-aws`
  в `jobs/pom.xml` и конфигом `fs.s3.*` (S3A) в `MaintenanceJob`.

## Диагностика частых проблем

- **Trino не отвечает после старта** — подождите 1–2 минуты; проверить:
  `docker exec -i lakehouse-trino trino --execute "SELECT 1"`.
- **`SHOW SCHEMAS FROM iceberg` возвращает только `information_schema` и `system`,
  или `Schema 'raw' does not exist`** — рассинхрон имени JDBC-каталога: в
  `trino/etc/catalog/iceberg.properties` должно стоять
  `iceberg.jdbc-catalog.catalog-name=lakehouse` (совпадать с Spark-именем). После правки —
  `docker restart lakehouse-trino` и подождать ~30 секунд (`SERVER STARTED` в логах).
  Подробности — в разделе «Слои и таблицы».
- **`Too many dots in table name`** — метатаблицы Iceberg запрашиваются как
  `iceberg.raw."orders$snapshots"` (идентификатор в двойных кавычках), а не третьей точкой:
  `SELECT * FROM iceberg.raw.orders$snapshots` не работает.
- **Из PowerShell пропадают кавычки и `$` в командах `docker exec`** — PowerShell
  интерпретирует их до передачи в docker. Рабочий шаблон — стоп-парсинг `--%` и
  экранированные кавычки:
  ```powershell
  docker --% exec lakehouse-trino trino --execute "SELECT snapshot_id, committed_at, operation FROM iceberg.raw.\"orders$snapshots\""
  ```
- **Скрипты пишут про «catalog not found»** — проверьте, что используете каталог
  `iceberg` (Trino), а не `lakehouse` (это имя только внутри Spark-джобов).
- **Генератор падает с 409** — не падает: отказ несовместимой v3 перехватывается и
  логируется (демонстрация контракта). Управляется переменной `TRY_INCOMPATIBLE`.
- **Дубли после рестарта ингеста** — проверьте, что volume `checkpoints` не удалён
  (`docker compose down -v` удаляет данные; для чистого эксперимента это ожидаемо).

## Pet vs промышленное решение

| На стенде | В проде |
|---|---|
| Docker Compose | Kubernetes + Spark-on-K8s |
| MinIO, один узел | Реальный S3 (или Ceph), HA-каталог |
| local[*] Spark | Кластер Spark, автоскейлинг |
| single-node Kafka (KRaft) | Мультиброкерный кластер |
| standalone Airflow, sqlite | HA Airflow, PostgreSQL-метабаза |
| базовый RBAC | SSO/LDAP, row-level security |

## C4-диаграммы

`docs/c4/` — контекст (C1), контейнеры (C2), компоненты (C3). PlantUML + C4-PlantUML.
