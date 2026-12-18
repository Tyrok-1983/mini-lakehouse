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
  операционная схема БД под Flyway, RBAC на SQL-движке, метрики микробатчей.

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
- [x] Этап 5. Наблюдаемость (Prometheus/Grafana) и оркестрация (Airflow 3, assets) —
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
                                                     
catalog-db (PostgreSQL): JDBC-каталог Iceberg (public) + схема ops (Flyway):
аудит DQ-прогонов ops.dq_runs, водяные знаки ops.ingest_watermarks
```

- **raw** — поток из Kafka пишется Spark Structured Streaming; чекпойнты на персистентном
  volume (основа exactly-once); партиционирование — скрытое, `DAY(created_at)`.
- **clean** — слой без дублей: `MERGE INTO` по `order_id`. Дубль в raw после рестарта
  ингеста разгребается здесь — слой не портится.
- **agg** — публикуется только после DQ-шлюза: проверяются nullability, доля дублей и
  резкий скачок объёма; провал шлюза — публикация не происходит (DQ_FAILED в логах),
  результат каждого прогона пишется в `ops.dq_runs` **до** решения о публикации.
- **invalid** — некорректные события уходят в отдельную таблицу, пайплайн не останавливается.

## Из чего состоит

| Компонент | Версия | Роль |
|---|---|---|
| MinIO | release 2025-09 (зеркала, см. ниже) | S3-совместимое хранилище данных (замена HDFS) |
| PostgreSQL 16 | 16 | JDBC-каталог Iceberg (шаблон REST-каталога — в `trino/etc`) + схема `ops` |
| Flyway | 13.13 | миграции схемы `ops` (модуль `migrations/`, сервис `db-migrations`) |
| Trino | 484 (собственный образ) | SQL-движок к Iceberg, минимальный RBAC; образ добавляет PostgreSQL JDBC-драйвер в плагин iceberg (`trino/Dockerfile`) |
| Iceberg | 1.9.2, формат v2 | табличный формат (time travel, MERGE, компакция) |
| Kafka | 4.0 (KRaft) | поток событий `orders.events` |
| Schema Registry | Confluent 7.9 | контракт входного потока; BACKWARD-совместимость; несовместимая v3 демонстративно отвергается (409) |
| Spark | 3.5.4 (LTS, local mode) | ингест (Structured Streaming) + батч-джобы |
| Airflow | 3.0.2 | data-aware оркестрация (assets) — профиль `orchestration` |
| Prometheus / Pushgateway / Grafana | текущие | метрики и дашборды — профиль `observability` |

**Про образы MinIO:** оригинальные `minio/minio` и `minio/mc` удалены из Docker Hub,
quay.io отдаёт 401 на анонимные пуллы — в `docker-compose.yml` используются проверенные
зеркала: `tobi312/minio:RELEASE.2025-09-07T16-13-09Z` и
`netiedge/minio-mc:RELEASE.2025-01-17T23-25-50Z`; запасной вариант server —
`netiedge/minio:RELEASE.2025-01-20T14-49-07Z`. Тот же приём (зеркало явно в `FROM`,
потому что BuildKit не опирается на `registry-mirrors` демона) применён в
`airflow/Dockerfile` для базового образа Airflow.

Модули кода (Java 17, модуль `migrations` — Java 21; Lombok):
- `generator/` — генератор событий заказов (v1/v2 по контракту из Registry, демо-отказ v3,
  флаг `TRY_INCOMPATIBLE`);
- `ingest/` — Spark Structured Streaming: Kafka → raw (+ invalid), кумулятивные метрики
  в Pushgateway (клиент `simpleclient_pushgateway`);
- `jobs/` — `CreateTables`, `CleanJob` (MERGE), `AggJob` (DQ-шлюз + аудит в `ops.dq_runs`),
  `MaintenanceJob` (компакция + expire_snapshots + orphan files), пакет `dq/` с юнит-тестами;
- `migrations/` — прогонщик миграций Flyway (схема `ops`); схему `public`, где живут
  метаданные JDBC-каталога Iceberg, не трогает.

Конфигурация всех модулей — через `application.properties` в classpath + переопределение
переменными окружения. Дефолтов в коде нет: отсутствующий ключ — ошибка старта с именем
ключа (см. раздел «Конфигурация»).

Скрипты (`scripts/`), SQL (`sql/`), DAG-и (`airflow/dags/`), наблюдаемость
(`observability/`), CI (`.gitlab-ci.yml`), C4-диаграммы (`docs/c4/`).

## Слои и таблицы

| Слой | Таблица | Кто пишет |
|---|---|---|
| raw | `iceberg.raw.orders` (+ `iceberg.raw.orders_invalid`) | Spark Structured Streaming |
| clean | `iceberg.clean.orders` | Spark CleanJob (MERGE) |
| agg | `iceberg.agg.daily_revenue` | Spark AggJob (после DQ-шлюза) |
| ops (PostgreSQL) | `ops.dq_runs`, `ops.ingest_watermarks` | Flyway (схема), AggJob (аудит) |

Имена каталогов: внутри Spark каталог называется `lakehouse` (регистрируется джобами),
в Trino — `iceberg` (по имени `trino/etc/catalog/iceberg.properties`). Не перепутать при
ручных запросах.

## Что требуется

Только Docker (Docker Compose v2, Docker Engine 27+ — используется и `docker compose`,
и `docker exec` в скриптах). Ресурсы: ~7 ГБ RAM на ядро стека; профили `observability` и
`orchestration` добавляют ~2 ГБ. Сводка «что выключить, чтобы уложиться в 8 ГБ» — ниже.
Java/Maven локально не нужны: сборка идёт внутри Docker-образов, юнит-тесты DQ
прогоняются прямо при сборке.

## Конфигурация

Единственный источник дефолтов — `application.properties` каждого модуля. Переменные
окружения переопределяют свойства сверху; если значения нет ни там, ни там — приложение
не стартует и в ошибке назван ключ. Ключевые переменные (дефолты — в properties):

- `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `SCHEMA_REGISTRY_URL`, `SCHEMA_REGISTRY_SUBJECT`
- `EVENT_INTERVAL_MS`, `INVALID_EVERY`, `V2_EVERY`, `TRY_INCOMPATIBLE`
- `SPARK_MASTER`, `CHECKPOINT_DIR`
- `ICEBERG_JDBC_URI`, `ICEBERG_JDBC_USER`, `ICEBERG_JDBC_PASSWORD`, `ICEBERG_WAREHOUSE`
- `S3_ENDPOINT`, `S3_REGION`, `S3_PATH_STYLE`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`
- `PUSHGATEWAY_URL`
- `DQ_NULLABILITY_THRESHOLD`, `DQ_DUP_THRESHOLD`, `DQ_VOLUME_JUMP_THRESHOLD`
- `MAINTENANCE_RETENTION_DAYS`, `AGG_WINDOW_DAYS`
- `DB_JDBC_URI`, `DB_USER`, `DB_PASSWORD` (модуль миграций)
- `AIRFLOW__API_AUTH__SIMPLE_AUTH_MANAGER__ADMIN_PASSWORD` (сервис `airflow` — пароль
  входа в UI, минимум 8 символов)

## Порядок запуска

**Шаг 1.** Поднять ядро стека (первый раз — сборка образов, 5–15 мин):
```bash
docker compose up --build -d
```
Порядок старта управляется `depends_on`: `minio` → `minio-init` → `catalog-db` →
`db-migrations` (схема `ops`) → `tables-init` (идемпотентное создание таблиц Iceberg) →
`kafka` → `schema-registry-init` (топик `_schemas`, compacted) → `schema-registry` →
`generator` и `spark-ingest`.
Лог брокера Kafka живёт на volume `kafka-data`: пересоздание контейнера `kafka`
не сбрасывает offsets и не рассинхронизирует чекпойнты ингеста.

**Шаг 2.** Подождать готовности Trino (1–2 мин после старта), затем:
```bash
bash scripts/stage1_demo.sh            # демо этапа 1: Iceberg + time travel
```
или
```bash
& "C:\Program Files\Git\bin\bash.exe" scripts/stage1_demo.sh
```
**Шаг 3.** Энд-ту-энд: генератор уже пишет в Kafka; джобы чистят и агрегируют:
```bash
sh scripts/e2e_demo.sh
```
или
```bash
& "C:\Program Files\Git\bin\bash.exe" scripts/e2e_demo.sh
```
**Шаг 4.** Хаос-тесты и остальное (каждый — самодостаточный):
```bash
sh scripts/chaos_ingest_restart.sh    # exactly-once: kill ингеста → рестарт → дублей нет
```
```bash
sh scripts/chaos_catalog_kill.sh      # отказ каталога: стоп → бэкап → восстановление
```
```bash
sh scripts/schema_evolution_demo.sh   # эволюция схемы v1 → v2 без миграции данных
```
или
```bash
& "C:\Program Files\Git\bin\bash.exe" scripts/chaos_ingest_restart.sh
```
```bash
& "C:\Program Files\Git\bin\bash.exe" scripts/chaos_catalog_kill.sh
```
```bash
& "C:\Program Files\Git\bin\bash.exe" scripts/schema_evolution_demo.sh
```
**Шаг 5.** (опционально) Оркестрация и наблюдаемость:
```bash
docker compose --profile orchestration up -d airflow   # UI: http://localhost:8088
docker compose --profile observability up -d           # Grafana: 3000, Prometheus: 9090
```
Логин в Airflow UI — `admin`; пароль задаётся переменной
`AIRFLOW__API_AUTH__SIMPLE_AUTH_MANAGER__ADMIN_PASSWORD` в `docker-compose.yml`
(минимум 8 символов, см. «Диагностика частых проблем»).

Скрипты POSIX sh, запускаются из любого каталога (сами возвращаются в корень репозитория).

**Airflow 3:** `clean_orders` — cron каждые 10 минут, публикует ассет
`iceberg://clean.orders`; `agg_orders` — срабатывает по ассету (data-aware, не по крону);
`iceberg_maintenance` — ежедневная компакция/retention.

**Наблюдаемость:** `orders_ingest_valid_total` / `orders_ingest_invalid_total` —
кумулятивные итоги с запуска ингеста (Gauge), пуш в Pushgateway после каждого микробатча,
постоянная группировка `job=spark_ingest` (Pushgateway хранит серии до ручного удаления —
группировка по батчу создавала бы утекающие серии). Ошибка пуша не ломает ингест —
наблюдаемость не обязательный канал. Grafana datasource настроен автоматически.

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

```bash
docker --% exec lakehouse-trino trino --execute "SELECT COUNT(*) FROM iceberg.raw.""orders$files"""
```

Механика time travel: `stage1_demo.sh` захватывает `snapshot_id` из метатаблицы
`orders$snapshots` после первого пакета и подставляет литералом в `FOR VERSION AS OF`
(в Trino 484 — литеральный snapshot id, см. `docs/verification_report_v2.1.0.md`).

Юнит-тесты DQ-шлюза (`jobs/src/test/.../dq/DqGatewayTest.java`) запускаются автоматически
при сборке образа `spark-jobs` — отдельно ничего запускать не нужно.

### Быстрая проверка живого стенда без скриптов

Ингест коммитит батч примерно каждые 10 секунд, поэтому счётчик raw растёт на глазах,
а в метатаблице снапшотов копится история `append`-коммитов. На PowerShell проверено
такими командами (SQL — в двойных кавычках, идентификатор метатаблицы — в экранированных):

```bash
docker --% exec lakehouse-trino trino --execute "SELECT COUNT(*) FROM iceberg.raw.orders"
docker --% exec lakehouse-trino trino --execute "SELECT snapshot_id, committed_at, operation FROM iceberg.raw.\"orders$snapshots\""
docker --% exec lakehouse-trino trino --execute "SELECT COUNT(*) FROM iceberg.raw.orders FOR VERSION AS OF <snapshot_id_из_списка>"
```

Ожидание: счётчик растёт между запусками; в `$snapshots` — снапшоты примерно каждые 10 с
с операцией `append`; запрос `FOR VERSION AS OF` по самому раннему снапшоту возвращает
заметно меньшее число строк, чем текущий счётчик, — состояние таблицы на тот момент,
без копий данных и DELETE.

Аудит DQ-прогонов — в PostgreSQL-каталоге:
```bash
docker exec -i lakehouse-catalog-db psql -U trino -d iceberg -c "SELECT * FROM ops.dq_runs ORDER BY run_at DESC LIMIT 10"
```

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

## Диагностика частых проблем

- **Trino не отвечает после старта** — подождите 1–2 минуты; проверить:
  `docker exec -i lakehouse-trino trino --execute "SELECT 1"`.
- **`failed to resolve reference "docker.io/mini-lakehouse/..."` / `not found`** —
  `mini-lakehouse/*` — локальные образы, собираются из Dockerfile'ов модулей. Команда
  `docker compose pull` умеет только скачивать готовые образы из реестра — для
  локальных модулей она не нужна. Запускать `docker compose up -d --build`.
- **`failed commit on ref "layer-sha256:..."` / unexpected commit digest** — слой образа
  побился при пулле или в локальном кэше. Обычно помогает повторный
  `docker compose pull` и `docker rmi <образ>` с рестартом Docker Desktop. Если падает
  всегда на зеркале MinIO — слой побит у зеркала: перейти на запасной вариант
  из комментария в `docker-compose.yml`.
- **`offset was changed from X to Y, some data may have been missed` в ингесте** —
  чекпойнты ингеста и лог Kafka разъехались: чекпойнт помнит позицию, которой в топике
  уже нет (Kafka пересоздавался без volume при живых чекпойнтах). В текущей версии
  compose данные брокера на volume `kafka-data` — пересоздание контейнера Kafka
  offsets не теряет. Если ошибка всплыла на старом стенде (до этой правки) — только
  согласованный сброс: `docker compose down -v` и `docker compose up -d --build`
  (чекпойнты и Kafka родятся заново вместе). Не выключайте `failOnDataLoss` — он молча
  скрывает потерю данных и обесценивает exactly-once демо.
- **`execvpe(/bin/bash) failed` при запуске `bash scripts/...` из PowerShell** —
  PowerShell передал команду в WSL, а в WSL-дистрибутиве нет `/bin/bash`
  (не установлен или минимальный). Чинить WSL не обязательно: запускайте через
  Git Bash — `& "C:\Program Files\Git\bin\bash.exe" scripts/stage1_demo.sh`.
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
  ```bash
  docker --% exec lakehouse-trino trino --execute "SELECT snapshot_id, committed_at, operation FROM iceberg.raw.\"orders$snapshots\""
  ```
- **Скрипты пишут про «catalog not found»** — проверьте, что используете каталог
  `iceberg` (Trino), а не `lakehouse` (это имя только внутри Spark-джобов).
- **Генератор падает с 409** — не падает: отказ несовместимой v3 перехватывается и
  логируется (демонстрация контракта). Управляется переменной `TRY_INCOMPATIBLE`.
- **Airflow 3: вход в UI даёт 401 Invalid credentials (admin/admin не подходит)** —
  сервис `airflow` работает с SimpleAuthManager (не FAB), поэтому переменные
  `_AIRFLOW_WWW_USER_*` в compose игнорируются (строка «Skipping user creation as auth
  manager different from Fab» в логах — норма). Пароль задаётся переменной
  `AIRFLOW__API_AUTH__SIMPLE_AUTH_MANAGER__ADMIN_PASSWORD` (секция именно `api_auth`,
  старый префикс `AIRFLOW__SIMPLE_AUTH_MANAGER__*` не работает). Важно: пароль должен
  быть не короче 8 символов — короткий SimpleAuthManager молча отвергает и генерирует
  случайный, который лежит в файле внутри контейнера:
  `docker exec lakehouse-airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated`.
  После правки env —
  `docker compose --profile orchestration up -d --force-recreate airflow`.
- **Сборка образа airflow падает на `curl https://download.docker.com/...`** — зеркала
  `registry-mirrors` в `daemon.json` действуют только на пуллы демона, а BuildKit
  резолвит базовый образ сам и на зеркала не опирается. Два исправления (внесены в
  `airflow/Dockerfile`): базовый образ явно через зеркало
  (`FROM dockerhub.timeweb.cloud/apache/airflow:...`; запасной — `dh-mirror.gitverse.ru`)
  и установка docker CLI из репозитория Debian
  (`apt-get install -y --no-install-recommends docker.io`) вместо архива с
  `download.docker.com` — демона внутри контейнера не нужно, CLI достаточно для работы
  через проброшенный `/var/run/docker.sock`. Первая пересборка после правок:
  `docker compose --profile orchestration build --no-cache airflow`.
- **Дубли после рестарта ингеста** — проверьте, что volume `checkpoints` не удалён
  (`docker compose down -v` удаляет данные; для чистого эксперимента это ожидаемо).

## Pet vs промышленное решение

| На стенде | В проде |
|---|---|
| Docker Compose | Kubernetes + Spark-on-K8s |
| MinIO, один узел | Реальный S3 (или Ceph), HA-каталог |
| local[*] Spark | Кластер Spark, автоскейлинг |
| single-node Kafka (KRaft) | Мультиброкерный кластер |
| standalone Airflow, sqlite, SimpleAuthManager | HA Airflow, PostgreSQL-метабаза, FAB/OAuth |
| демо-креды в properties/compose | Секреты в vault/KMS |
| базовый RBAC | SSO/LDAP, row-level security |

## C4-диаграммы

`docs/c4/` — контекст (C1), контейнеры (C2), компоненты (C3). PlantUML + C4-PlantUML.
