# Версии каркаса

## v2.7.8 — 2026-12-06 (фикс региона S3FileIO: ключ client.region вместо s3.region)

- tables-init после фикса java17-тега (v2.7.7) дошёл до коммита метаданных
  и упал: Unable to load region from any of the providers (AWS SDK v2,
  S3FileIO.newOutputFile -> JdbcTableOperations.doCommit). До этого места
  джоб прошёл чисто: Spark 3.5.1, Java 17.0.10, JDBC-каталог подключился.
- Причина: конфиг задавал регион ключом s3.region — у S3FileIO из
  iceberg-aws-bundle регион читается ТОЛЬКО из client.region (свойство
  AWS-клиента). Подтверждено issue apache/iceberg#7749 — идентичная ошибка
  с MinIO, ответ мейнтейнера: "the correct one is client.region".
  s3.region — родной ключ Trino, в Spark-конфиге игнорируется.
- Исправление: SparkBootstrap.java (jobs) и KafkaToIceberg.java (ingest) —
  spark.sql.catalog.*.s3.region -> *.client.region. Env-вариант
  S3_REGION=us-east-1 в ingest сохранён. Trino не тронут: его
  s3.region=us-east-1 в iceberg.properties корректен на уровне Trino.
- В javadoc SparkBootstrap добавлено пояснение о различии ключей.
- Граница: реальный прогон за пользователем; контрольная точка —
  docker compose up --build -d, ожидание tables-init exit 0.

## v2.7.7 — 2026-12-06 (фикс UnsupportedClassVersionError: класс 61.0 против рантайма 55.0)

- tables-init после фикса --class (v2.7.6) дошёл до загрузки класса и упал:
  UnsupportedClassVersionError — CreateTables собран под Java 17 (61.0),
  рантайм понимает максимум 55.0 (Java 11). Диагноз по паре чисел в трейсе.
- Причина: в v2.7.5 ошибочно принято, что дефолтный тег apache/spark:3.5.1
  несёт Java 17 — фактически дефолт несёт Java 11; Java 17 в линейке 3.5.x
  живёт только в суффиксированных тегах.
- Исправление: в обоих Dockerfile (ingest, jobs) базовый образ зафиксирован
  как apache/spark:3.5.1-scala2.12-java17-ubuntu. Тег подтверждён каталогом
  3.5.1/scala2.12-java17-ubuntu в официальном репозитории apache/spark-docker.
- scala2.12 согласован с iceberg-артефактами 3.5_2.12 в обоих помах.
- Комментарии Dockerfile переписаны под факт (Java 11 в дефолтном теге).

## v2.7.6 — 2026-12-06 (фикс запуска tables-init по живому docker compose)

- Первая сборка стеков прошла: зеркала MinIO скачались, Kafka/catalog-db healthy.
  Падение tables-init (exit 1) — две проблемы запуска Spark-джоба, обе до первой
  строки Java-кода:
  1) jobs/Dockerfile: ENTRYPOINT передавал путь jar, а класс com.example.jobs.CreateTables
     (из compose command) шёл ПОСЛЕ jar — по синтаксису spark-submit это аргументы
     приложения, а не --class. Shade-джарник без ManifestResourceTransformer ->
     в манифесте нет Main-Class -> "no main class" -> exit 1 всегда.
  2) Оба Dockerfile (jobs, ingest): exec-форма ENTRYPOINT/CMD НЕ подставляет ${ENV}
     (подстановка только в shell-форме) — spark-submit получал литерал ${SPARK_MASTER}.
- Фикс: ENTRYPOINT = голый spark-submit; CMD = [--driver-memory, --class, jar].
  compose tables-init command: ["--driver-memory","1g","--class",
  "com.example.jobs.CreateTables","/opt/spark-jobs/jobs.jar"].
  Флаг --master удалён из обоих Dockerfile: код сам читает SPARK_MASTER из окружения
  и передаёт в SparkSession.builder().master(...) — флаг избыточен, а в exec-форме
  был бы литералом.
- Профилактика: mem_limit tables-init 1g -> 1536m (driver-memory 1g + JVM overhead
  в контейнере 1g — реальный риск OOM-kill). spark-jobs 2g оставлен.
- Граница: JDK/Docker в среде верификации нет; реальный docker compose up —
  контрольная точка за пользователем. При повторном падении таблицы —
  docker logs lakehouse-tables-init.

## v2.7.5 — 2026-12-06 (переход с bitnami/spark на apache/spark + Java 17)

- Docker-пуллы пользователя показали: зеркала MinIO (tobi312/minio,
  netiedge/minio-mc) скачались успешно — фикс v2.7.4 работает. Новое падение:
  bitnami/spark:3.5.1 not found — Bitnami удалил все версионированные теги из
  docker.io/bitnami ещё 2025-09-29; старые образы переехали в замороженный
  архив bitnamilegacy (без обновлений). Затронуты Dockerfile ingest и jobs
  (генератор на temurin:21-jre — не затронут).
- Исправление 1: FROM apache/spark:3.5.1 (официальный образ) в обоих
  Dockerfile; путь spark-submit /opt/bitnami/spark/bin -> /opt/spark/bin.
- Исправление 2 (поймано заранее, до первого старта): Spark 3.5.x поддерживает
  только Java 8/11/17; внутри apache/spark:3.5.x JDK 17. Jar-ники собирались с
  target 21 и упали бы UnsupportedClassVersionError. Понижение
  maven.compiler.source/target до 17 в pom ingest и jobs (generator остаётся
  21 — рантайм temurin:21-jre).
- Скан всех Java-файлов на конструкции Java 18+ (record/sealed,
  pattern-switch, SequencedCollection, ScopedValue, виртуальные потоки,
  StringTemplate): не найдено — target 17 безопасен.
- Правки v2.7.4 (не доложившей по битой ссылке) накатаны в v2.7.5: compose на
  зеркалах Docker Hub tobi312/minio:RELEASE.2025-09-07T16-13-09Z и
  netiedge/minio-mc:RELEASE.2025-01-17T23-25-50Z (quay.io отдаёт 401 на
  анонимные пуллы с 2026-10; теги подтверждены списками Docker Hub).
- Упоминания bitnami в Dockerfile-комментариях описывают саму миграцию — намеренно.

## v2.7.3 — 2026-12-06 (фикс compose: MinIO-образы)

- docker compose up поймал not found для minio/minio и minio/mc. Диагноз из
  двух частей: (1) репозитории minio/minio и minio/mc удалены из Docker Hub
  целиком (2026-09, после архивации проекта) — API отдаёт 404, это не сеть и
  не опечатка; (2) теги в compose были неверны с самого начала: реальный релиз
  minio того дня RELEASE.2025-09-07T16-13-09Z (у нас был несуществующий
  16-31-10Z), последний mc RELEASE.2025-08-13T08-35-41Z (18-01-47Z тоже не
  существовала никогда).
- Исправление: оба образа переведены на quay.io/minio/... (исторические образы
  живы там; туда же пересадили CI Apache Iceberg и Gravitino). В compose
  добавлен комментарий с запасными зеркалами на Docker Hub:
  tobi312/minio:RELEASE.2025-09-07T16-13-09Z (server) и
  netiedge/minio-mc:RELEASE.2025-01-17T23-25-50Z (mc; alias set совместим).
  Оговорка: по сообщениям сообщества, с 2026-10 анонимные пуллы с quay.io
  иногда отдают unauthorized — тогда меняем две строки на зеркала.
- Проверено: YAML парсится, ровно 14 сервисов, остальные образы compose не
  тронуты (prom/pushgateway:1.11.0 и prom/prometheus:3.2.1 подтвердились в
  живом прогоне пользователя — комендант запустил пуллы успешно).

# Версии каркаса

## v2.7.2 — 2026-12-06 (фикс юнит-теста DQ по реальному Maven-прогону)

- Компиляция jobs впервые прошла чисто (11 исходников) — реактор дошёл до
  surefire. Первый тест-фолл логики: DqGatewayTest.mockitoSmoke_rulesListImmutable
  падал с NPE на строке стаббинга: when(spy.allPassed(any())) РЕАЛЬНО вызывает
  метод на spy, any() даёт null, allPassed(null) доходит до results.stream()
  (DqGateway.java:40) -> NullPointerException. Смоук-тест подорвал сам себя.
- Исправление: стаббинг переведён на do-семейство —
  doCallRealMethod().when(gateway).allPassed(any());
  семейство do* не вызывает реальный метод при стаббинге и не пишет
  стаббинг-вызов в историю, поэтому verify(times(1)) остаётся корректным.
- Остальные 4 теста DqGatewayTest стаббинг на spy не используют — не затронуты.
- Граница: JDK в среде верификации нет, тесты не прогонялись; контрольная
  точка — mvn clean install на jobs, ожидание 5/5 зелёных.


## v2.6.1 — 2026-12-06 (фикс компиляции ingest по реальному Maven-прогону)

- Первый реальный прогон сборки поймал две ошибки компиляции в KafkaToIceberg.java:
  1) from_json(col, jsonSchemaDdl()) — строка вместо StructType; исправлено на
     StructType.fromDDL(jsonSchemaDdl()) (+ импорт org.apache.spark.sql.types.StructType);
  2) .trigger(processingTime("10 seconds")) — метод Trigger.ProcessingTime вызывался
     без класса-владельца; исправлено на Trigger.ProcessingTime + импорт
     org.apache.spark.sql.streaming.Trigger.
- Комментарий в ingest приведён в соответствие с фактом: контракт из Registry
  логируется для мониторинга, DDL парсинга фиксирован в jsonSchemaDdl() (поля v2
  допускают null, совместимо с v1).
- Скан всех Java-модулей: паттернов from_json со строкой и trigger-хелперов без
  Trigger больше нигде нет. Компиляция генератора подтверждена пользователем (4/4
  тестов после фикса v2.6.0 не проверялись в этот прогон — модуль ingest собирался
  отдельно; после замены файла ожидается сборка ingest).

## v2.6.0 — 2026-12-06 (фикс по первому живому прогону пользователя)

- Первая реальная локальная сборка (mvn clean install) дошла до юнит-тестов и
  нашла баг: EventFactory.base() возвращала неизменяемую Map.of(...), а next()
  (v2-поля) и nextNullAmount() (amount=null) вызывали на ней put() ->
  UnsupportedOperationException. Тесты v2EventAddsContractFields и
  nullAmountEventIsValidJsonWithNull падали: 2 errors из 4.
- Исправление минимальное: base() возвращает изменяемую копию
  new HashMap<>(Map.of(...)). put() легален; null добавляется после создания
  карты (в Map.of передавать null нельзя — сценарий null-amount сохранён).
- Скан всех Java-модулей на паттерн "Map.of + put" — встречается только в
  EventFactory, других вхождений нет.
- Дополнительно внутрь архива: расширенный README (полная инструкция:
  назначение, архитектура, состав, запуск, тестирование, диагностика) и
  docs/interview_prep.txt (44 вопроса senior-уровня с ответами).
- Граница: фикс проверен статически (баланс скобок без комментов/строк,
  отсутствие null в Map.of, единственность паттерна), но в среде верификации
  JDK нет — контрольный mvn clean install за пользователем.


## v2.5.1 — 2026-12-06 (одиннадцатый полный проход: новые зоны верификации)

- Первый проход без единого исправления кода: 89 автопроверок, 0 реальных
  дефектов. Все зоны предыдущих проходов подтверждены повторно.
- Новые зоны этого прохода (все PASS):
  1. Порты: соответствие compose (3000/8080/8081/8088/9000/9001/9090) разделу
     «Порты» README — полный набор.
  2. .env: каждый ключ используется минимум в двух местах (определение +
     применение) — неиспользуемых нет.
  3. observability: prometheus.yml скрейпит pushgateway:9091 и trino:8080
     (метрики джобов идут через Pushgateway — целевые эндпоинты у
     generator/ingest не предусмотрены дизайном); Grafana datasource
     подключён к Prometheus.
  4. Скрипты по содержанию: e2e_demo (raw/clean/agg), chaos_ingest_restart
     (kill lakehouse-spark-ingest -> up -d spark-ingest -> сравнение дублей),
     schema_evolution_demo (демонстрация v2), maintenance_demo (optimize/expire).
  5. jobs-модуль: CleanJob — MERGE INTO по order_id; AggJob — DQ-шлюз с
     fail-веткой; MaintenanceJob — expire/snapshot-операции.
  6. DAG-и: clean с расписанием, agg asset-based, maintenance непустой.
  7. Dockerfiles: Java 21 во всех трёх модулях; драйвер PostgreSQL в
     plugin/iceberg у Trino.
  8. RBAC: engineer и сервис-пользователь trino — owner:true на трёх уровнях
     (владение даёт полные права); analyst — только SELECT на agg.
  9. Генератор: контракты v1/v2 регистрируются через registerV1/registerV2,
     в2-события выпускаются по счётчику v2Every.
- Сняты 8 ложных срабатываний чекеров (проверено по факту, код не тронут):
  RBAC owner-семантика, порты README в текстовом формате, отсутствие
  agg-таблицы в stage1_part2.sql (agg создаёт AggJob, демо SQL делает
  ad-hoc аналитику), имена Prometheus-джобов, регистрация схем через
  методы, механизм рестарта в chaos-скрипте, ожидаемое число Java-файлов
  (20), io-impl в KafkaToIceberg (без отдельного SparkBootstrap в ingest).
- Отчёт: docs/verification_report_v2.5.1.md.

## v2.5.0 — 2026-12-06 (десятый полный проход верификации)

- README: восстановлена утраченная при переработке секция «Этапы»
  (6 чекбоксов, все этапы завершены).
- README: ссылка вела на файл отчёта, не сохранившийся при сборке полного
  каркаса (отчёты ранних итераций v1.x в репозитории отсутствуют) —
  перенаправлена на отчёт v2.1.0, где изложена та же причина.
- Контроль перекрёстных ссылок: все ссылки README и VERSIONS ведут на
  существующие файлы (0 битых).
- Сняты ложные сомнения по факту: плейсхолдер снапшота подставляется sed-ом
  в stage1_demo.sh; ingest Dockerfile использует CMD в exec-форме (валидный
  паттерн); package-пути проверены с корректными корнями main/test.

## v2.4.0 — 2026-12-06 (восьмой полный проход верификации)

- БЛОКЕР исправлен: 8 Trino-запросов в 4 демо-скриптах ссылались на каталог
  `lakehouse.` — но это имя каталога только внутри Spark
  (spark.sql.catalog.lakehouse); каталог Trino называется `iceberg`
  (по имени iceberg.properties). Все запросы упали бы с «catalog not found».
  Заменено ровно в Trino-контекстах: chaos_ingest_restart (3), e2e_demo (2),
  maintenance_demo (2), schema_evolution_demo (1). Spark-код не тронут —
  там `lakehouse` корректен.
- Проверено и подтверждено (ложные срабатывания чекера сняты): RBAC-правило
  каталога с allow:true необходимо для доступа к каталогу, ограничение
  «только agg» обеспечено правилами схем/таблиц; warehouse в jobs берётся из
  JobsConfig (s3://lakehouse/warehouse); метрики ingest — реальные счётчики.
- Отчёт: `docs/verification_report_v2.4.0.md`.


## v2.3.0 — 2026-12-06 (седьмой полный проход верификации)

- Блокер 1: config.properties — свойство `access-control.file` не существует;
  по докам Trino — `access-control.config-files`. Без правки RBAC не загружался бы.
- Блокер 2: access-control.json — аналитику был выдан read-only на весь каталог
  iceberg; по постановке — только agg. Переписан по докам (deny-by-default,
  правила на трёх уровнях: каталог/схема/таблица): analyst — SELECT только
  iceberg.agg.*; engineer и сервис-пользователь trino (под ним работают
  CLI-скрипты демо) — полные права.
- Блокер 3 (раскол схем S3 Spark<->Trino): Spark-джобы настраивали hadoop
  `fs.s3a.*` при warehouse `s3://` — HadoopFileIO не резолвит схему `s3://`.
  В SparkBootstrap и KafkaToIceberg добавлен
  `io-impl=org.apache.iceberg.aws.s3.S3FileIO` (iceberg-aws-bundle уже в pom)
  и каталог-скоупед свойства s3.endpoint/path-style-access/access-key-id/
  secret-access-key/region. Схема s3:// теперь согласована у обоих движков.
- Дополнительно: подтверждён по докам Trino 484 обязательный
  `fs.native-s3.enabled=true` (есть в конфиге); обязательные свойства
  Spark-каталога (type=jdbc, uri, extensions IcebergSparkSessionExtensions)
  присутствуют; чекер package<->путь исправлен (учёт префикса модуля).


## v2.2.0 — 2026-12-06 (шестой проход: конфигурация JDBC-каталога по докам)

- Три БЛОКЕРА исправлены (все подтверждены официальной документацией Trino 484,
  раздел Iceberg/metastores):
  1. `iceberg.jdbc-catalog.catalog-warehouse` — такого свойства не существует;
     корректное имя — `iceberg.jdbc-catalog.default-warehouse-dir`. Исправлено.
  2. Отсутствовало обязательное `iceberg.jdbc-catalog.catalog-name` — доки требуют
     минимум четыре свойства (driver-class, connection-url, catalog-name,
     default-warehouse-dir), без них каталог не стартует. Добавлено `iceberg`.
  3. PostgreSQL JDBC-драйвер отсутствовал на classpath плагина iceberg у Trino —
     официальный образ trinodb/trino его не содержит, а JDBC-каталог требует
     драйвер в плагине. Добавлен `trino/Dockerfile` (драйвер 42.7.3 в
     plugin/iceberg); compose собирает собственный образ (`build: ./trino`).
- Проверено и НЕ тронуто: у Spark-модулей (jobs, ingest) драйвер уже входит в
  shade-джарник через pom; генератору драйвер не нужен (только Kafka-продюсер).
- README: строка стека Trino обновлена (собственный образ + драйвер).
- Граница проверки: живой запуск не прогонялся (Docker в среде верификации
  недоступен); первый `docker compose up --build -d` — финальный тест.
- Отчёт: `docs/verification_report_v2.2.0.md`.


## v2.1.0 — 2026-12-06 (полный проход верификации полного каркаса)

- Проверка v2.0.0 (60 файлов, 25 автопроверок): 2 находки.
- БЛОКЕР исправлен: `sql/stage1_part1.sql` использовал клаузу
  `PARTITIONED BY (DAY(created_at))` — для Trino Iceberg-коннектора недопустимо
  (сверено с доками Trino 484: Iceberg создаёт таблицы только через
  `WITH (partitioning = ARRAY[...])`; клауза PARTITIONED BY — синтаксис Spark,
  где она корректна и остаётся в CreateTables.java). Демо упало бы на первом
  CREATE TABLE; критерий этапа 1 был бы провален.
- `.env`: TRINO_URL не использовался стеком — снабжён комментарием
  «для внешнего SQL-клиента (DBeaver/JDBC)».
- `__pycache__`/`.pyc` исключены из архива (мусор компиляции DAG-ов).
- SQL part1/part2 семантически сверён с валидированным v1.3.0: отличается
  только схемой (iceberg.demo вместо shop) и отсутствием колонки status —
  demo-набор внутренне согласован, критерий rows_v1 = 3 сохранён.
- Согласованность имён таблиц (raw.orders / clean.orders / agg.daily)
  проверена по всем Java-модулям, DAG-ам и скриптам — расхождений нет.


## v2.0.0 — 2026-12-06 (полный проект: все 6 этапов одним выпуском)

- Весь проект в одном репозитории: инфраструктура (14 сервисов, профили
  observability/orchestration/tools), Java-модули generator/ingest/jobs
  (Java 21, Lombok), Airflow 3 (3 DAG: clean cron, agg по ассету,
  maintenance), 6 скриптов демо/хаос-тестов, C4-диаграммы, docs.
- Верификация v2.0.0: 52/52 автопроверки, отчёт
  `docs/verification_report_v2.0.0.md`. Найдено и устранено при сборке:
  конфликт каталога «system» из v1.3.0 (файл исключён), дефекты
  KafkaToIceberg (ранний awaitAnyTermination, нулевые метрики), черновой
  фрагмент MaintenanceJob.
- SQL этапа 1 байт-в-байт идентичен валидированному v1.3.0 (проверено diff-ом).
- Граница проверки: Java/Spark не компилировались и не исполнялись в среде
  верификации (Docker недоступен) — первый `docker compose up --build -d`
  на машине пользователя остаётся финальным тестом.

## v1.3.0 — 2026-12-06 (третий проход верификации этапа 1)
- SQL сверён с доками Trino 484 ($snapshots: snapshot_id, summary) — OK.
- Healthcheck MinIO `mc ready local` подтверждён (mc включён в серверный образ).
- CI: DOCKER_HOST/DOCKER_TLS_CERTDIR для DinD, after_script-очистка.
- stage1_demo.sh: независимость от cwd. README: раздел «Порты».

## v1.2.0 — 2026-12-06 (второй проход)
- Лимиты памяти на все сервисы этапа 1 (был только trino). README приведён в соответствие.

## v1.1.0 — 2026-12-06 (первая полная верификация)
- depends_on (healthy/completed), schema-version V0/V1, time travel через литерал,
  summary[total-records], демо на part1/part2 + POSIX sh.

## v1.0.0 — 2026-12-06 (первичный каркас этапа 1)

## v2.6.2 — 2026-12-06

**Исправлено (по реальному прогону `mvn clean install` пользователя):**

1. `RegistryClient.java` — в литерале условия было два бэкслеша (двухсимвольный char-литерал, невалидный Java). Сведено к одинарному escape: литерал совпадает со запрошенной правкой. Соседние ветки экранирования не тронуты.
2. `KafkaToIceberg.java` — `awaitTermination()` (и `start()`) бросают checked-исключения, `main` их не объявлял. Хвост цепочки разделён: `start()` присваивается `StreamingQuery`, `awaitTermination()` обёрнут в try/catch `Exception` с `IllegalStateException` и cause-цепочкой. Перехват выбран шире обеих перегрузок метода (с таймаутом бросает и TimeoutException, и StreamingQueryException) — компиляция не зависит от локальной перегрузки.
3. Добавлен импорт `StreamingQuery`.

**Граница проверки:** Java не компилировался в среде верификации; фикс проверен статически (численный подсчёт бэкслешей в литералах, баланс скобок, наличие импортов). Контрольная точка — локальный `mvn clean install`.

## v2.7.0

Миграция модуля jobs под актуальный API Iceberg 1.9.2 — по логу реальной сборки пользователя
(mvn clean install, модуль jobs, 6 ошибок компиляции).

Исправления:
1. MaintenanceJob: класс RewriteDataFilesActionResult существовал только до Iceberg 0.14 —
   заменён на RewriteDataFiles.Result (метод rewrittenDataFilesCount() есть на Result).
2. MaintenanceJob: SparkActions.removeOrphanFiles(Table) в 1.x переименован —
   теперь SparkActions.deleteOrphanFiles(Table) (removeOrphanFiles устарел и удалён).
3. MaintenanceJob: table.newScan().planFiles() возвращает CloseableIterable<FileScanTask>,
   а не CloseableIterable<DataFile>; счётчик файлов считает задачи скана (1 таск = 1 файл данных).
4. AggJob: javac достраивает иерархию типа при ОБЪЯВЛЕНИИ переменной (Row metrics = ...):
   супертип интерфейса Row — scala.Serializable; scala-класс недоступен на compile classpath
   модуля jobs -> "cannot access scala.Serializable". Переписано на цепочку вызовов
   .first().fields() без объявленного типа Row — паттерн, доказанно компилируемый в CleanJob
   (там Row используется только в цепочках и компилируется чисто).
5. jobs/pom.xml: добавлен org.scala-lang:scala-library 2.12.18 (provided) — страховка
   против отсутствия scala-классов на classpath модуля.

Проверки: баланс скобок всех Java-файлов модуля, отсутствие остатков старого API,
ленивое поведение javac воспроизведено рассуждением по факту (CleanJob компилируется,
AggJob падал только на объявленных типах).

## v2.6.3 — 2026-12-06

**Проблема.** Локальная сборка модуля ingest: `mvn clean install` падал с
`KafkaToIceberg.java:[121,23] unreported exception java.util.concurrent.TimeoutException; must be caught or declared to be thrown`.

**Диагноз.** `DataStreamWriter.start()` объявляет `throws TimeoutException` (бросает его, если
активен другой run того же запроса с тем же checkpoint-location, который не удалось
остановить — настраивается `spark.sql.streaming.stopTimeout`). Исправление v2.6.2 закрыло
`awaitTermination()` try/catch-ем, но `start()` остался вне защищённого блока, а `main` не
объявлял throws. Java API `start()` бросает только checked `TimeoutException`;
`StreamingQueryException` от `awaitTermination()` уже перехватывался `catch (Exception)`.

**Исправление.** `public static void main(String[] args) throws Exception` в
`ingest/src/main/java/com/example/ingest/KafkaToIceberg.java` (строка 24): одна декларация
закрывает и `TimeoutException` от `start()`, и любые различия перегрузок `awaitTermination`
между версиями Spark. Структурная проверка: цепочка `StreamingQuery query = ... .start()`
корректна (объявление на строке 85), баланс скобок 0. Скан всех 18 Java-файлов: прочие
risky-вызовы (`http.send` в SchemaRegistrar и PushMetricsClient) уже обёрнуты в try/catch
с `catch (Exception)`, `GeneratorApp.main` уже объявляет `throws Exception`.

**Проверка.** Полный пакет автопроверок PASS (см. docs/verification_report_v2.6.3.md).

## v2.7.1 — фикс AggJob: Row.fields() не существует

**Контекст:** сборка модуля jobs после v2.7.0 упала:
`AggJob.java:[25,29] cannot find symbol: method fields() on interface org.apache.spark.sql.Row`.

**Диагноз:** дефект фикса v2.7.0 — при обходе проблемы ленивой загрузки Scala-классов
был использован несуществующий в Java API метод `Row.fields()` (перепутан Scala-стиль
`schema().fields()` с Java API).

**Исправление:** минимальное — результат `first()` присваивается переменной `Row`,
значения колонок достаются через `get(0)`/`get(1)`; добавлен импорт
`org.apache.spark.sql.Row`; null-гварды и логика DQ-шлюза не изменены.

**Проверено:** `.fields()` в модуле не осталось; баланс скобок 0 (литерал-aware);
регрессии v2.6.x и v2.7.0 на месте; scala-library 2.12.18 в pom.
**Граница:** JDK в среде верификации нет — компиляция не выполнялась, контрольная
точка за локальным прогоном `mvn clean install`.
