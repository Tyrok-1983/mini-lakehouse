# Отчёт верификации v2.1.0 (полный проход по каркасу v2.0.0, 2026-12-06)

## Методика
Пятый проход, первый — по полному каркасу (все 6 этапов): статический
анализ всех 60 файлов. Спорные места сверены с официальной документацией
Trino 484 (connector/iceberg: CREATE TABLE syntax, $snapshots, COMMENT).

## Результаты
| # | Проверка | Результат |
|---|---|---|
| 1 | YAML: compose, gitlab-ci, prometheus, grafana-datasource | OK |
| 2 | mem_limit у всех сервисов compose | OK |
| 3 | depends_on: completed_successfully не на долгоживущих сервисах | OK |
| 4 | sh -n всех 6 скриптов | OK |
| 5 | py_compile всех 3 DAG-ов (Airflow 3, assets) | OK |
| 6 | XML: pom.xml x3 | OK |
| 7 | JSON access-control.json | OK |
| 8 | SQL part1: CREATE TABLE syntax | НАЙДЕНО И ИСПРАВЛЕНО (блокер: PARTITIONED BY -> WITH (partitioning=ARRAY[...])) |
| 9 | SQL part1: COMMENT на таблице (доки: поддерживается) | OK |
| 10 | SQL part2: rows_v1, placeholder, summary['total-records'] | OK |
| 11 | SQL: скрытое партиционирование (part1, обе таблицы пайплайна) | OK |
| 12 | SQL vs v1.3.0: семантическая сверка | OK (отличия только схема/комментарии, статусная колонка согласованно удалена) |
| 13 | container_name ↔ docker exec во скриптах | OK |
| 14 | Топики (orders.events) согласованы по коду | OK |
| 15 | .env: все переменные используются/задокументированы | НАЙДЕНО И ИСПРАВЛЕНО (TRINO_URL) |
| 16 | Заглушки/TODO/FIXME | Не найдены |
| 17 | Java: package ↔ путь, 20 файлов | OK |
| 18 | README ↔ compose: порты | OK |
| 19 | VERSIONS.md: история v1.0.0 -> v2.1.0 | OK |
| 20 | C4: 3 диаграммы в docs/c4 | OK |
| 21 | Таблицы raw.orders/clean.orders/agg.daily согласованы по модулям | OK |
| 22 | __pycache__/pyc в архиве | НАЙДЕНО И ИСПРАВЛЕНО (исключены) |
| 23 | iceberg.properties: warehouse настроен | OK |
| 24 | .gitignore покрывает pycache | OK |
| 25 | CI: DinD-переменные, after_script-очистка | OK |

## Исправления этого прохода
1. `sql/stage1_part1.sql`: клауза `PARTITIONED BY (DAY(created_at))` заменена
   на `WITH (partitioning = ARRAY['DAY(created_at)'])` — по официальной
   документации Trino 484 Iceberg-коннектор поддерживает только эту форму
   (`PARTITIONED BY` — синтаксис Spark, в CreateTables.java он корректен).
   Без правки демо этапа 1 падало бы на CREATE TABLE.
2. `.env`: TRINO_URL снабжён комментарием о назначении (внешний SQL-клиент).
3. Из состава удалены `__pycache__`/*.pyc (артефакты py_compile).

## Граница проверки
Живой запуск стека не выполнялся: Docker в окружении верификации недоступен,
Java/Spark не компилировался. Первый реальный прогон на машине пользователя —
`docker compose up --build -d`, затем `sh scripts/stage1_demo.sh` (критерий:
rows_v1 = 3) и `sh scripts/e2e_demo.sh`.
