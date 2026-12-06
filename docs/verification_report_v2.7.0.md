# Отчёт верификации v2.7.0

Дата: 2026-12-06. Триггер: реальная сборка пользователя (mvn clean install, модуль jobs).

## Найденные дефекты (все подтверждены логом javac)

| # | Файл | Дефект | Исправление |
|---|------|--------|-------------|
| 1 | MaintenanceJob:30 | RewriteDataFilesActionResult устарел (удалён в Iceberg 1.x) | RewriteDataFiles.Result |
| 2 | MaintenanceJob:35 | rewrittenDataFilesCount() нет на старом типе | есть на RewriteDataFiles.Result |
| 3 | MaintenanceJob:40 | SparkActions.removeOrphanFiles(Table) удалён | deleteOrphanFiles(Table) |
| 4 | MaintenanceJob:52 | planFiles() возвращает CloseableIterable<FileScanTask> | генерик заменён, счёт по таскам |
| 5 | AggJob:20/28 | cannot access scala.Serializable при объявлении Row | цепочка .first().fields(), без объявленного Row |
| 6 | jobs/pom.xml | scala-классы недоступны модулю | scala-library 2.12.18 (provided) |

## Механизм ошибки AggJob (для истории)

javac загружает классы лениво: при объявлении переменной с типом Row достраивается
полная иерархия (супертип Row — scala.Serializable), а при доступе к методу, найденному
в самом Row (getLong), супертипы не требуются. Поэтому CleanJob (только цепочки вызовов)
компилируется чисто, а AggJob (объявленная Row) падал. Исправление уходит от объявления
типа и дополнительно ставит scala-library в pom как страховку.

## Граница проверки

Java в среде верификации не компилировался (JDK нет): правки проверены статически —
соответствие API Iceberg 1.9.2 по его интерфейсам, баланс скобок, отсутствие остатков
старого API, консистентность импортов. Контрольная точка — mvn clean install у пользователя.
