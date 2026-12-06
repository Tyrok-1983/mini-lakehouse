# Verification Report v2.7.1

Зона исправления: AggJob.java (строки 20-27): Row metricsRow + get(0)/get(1),
импорт org.apache.spark.sql.Row; удалён несуществующий вызов .fields().

Проверки (19): AggJob-фикс (5), регрессии прошлых версий (8), compose (14 сервисов,
build ./trino), Trino iceberg.properties (все ключи JDBC-каталога Trino 484),
sh -n по всем 6 скриптам, package<->path по всем 20 Java-файлам (включая тестовые
под src/test/java), литерал-aware баланс скобок, гигиена без TODO/FIXME.

Ложные FAIL, разобранные как дефекты чекера (код не тронут):
- EventFactory: фигурная скобка внутри JSON-литерала сбивала наивный счётчик;
- DqGatewayTest/EventFactoryTest: чекер не знал о src/test/java.

Граница верификации: JDK в среде нет, компиляция не выполнялась.
Контрольная точка: mvn clean install на модулях generator/ingest/jobs.
