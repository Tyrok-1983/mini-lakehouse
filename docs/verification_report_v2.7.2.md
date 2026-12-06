# Verification Report v2.7.2

Зона исправления: jobs/src/test/java/com/example/jobs/dq/DqGatewayTest.java
(строка 57): when(spy.allPassed(any())).thenCallRealMethod() ->
doCallRealMethod().when(gateway).allPassed(any()). Причина NPE — Mockito
реально вызывает метод на spy в момент стаббинга через when(); any()
возвращает null; allPassed(null) падает на results.stream() (DqGateway.java:40).

Проверки: фикс на месте (строка 57), when-стаббинг на spy отсутствует,
статик-импорт Mockito.* покрывает doCallRealMethod; регрессии прошлых
фиксов (RegistryClient литерал, KafkaToIceberg throws Exception,
AggJob Row.get, EventFactory изменяемая карта, scala-library в pom);
compose 14 сервисов; Trino JDBC-каталог; RBAC; sh -n 6 скриптов;
py_compile 3 DAG-ов; package<->path; гигиена.

Граница верификации: JDK в среде нет, тесты не прогонялись.
Контрольная точка: mvn clean install на jobs — ожидание 5/5 зелёных тестов.
