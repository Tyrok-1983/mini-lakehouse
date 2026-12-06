# Отчёт верификации v2.6.0 (2026-12-06)

## Триггер
Первый живой прогон пользователя: mvn clean install упал на юнит-тестах
generator — 2 errors из 4 в EventFactoryTest (UnsupportedOperationException
из ImmutableCollections$AbstractImmutableMap.put).

## Диагноз
EventFactory.base() строила карту через Map.of(...) (неизменяемая), после чего
next() (строка 25: v2-поля) и nextNullAmount() (строка 40: amount=null)
вызывали put() -> UnsupportedOperationException.

## Исправление
base() возвращает new HashMap<>(Map.of(...)). put() легален; null добавляется
в изменяемую копию (Map.of null не принимает — сценарий null-amount сохранён).
Скан "Map.of + put" по всем Java-модулям: единственное вхождение.

## Дополнительно в выпуск
- Расширенный README (назначение, архитектура/потоки, состав, запуск,
  тестирование, диагностика, RBAC, порты, ресурсы) — разметка шагов
  приведена к корректному markdown (шаги не заголовки h1), секция
  «Этапы» восстановлена.
- docs/interview_prep.txt — 44 вопроса senior-уровня.

## Контроль
- Баланс скобок EventFactory (без комментов/строк): OK.
- В EventFactoryTest 4 теста: ожидание после замены — 4/4 PASS.
- В среде верификации JDK/Docker нет: компиляция и запуск — за пользователем.
