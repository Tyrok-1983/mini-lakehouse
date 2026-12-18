package com.example.jobs.dq;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Шлюз качества данных перед публикацией agg.
 * Проверки (правила — конфигурация, не код бизнес-логики):
 * nullability ключевых полей = 0, доля дублей &lt;= 1%, скачок объёма &lt;= 300%.
 * Провал любой проверки — agg НЕ публикуется, алерт (DQ_FAILED).
 */
public class DqGateway {

    private final List<DqRule> rules;

    /**
     * Создаёт шлюз с фиксированным набором правил.
     *
     * @param rules список правил; копируется для защиты от внешних изменений
     */
    public DqGateway(List<DqRule> rules) {
        this.rules = List.copyOf(rules);
    }

    /**
     * Применяет все правила к снимку метрик; прогон — до любой записи в agg.
     *
     * @param input снимок метрик за интервал
     * @return по одному результату на каждое правило
     * @throws IllegalArgumentException если имя правила не входит в {@link DqRuleType}
     */
    public List<DqResult> evaluate(DqInput input) {
        List<DqResult> results = new ArrayList<>();
        for (DqRule rule : rules) {
            double actual = switch (DqRuleType.of(rule.getName())) {
                case NULLABILITY_RATIO -> input.getNullabilityRatio();
                case DUP_RATIO -> input.getDupRatio();
                case VOLUME_JUMP_RATIO -> input.getVolumeJumpRatio();
            };
            results.add(actual <= rule.getThreshold()
                    ? DqResult.ok(rule, actual)
                    : DqResult.fail(rule, actual, "порог=" + rule.getThreshold()));
        }
        return results;
    }

    /**
     * Проверяет, что все правила пройдены.
     *
     * @param results результаты {@link #evaluate}
     * @return true, если публикация agg разрешена
     */
    public boolean allPassed(List<DqResult> results) {
        return results.stream().allMatch(DqResult::isPassed);
    }

    /** Известные имена DQ-правил; строки из конфигурации сверяются с enum. */
    private enum DqRuleType {
        NULLABILITY_RATIO, DUP_RATIO, VOLUME_JUMP_RATIO;

        static DqRuleType of(String name) {
            try {
                return DqRuleType.valueOf(name.toUpperCase(Locale.ROOT).replace('-', '_'));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Неизвестное DQ-правило: " + name, e);
            }
        }
    }
}
