package com.example.jobs.dq;

import java.util.ArrayList;
import java.util.List;

/**
 * Шлюз качества данных перед публикацией agg.
 * Проверки (правила — конфигурация, не код бизнес-логики):
 *  - nullability ключевых полей (order_id, amount) = 0
 *  - доля дублей после MERGE <= 1%
 *  - скачок объёма записей за интервал <= 300% (сигнал битого ингеста)
 * Провал любой проверки -> agg НЕ публикуется, алерт (метрика DQ_FAILED).
 */
public class DqGateway {

    private final List<DqRule> rules;

    public DqGateway(List<DqRule> rules) {
        this.rules = List.copyOf(rules);
    }

    /** Все проверки применяются к snapshot'у данных; прогон — до любой записи в agg. */
    public List<DqResult> evaluate(DqInput input) {
        List<DqResult> results = new ArrayList<>();
        for (DqRule rule : rules) {
            double actual = switch (rule.getName()) {
                case "nullability_ratio" -> input.getNullabilityRatio();
                case "dup_ratio" -> input.getDupRatio();
                case "volume_jump_ratio" -> input.getVolumeJumpRatio();
                default -> throw new IllegalArgumentException("Неизвестное DQ-правило: " + rule.getName());
            };
            results.add(actual <= rule.getThreshold()
                    ? DqResult.ok(rule, actual)
                    : DqResult.fail(rule, actual, "порог=" + rule.getThreshold()));
        }
        return results;
    }

    public boolean allPassed(List<DqResult> results) {
        return results.stream().allMatch(DqResult::isPassed);
    }
}
