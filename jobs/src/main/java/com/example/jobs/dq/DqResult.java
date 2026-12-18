package com.example.jobs.dq;

import lombok.Value;

/** Результат проверки: пройдена/провалена, фактическое значение, порог, сообщение. */
@Value
public class DqResult {
    String ruleName;
    boolean passed;
    double actualValue;
    double threshold;
    String message;

    /** Фабрика успешного результата: порог берётся из правила. */
    public static DqResult ok(DqRule rule, double actual) {
        return new DqResult(rule.getName(), true, actual, rule.getThreshold(),
                rule.getName() + ": OK (" + actual + ")");
    }

    /** Фабрика провала с детализацией причины. */
    public static DqResult fail(DqRule rule, double actual, String detail) {
        return new DqResult(rule.getName(), false, actual, rule.getThreshold(),
                rule.getName() + ": FAIL " + detail);
    }
}
