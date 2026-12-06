package com.example.jobs.dq;

import lombok.Value;

/** Результат проверки: пройдена/провалена, фактическое значение, сообщение. */
@Value
public class DqResult {
    String ruleName;
    boolean passed;
    double actualValue;
    String message;

    public static DqResult ok(DqRule rule, double actual) {
        return new DqResult(rule.getName(), true, actual, rule.getName() + ": OK (" + actual + ")");
    }

    public static DqResult fail(DqRule rule, double actual, String detail) {
        return new DqResult(rule.getName(), false, actual, rule.getName() + ": FAIL " + detail);
    }
}
