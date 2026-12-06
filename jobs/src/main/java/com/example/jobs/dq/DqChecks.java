package com.example.jobs.dq;

import java.util.List;

/** Правила по умолчанию: пороги читаются из env, не зашиты в код пайплайна. */
public final class DqChecks {

    private DqChecks() { }

    public static List<DqRule> fromEnv() {
        return List.of(
                new DqRule("nullability_ratio", envDouble("DQ_NULLABILITY_THRESHOLD", 0.0)),
                new DqRule("dup_ratio", envDouble("DQ_DUP_THRESHOLD", 0.01)),
                new DqRule("volume_jump_ratio", envDouble("DQ_VOLUME_JUMP_THRESHOLD", 3.0)));
    }

    private static double envDouble(String key, double def) {
        String v = System.getenv(key);
        if (v == null || v.isBlank()) return def;
        return Double.parseDouble(v);
    }
}
