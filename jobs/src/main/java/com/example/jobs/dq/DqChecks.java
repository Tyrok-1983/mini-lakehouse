package com.example.jobs.dq;

import com.example.jobs.AppProperties;

import java.util.List;

/**
 * Правила: пороги читаются из application.properties, переопределяются env
 * (DQ_NULLABILITY_THRESHOLD и др.), в коде не зашиты.
 */
public final class DqChecks {

    private DqChecks() { }

    /** Собирает список правил с порогами из конфигурации. */
    public static List<DqRule> fromProperties() {
        AppProperties p = AppProperties.load();
        return List.of(
                new DqRule("nullability_ratio", p.getDouble("dq.nullability-threshold", "DQ_NULLABILITY_THRESHOLD")),
                new DqRule("dup_ratio", p.getDouble("dq.dup-threshold", "DQ_DUP_THRESHOLD")),
                new DqRule("volume_jump_ratio", p.getDouble("dq.volume-jump-threshold", "DQ_VOLUME_JUMP_THRESHOLD")));
    }
}
