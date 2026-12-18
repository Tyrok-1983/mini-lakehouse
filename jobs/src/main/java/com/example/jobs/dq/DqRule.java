package com.example.jobs.dq;

import lombok.Value;

/** Правило DQ: имя + допустимый порог. Значения — из конфигурации (см. {@link DqChecks}). */
@Value
public class DqRule {
    String name;
    double threshold;
}
