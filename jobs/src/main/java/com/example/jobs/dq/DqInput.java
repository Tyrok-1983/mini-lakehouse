package com.example.jobs.dq;

import lombok.Builder;
import lombok.Value;

/** Снимок метрик для шлюза за интервал. */
@Value
@Builder
public class DqInput {
    /** Доля NULL среди ключевых полей (order_id, amount) в новых строках clean. */
    double nullabilityRatio;
    /** Доля дублей order_id в clean после MERGE. */
    double dupRatio;
    /** Отношение объёма новых строк к предыдущему интервалу (1.0 = без изменений). */
    double volumeJumpRatio;
}
