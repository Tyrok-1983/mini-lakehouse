package com.example.jobs.dq;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Юнит-тесты DQ-шлюза: пропуск публикации, блокировка по каждому правилу, изоляция снимка правил. */
class DqGatewayTest {

    private final List<DqRule> rules = List.of(
            new DqRule("nullability_ratio", 0.0),
            new DqRule("dup_ratio", 0.01),
            new DqRule("volume_jump_ratio", 3.0));

    /** Все правила пройдены — публикация разрешена. */
    @Test
    void allRulesPassed_publishesAgg() {
        DqGateway gateway = new DqGateway(rules);
        DqInput input = DqInput.builder()
                .nullabilityRatio(0.0).dupRatio(0.002).volumeJumpRatio(1.2).build();
        List<DqResult> results = gateway.evaluate(input);
        assertTrue(gateway.allPassed(results));
    }

    /** Провал nullability блокирует публикацию. */
    @Test
    void nullabilityFailure_blocksPublication() {
        DqGateway gateway = new DqGateway(rules);
        DqInput input = DqInput.builder()
                .nullabilityRatio(0.25).dupRatio(0.0).volumeJumpRatio(1.0).build();
        List<DqResult> results = gateway.evaluate(input);
        assertFalse(gateway.allPassed(results));
        assertTrue(results.stream().filter(r -> !r.isPassed())
                .anyMatch(r -> r.getRuleName().equals("nullability_ratio")));
    }

    /** Доля дублей выше порога — провал. */
    @Test
    void dupRatioOverThreshold_fails() {
        DqGateway gateway = new DqGateway(rules);
        DqInput input = DqInput.builder()
                .nullabilityRatio(0.0).dupRatio(0.15).volumeJumpRatio(1.0).build();
        assertFalse(gateway.allPassed(gateway.evaluate(input)));
    }

    /** Неизвестное имя правила — исключение. */
    @Test
    void unknownRuleName_throws() {
        DqGateway gateway = new DqGateway(List.of(new DqRule("bogus", 1.0)));
        DqInput input = DqInput.builder().nullabilityRatio(0).dupRatio(0).volumeJumpRatio(1).build();
        assertThrows(IllegalArgumentException.class, () -> gateway.evaluate(input));
    }

    /** Шлюз работает со снимком правил: мутация внешнего списка после создания не влияет. */
    @Test
    void rulesSnapshotIsolated() {
        List<DqRule> mutable = new ArrayList<>(List.of(new DqRule("nullability_ratio", 0.0)));
        DqGateway gateway = new DqGateway(mutable);
        mutable.add(new DqRule("dup_ratio", 100.0)); // мутируем внешний список после создания
        DqInput input = DqInput.builder().nullabilityRatio(0).dupRatio(0).volumeJumpRatio(1).build();
        assertEquals(1, gateway.evaluate(input).size());
    }
}
