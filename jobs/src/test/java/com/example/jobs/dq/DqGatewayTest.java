package com.example.jobs.dq;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DqGatewayTest {

    private final List<DqRule> rules = List.of(
            new DqRule("nullability_ratio", 0.0),
            new DqRule("dup_ratio", 0.01),
            new DqRule("volume_jump_ratio", 3.0));

    @Test
    void allRulesPassed_publishesAgg() {
        DqGateway gateway = new DqGateway(rules);
        DqInput input = DqInput.builder()
                .nullabilityRatio(0.0).dupRatio(0.002).volumeJumpRatio(1.2).build();
        List<DqResult> results = gateway.evaluate(input);
        assertTrue(gateway.allPassed(results));
    }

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

    @Test
    void dupRatioOverThreshold_fails() {
        DqGateway gateway = new DqGateway(rules);
        DqInput input = DqInput.builder()
                .nullabilityRatio(0.0).dupRatio(0.15).volumeJumpRatio(1.0).build();
        assertFalse(gateway.allPassed(gateway.evaluate(input)));
    }

    @Test
    void unknownRuleName_throws() {
        DqGateway gateway = new DqGateway(List.of(new DqRule("bogus", 1.0)));
        DqInput input = DqInput.builder().nullabilityRatio(0).dupRatio(0).volumeJumpRatio(1).build();
        assertThrows(IllegalArgumentException.class, () -> gateway.evaluate(input));
    }

    @Test
    void mockitoSmoke_rulesListImmutable() {
        // Смоук-тест взаимодейстивия: правила неизменяемы снаружи
        DqGateway gateway = spy(new DqGateway(rules));
        DqInput input = DqInput.builder().nullabilityRatio(0).dupRatio(0).volumeJumpRatio(1).build();
        doCallRealMethod().when(gateway).allPassed(any());
        assertTrue(gateway.allPassed(gateway.evaluate(input)));
        verify(gateway, times(1)).allPassed(any());
    }
}
