package com.superior.datatunnel.sdk;

import static org.junit.Assert.*;

import java.util.*;
import org.junit.Test;

public class PlanTest {
    private ExecutionPlan plan(String guarantee) {
        var job = DataTunnelJobSpec.builder()
                .jobId("test")
                .option("guarantee", guarantee)
                .source(SourceSpec.of("mysql").option("parallelism", 20))
                .sink(SinkSpec.of("postgresql"))
                .build();
        return new ExecutionPlan(
                job,
                Set.of("FULL"),
                8,
                6,
                List.of(new ExecutionPlan.Target(Set.of("APPEND"), ExecutionPlan.Guarantee.AT_LEAST_ONCE, 4)));
    }

    @Test
    public void bounded() {
        var p = plan("AT_LEAST_ONCE");
        assertEquals(4, p.limit);
        assertEquals(4, p.parallelism);
        assertEquals("source.options.parallelism", p.strategySource);
        assertEquals(List.of("APPEND"), p.writeModes);
        assertEquals(List.of(ExecutionPlan.Guarantee.AT_LEAST_ONCE), p.guarantees);
    }

    @Test
    public void noDowngrade() {
        var msg = assertThrows(IllegalArgumentException.class, () -> plan("IDEMPOTENT"))
                .getMessage();
        assertTrue(msg.contains("sinks[0]") && msg.contains("IDEMPOTENT") && msg.contains("AT_LEAST_ONCE"));
    }
}
