package com.superior.datatunnel.sdk;

import static org.junit.Assert.*;

import org.junit.Test;

public class ScopeTest {
    @Test
    public void scopes() {
        var job = DataTunnelJobSpec.builder()
                .jobId("orders")
                .option("maxRetries", 2)
                .source(SourceSpec.of("mysql").option("parallelism", 4))
                .sink(SinkSpec.of("postgresql").option("batchSize", 500))
                .build();
        assertEquals(1, job.options.size());
        assertEquals(4, job.source.options.get("parallelism"));
        assertEquals(500, job.sinks.get(0).options.get("batchSize"));
        String json = JobJson.write(job);
        assertEquals("orders", JobJson.read(json).jobId);
        var failure = assertThrows(
                IllegalArgumentException.class,
                () -> JobJson.read(json.replace("\"batchSize\":500", "\"batchSize\":2,\"batchSize\":500")));
        assertTrue(
                failure.getMessage(),
                failure.getMessage().contains("batchSize")
                        && failure.getMessage().contains("JSON"));
        assertThrows(
                IllegalArgumentException.class,
                () -> ProtocolTest.job().option("jobId", "other").build());
        assertThrows(IllegalArgumentException.class, () -> ProtocolTest.job().option("maxRetries", 2));
        assertThrows(IllegalArgumentException.class, () -> job.source.option("PARALLELISM", 2));
    }
}
