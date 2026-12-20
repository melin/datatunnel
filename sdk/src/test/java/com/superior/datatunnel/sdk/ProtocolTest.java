package com.superior.datatunnel.sdk;

import static org.junit.Assert.*;

import java.math.BigDecimal;
import java.util.*;
import org.junit.Test;

public class ProtocolTest {
    static DataTunnelJobSpec.Builder job() {
        return DataTunnelJobSpec.builder()
                .jobId("orders")
                .option("maxRetries", 0)
                .source(SourceSpec.of("mysql")
                        .option("datasource", "crm")
                        .option("columns", List.of("id", "amount"))
                        .option("enabled", false)
                        .option("price", new BigDecimal("13.27"))
                        .option("password", "${secret.db.password}"))
                .sink(SinkSpec.of("postgresql").option("tableName", "stage"));
    }

    @Test
    public void roundTrip() {
        var input = job().build();
        String json = JobJson.write(input);
        var copy = JobJson.read(json);
        assertEquals(input.source.options, copy.source.options);
        assertEquals(input.options, copy.options);
        assertEquals(json, JobJson.write(copy));
        assertFalse(json.contains("SparkSession"));
        var e = assertThrows(IllegalArgumentException.class, () -> JobJson.read(json.replace("1.0", "2.3")));
        assertTrue(e.getMessage().contains("2.3") && e.getMessage().contains("1.x"));
        assertThrows(IllegalArgumentException.class, () -> JobJson.read(json + "{}"));
    }
}
