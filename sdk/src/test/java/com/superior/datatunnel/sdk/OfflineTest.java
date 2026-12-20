package com.superior.datatunnel.sdk;

import static org.junit.Assert.*;

import java.util.*;
import org.junit.Test;

public class OfflineTest {
    @Test
    public void offline() throws Exception {
        for (String name :
                List.of("org.apache.spark.sql.SparkSession", "scala.Option", "org.apache.hadoop.conf.Configuration"))
            assertThrows(ClassNotFoundException.class, () -> Class.forName(name));
        var columns = new ArrayList<>(List.of("id", "amount"));
        var job = DataTunnelJobSpec.builder()
                .jobId("orders")
                .source(SourceSpec.of("mysql").option("columns", columns))
                .sink(SinkSpec.of("postgresql"))
                .build();
        columns.clear();
        assertEquals(List.of("id", "amount"), job.source.options.get("columns"));
        assertThrows(IllegalArgumentException.class, () -> job.source.option("handle", new Object()));
        assertThrows(IllegalArgumentException.class, () -> job.source.option("password", "plain"));
        var report = RunReport.fromJson(
                "{\"jobId\":\"orders\",\"runId\":\"r\",\"unitId\":\"u\",\"attempt\":1,\"state\":\"SUCCEEDED\",\"readRows\":3}");
        assertEquals(job.jobId, report.jobId);
        assertNull(report.committedRows);
    }
}
