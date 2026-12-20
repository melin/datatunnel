package com.superior.datatunnel.sdk;

import static org.junit.Assert.*;

import java.util.List;
import org.junit.Test;

public class SqlTest {
    @Test
    public void parse() {
        String sql =
                "DATATUNNEL OPTIONS(jobId='a''b', maxRetries=0) SOURCE('mysql') OPTIONS(columns=['id','amount']) SINK('postgresql') OPTIONS(batchSize=10);";
        var spec = JobSql.parse(sql);
        assertEquals("a'b", spec.jobId);
        assertEquals(List.of("id", "amount"), spec.source.options.get("columns"));
        assertEquals(JobJson.write(spec), JobJson.write(JobJson.read(JobJson.write(spec))));
        var bad = assertThrows(
                IllegalArgumentException.class,
                () -> JobSql.parse(sql.replace("batchSize=10", "batchSize=10,batchSize=20")));
        assertTrue(bad.getMessage().contains("sinks[0].options.batchSize"));
        assertThrows(IllegalArgumentException.class, () -> JobSql.parse(sql + " DROP TABLE a"));
    }
}
