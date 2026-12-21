package com.superior.datatunnel.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.melin.jobserver.spark.api.JobServerLogEvent;
import io.github.melin.jobserver.spark.api.LogLevel;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.SparkSession;

/** One file, one statement. Only query results and explicit Log output reach the caller. */
public final class SqlApplication {
    private SqlApplication() {}

    public static void main(String[] args) throws Exception {
        var json = new ObjectMapper();
        var report = Path.of(args[0]).toFile();
        var lines = new ConcurrentLinkedQueue<String>();
        try (var session = SparkSession.builder()
                        .appName("datatunnel-sql")
                        .config("spark.ui.enabled", "false")
                        .config("spark.sql.extensions", DataTunnelExtensions.class.getName())
                        .getOrCreate();
                var modules = com.superior.datatunnel.common.util.ModuleSpace.open(
                        session.sparkContext().getConf().get("spark.datatunnel.modules", ""))) {
            session.sparkContext().addSparkListener(new SparkListener() {
                @Override
                public void onOtherEvent(SparkListenerEvent event) {
                    if (event instanceof JobServerLogEvent) {
                        var log = (JobServerLogEvent) event;
                        if (log.getLogLevel() == LogLevel.STDOUT) {
                            lines.add(log.getMessage());
                        }
                    }
                }
            });
            String statement = json.readTree(System.in).get("input").asText().trim();
            var result = session.sql(statement);
            var rows = result.takeAsList(100);
            if (result.columns().length != 0) {
                lines.add(String.join("\t", result.columns()));
                for (var row : rows) {
                    lines.add(row.mkString("\t"));
                }
            }
        } catch (Exception failed) {
            json.writeValue(report, Map.of("state", "FAILED", "errorCode", "DT-RUN"));
            return;
        }
        json.writeValue(report, Map.of("state", "SUCCEEDED", "output", String.join("\n", lines)));
    }
}
