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

/** One session per script. Only query results and explicit Log output reach the caller. */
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
            ClusterResources.check(session, report.toPath());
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
            SqlTerminal.serve(session, report.toPath(), lines);
        } catch (Exception failed) {
            json.writeValue(report, Map.of("state", "FAILED", "errorCode", "DT-RUN"));
        }
    }
}
