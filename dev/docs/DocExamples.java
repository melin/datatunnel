package com.superior.datatunnel.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.melin.jobserver.spark.api.JobServerLogEvent;
import io.github.melin.jobserver.spark.api.LogLevel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.SparkSession;

/** Parse external jobs only. Execute the self-contained session and Spark to Log examples. */
public class DocExamples {
    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        try (var spark = SparkSession.builder().master("local[2]").appName("documentation")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.extensions", DataTunnelExtensions.class.getName()).getOrCreate();
             var paths = Files.walk(root)) {
            var output = new LinkedBlockingQueue<String>();
            spark.sparkContext().addSparkListener(new SparkListener() {
                @Override public void onOtherEvent(SparkListenerEvent event) {
                    if (event instanceof JobServerLogEvent) {
                        var log = (JobServerLogEvent) event;
                        if (log.getLogLevel() == LogLevel.STDOUT) output.add(log.getMessage());
                    }
                }
            });
            int count = 0;
            for (Path file : paths.filter(p -> p.toString().endsWith(".sql")).sorted().toArray(Path[]::new)) {
                String sql = Files.readString(file).trim();
                try {
                    if (file.equals(root.resolve("session.sql"))) {
                        var request = new ObjectMapper().createObjectNode().put("input", sql);
                        var reply = SqlScriptExecutor.execute(spark, request, output);
                        if (!"SUCCEEDED".equals(reply.path("state").asText())
                                || !"| label | answer |\n| one;two | 42 |".equals(reply.path("output").asText()))
                            throw new AssertionError("Unexpected session result " + reply);
                    } else {
                        spark.sessionState().sqlParser().parsePlan(sql);
                    }
                } catch (Exception e) {
                    throw new IllegalArgumentException(file.toString(), e);
                }
                count++;
            }
            if (count == 0) throw new AssertionError("No SQL examples");
            System.out.println("Parsed SQL examples " + count);
            for (String name : new String[]{"quick-start", "data-transform"}) {
                spark.sql(Files.readString(root.resolve(name + ".sql")).trim()).collect();
                String table = output.poll(10, TimeUnit.SECONDS);
                String expected = name.equals("quick-start") ? "|id|amount||1|10.20|" : "|id|cents||1|1020.00|";
                if (table == null || !expected.equals(table.lines().filter(s -> s.startsWith("|"))
                        .map(s -> s.replace(" ", "")).reduce("", String::concat)))
                    throw new AssertionError(name + " " + table);
                System.out.println(name + " " + expected);
            }
        }
    }
}
