package com.superior.datatunnel.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.Queue;
import java.util.UUID;
import org.apache.spark.sql.SparkSession;

/** The launcher owns the terminal. Only framed requests travel on standard input. */
final class SqlTerminal {
    private SqlTerminal() {}

    static void serve(SparkSession session, Path report, Queue<String> logs) throws Exception {
        var json = new ObjectMapper();
        var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        Path temp = report.resolveSibling("pending");
        Path cancel = report.resolveSibling("cancel");
        String line;
        while ((line = input.readLine()) != null) {
            var request = json.readTree(line);
            if (!request.path("interactive").asBoolean()) {
                json.writeValue(report.toFile(), SqlScriptExecutor.execute(session, request, logs));
                return;
            }
            String group = UUID.randomUUID().toString();
            var context = session.sparkContext();
            context.setJobGroup(group, "DataTunnel SQL", true);
            Thread watcher = new Thread(
                    () -> {
                        try {
                            while (!Thread.currentThread().isInterrupted()) {
                                if (Files.exists(cancel)) {
                                    context.cancelJobGroup(group);
                                }
                                Thread.sleep(100);
                            }
                        } catch (InterruptedException done) {
                            Thread.currentThread().interrupt();
                        }
                    },
                    "datatunnel-interrupt");
            watcher.setDaemon(true);
            watcher.start();
            try {
                var result = SqlScriptExecutor.execute(session, request, logs);
                if (Files.exists(cancel)) {
                    result.put("state", "CANCELLED");
                }
                json.writeValue(temp.toFile(), result);
            } finally {
                watcher.interrupt();
                watcher.join();
                context.clearJobGroup();
            }
            Files.move(temp, report, StandardCopyOption.ATOMIC_MOVE);
        }
    }
}
