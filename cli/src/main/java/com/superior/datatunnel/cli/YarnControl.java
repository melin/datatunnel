package com.superior.datatunnel.cli;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Query the configured Hadoop client. Never infer completion from a successful kill request. */
final class YarnControl {
    static boolean valid(String id) {
        return id != null && id.matches("application_[0-9]{1,19}_[0-9]{1,10}");
    }

    static String parse(String id, List<String> lines) {
        Map<String, String> fields = new HashMap<>();
        for (String line : lines) {
            String[] pair = line.trim().split("\\s*:\\s*", 2);
            if (pair.length == 2
                    && Set.of("Application-Id", "State", "Final-State").contains(pair[0])
                    && fields.put(pair[0], pair[1]) != null) return "UNKNOWN";
        }
        if (!id.equals(fields.get("Application-Id"))) return "UNKNOWN";
        String state = fields.getOrDefault("State", ""), end = fields.getOrDefault("Final-State", "");
        if (state.equals("FINISHED") && end.equals("SUCCEEDED")) return "SUCCEEDED";
        if (state.equals("KILLED") && end.equals("KILLED")) return "CANCELLED";
        if ((state.equals("FAILED") || state.equals("FINISHED")) && end.equals("FAILED")) return "FAILED";
        if (end.equals("UNDEFINED")
                && Set.of("NEW", "NEW_SAVING", "SUBMITTED", "ACCEPTED", "RUNNING")
                        .contains(state)) return state;
        return "UNKNOWN";
    }

    static String invoke(Path client, String id, boolean kill) throws Exception {
        Path report = Files.createTempFile("dt-yarn-", ".txt");
        try {
            var job = new ProcessBuilder(client.toString(), "application", kill ? "-kill" : "-status", id)
                    .redirectError(ProcessBuilder.Redirect.DISCARD)
                    .redirectOutput(report.toFile())
                    .start();
            try {
                if (!job.waitFor(30, TimeUnit.SECONDS) || job.exitValue() != 0 || Files.size(report) > 1048576)
                    return "UNKNOWN";
                return kill ? "REQUESTED" : parse(id, Files.readAllLines(report));
            } finally {
                if (job.isAlive()) job.destroyForcibly();
            }
        } finally {
            Files.deleteIfExists(report);
        }
    }

    static ObjectNode control(String command, String id) {
        Request.check(valid(id));
        String status = "UNKNOWN";
        try {
            Path client = Path.of(System.getenv("HADOOP_HOME"), "bin", "yarn");
            status = invoke(client, id, false);
            if (command.equals("cancel")
                    && Set.of("NEW", "NEW_SAVING", "SUBMITTED", "ACCEPTED", "RUNNING")
                            .contains(status)) {
                status = "UNKNOWN";
                if (invoke(client, id, true).equals("REQUESTED")) status = invoke(client, id, false);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception unavailable) {
            status = "UNKNOWN";
        }
        boolean unknown = status.equals("UNKNOWN");
        boolean pending = command.equals("cancel") && !status.equals("CANCELLED");
        var result = unknown || pending
                ? Main.error("FAILED", unknown ? "DT-UNKNOWN" : "DT-RUN")
                : Request.JSON.createObjectNode().put("state", "SUCCEEDED");
        return result.put("command", command)
                .put("backend", "yarn")
                .put("applicationId", id)
                .put("applicationState", status)
                .put("retryable", false);
    }
}
