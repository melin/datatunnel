package com.superior.datatunnel.cli;

import java.nio.file.*;
import java.util.List;

public final class SparkProbe {
    public static void main(String[] args) throws Exception {
        var runtime = new SparkRuntime(Path.of(args[0]),Path.of(System.getenv("SPARK_HOME")),args[1].equals("strict"),new Configuration());
        if (args.length == 2) return;
        var result = Path.of(args[2]);
        var cmd = runtime.command(List.of(),false,result);
        if (!cmd.contains("local[2]")) throw new AssertionError();
        try {
            runtime.command(List.of("--class","other"),false,result);
            throw new AssertionError();
        } catch (IllegalArgumentException expected) {}
        var job = new ProcessBuilder(cmd).inheritIO().redirectInput(ProcessBuilder.Redirect.PIPE).start();
        try (var out = job.getOutputStream()) {
            out.write("{\"command\":\"plugins\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        if (job.waitFor()!=0 || !SparkRuntime.JSON.readTree(result.toFile()).path("state").asText().equals("SUCCEEDED"))
            throw new AssertionError("spark-submit failed");
    }
}
