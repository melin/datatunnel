package com.superior.datatunnel.cli;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.jar.JarFile;

/** Inspect JDBC service files, never instantiate a driver or open a connection. */
final class Drivers {
    private static final Map<String, String> SERVICES = Map.of(
            "h2",
            "org.h2.Driver",
            "mysql",
            "com.mysql.cj.jdbc.Driver",
            "postgresql",
            "org.postgresql.Driver",
            "oracle",
            "oracle.jdbc.OracleDriver",
            "sqlserver",
            "com.microsoft.sqlserver.jdbc.SQLServerDriver");
    private final Map<String, Path> services = new TreeMap<>();
    private final ObjectNode inventory = Request.JSON.createObjectNode();

    Drivers(Path dir) throws Exception {
        var files = SparkRuntime.jars(dir);
        Set<String> locked = new HashSet<>();
        Path lock = dir.resolve("SHA256SUMS");
        if (Files.exists(lock)) {
            for (String entry : Files.readAllLines(lock)) {
                SparkRuntime.require(entry.matches("[0-9a-f]{64}  [^/]+\\.jar"), "driver lock");
                var file = dir.resolve(entry.substring(66));
                SparkRuntime.require(
                        files.contains(file)
                                && locked.add(file.toString())
                                && SparkRuntime.sha(file).equals(entry.substring(0, 64)),
                        "driver checksum");
            }
            SparkRuntime.require(locked.size() == files.size(), "unlocked driver");
        }
        for (Path file : files) {
            SparkRuntime.require(file.toRealPath().startsWith(dir.toRealPath()), "driver path");
            try (var jar = new JarFile(file.toFile())) {
                SparkRuntime.require(
                        jar.stream()
                                .noneMatch(e -> e.getName().startsWith("org/apache/spark/")
                                        || e.getName().startsWith("scala/")
                                        || e.getName().startsWith("com/superior/datatunnel/")),
                        "driver shadows core");
                var entry = jar.getJarEntry("META-INF/services/java.sql.Driver");
                SparkRuntime.require(entry != null, "JDBC service");
                var attr = jar.getManifest() == null ? null : jar.getManifest().getMainAttributes();
                var version = attr == null ? null : attr.getValue("Implementation-Version");
                try (var input = new BufferedReader(
                        new InputStreamReader(jar.getInputStream(entry), java.nio.charset.StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = input.readLine()) != null) {
                        String name = line.split("#", 2)[0].trim();
                        if (name.isEmpty()) continue;
                        SparkRuntime.require(
                                jar.getEntry(name.replace('.', '/') + ".class") != null
                                        && services.putIfAbsent(name, file) == null,
                                "duplicate or missing JDBC service");
                        inventory
                                .putObject(name)
                                .put("source", file.getFileName().toString())
                                .put("version", version == null ? "UNKNOWN" : version)
                                .put("locked", !locked.isEmpty());
                    }
                }
            }
        }
    }

    void diagnose(ObjectNode result, String connector, boolean verbose, SparkRuntime runtime) throws Exception {
        var checks = Request.object(result.get("checks"));
        if (connector != null) {
            if (SERVICES.containsKey(connector)) {
                SparkRuntime.require(services.containsKey(SERVICES.get(connector)), "driver");
            } else {
                boolean present = false;
                for (var plugin : Inventory.list(runtime).get("plugins")) {
                    if (!plugin.path("name").asText().equals(connector)) continue;
                    present = true;
                    for (var direction : plugin.get("directions"))
                        SparkRuntime.require(
                                !"MISSING_DRIVER"
                                        .equals(direction.path("status").asText()),
                                "driver");
                }
                SparkRuntime.require(present, "connector");
            }
            checks.putObject("driver")
                    .put("status", "PASS")
                    .put("expected", connector)
                    .put("fix", "");
        } else if (services.isEmpty()) result.putArray("warnings").add("No optional JDBC drivers installed");
        if (verbose) result.set("drivers", inventory);
    }
}
