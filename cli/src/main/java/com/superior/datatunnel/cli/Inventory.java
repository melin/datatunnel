package com.superior.datatunnel.cli;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.jar.JarFile;

/** Load the runtime registry in an isolated classpath without starting a Spark session. */
final class Inventory {
    static final Map<String, String> DRIVERS = Map.ofEntries(
            Map.entry("mysql", "mysql-connector-j-"),
            Map.entry("postgresql", "postgresql-"),
            Map.entry("oracle", "ojdbc"),
            Map.entry("sqlserver", "mssql-jdbc-"),
            Map.entry("dameng", "DmJdbcDriver"),
            Map.entry("db2", "jcc-"),
            Map.entry("hana", "ngdbc-"),
            Map.entry("gauss", "gauss"),
            Map.entry("kingbasees", "kingbase"),
            Map.entry("oceanbase", "oceanbase-"),
            Map.entry("greenplum", "postgresql-"),
            Map.entry("hashdata", "postgresql-"));

    static ObjectNode list(SparkRuntime runtime) throws Exception {
        var urls = new ArrayList<URL>();
        try (var jars = Files.list(runtime.submit.getParent().getParent().resolve("jars"))) {
            for (Path p : jars.toArray(Path[]::new))
                if (p.toString().endsWith(".jar")) urls.add(p.toUri().toURL());
        }
        for (Path p : runtime.libraries) urls.add(p.toUri().toURL());
        urls.add(runtime.core.toUri().toURL());
        var thread = Thread.currentThread();
        var parent = thread.getContextClassLoader();
        try (var loader = new URLClassLoader(urls.toArray(URL[]::new), ClassLoader.getPlatformClassLoader())) {
            thread.setContextClassLoader(loader);
            var type = loader.loadClass("com.superior.datatunnel.common.util.ConnectorRegistry");
            var registry = type.getConstructor(String.class, String.class)
                    .newInstance(
                            runtime.release.get("spark").asText(),
                            runtime.release.get("scala").asText());
            var result = Request.JSON.createObjectNode().put("state", "SUCCEEDED");
            result.set(
                    "plugins",
                    Request.JSON.valueToTree(type.getMethod("inventory").invoke(registry)));
            for (var plugin : result.get("plugins")) {
                String prefix = DRIVERS.get(plugin.get("name").asText());
                boolean missing = prefix != null
                        && runtime.libraries.stream()
                                .noneMatch(p -> p.getFileName().toString().startsWith(prefix));
                var directions = Request.object(plugin.get("directions"));
                for (var fields = directions.fields(); fields.hasNext(); ) {
                    var field = fields.next();
                    String name = field.getValue().asText();
                    Path file = SparkRuntime.one(runtime.libraries, name);
                    var props = new Properties();
                    try (var jar = new JarFile(file.toFile())) {
                        var entry = jar.stream()
                                .filter(e -> e.getName().startsWith("META-INF/maven/")
                                        && e.getName().endsWith("/pom.properties"))
                                .findFirst();
                        if (entry.isPresent())
                            try (var stream = jar.getInputStream(entry.get())) {
                                props.load(stream);
                            }
                    }
                    if (name.startsWith("dt-") && runtime.plan != null)
                        props.setProperty("version", runtime.plan.versions.get(name.substring(3, name.length() - 4)));
                    field.setValue(Request.JSON
                            .createObjectNode()
                            .put("source", name)
                            .put("version", props.getProperty("version", "UNKNOWN"))
                            .put("status", missing ? "MISSING_DRIVER" : "DISCOVERED")
                            .put("certification", "UNVERIFIED"));
                }
            }
            return result;
        } finally {
            thread.setContextClassLoader(parent);
        }
    }
}
