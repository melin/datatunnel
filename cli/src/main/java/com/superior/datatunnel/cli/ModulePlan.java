package com.superior.datatunnel.cli;

import static com.superior.datatunnel.cli.SparkRuntime.require;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.jar.JarFile;
import java.util.regex.Pattern;

/** Compute the selected physical modules once, before submitting the application. */
final class ModulePlan implements AutoCloseable {
    private Path temp;
    final Map<String, Path> modules = new TreeMap<>();
    final Map<String, String> names = new TreeMap<>();
    final Map<String, String> versions = new HashMap<>();
    final Map<String, List<Path>> privateFiles = new TreeMap<>();

    public void close() throws IOException {
        if (temp != null) PluginStore.delete(temp);
    }

    ModulePlan(SparkRuntime rt, PluginStore store, ObjectNode request) throws Exception {
        Path built = rt.home.resolve("connectors");
        for (Path file : rt.libraries)
            if (file.startsWith(built))
                modules.put(file.getParent().getFileName().toString(), file);
        for (var entry : store.selected.entrySet()) {
            String module = entry.getKey();
            modules.put(module, entry.getValue().resolve("connector.jar"));
            versions.put(module, entry.getValue().getFileName().toString());
        }
        rt.libraries.removeIf(p -> p.startsWith(built));
        for (var entry : modules.entrySet()) {
            String module = entry.getKey();
            try (var jar = new JarFile(entry.getValue().toFile())) {
                for (String direction : List.of("Source", "Sink")) {
                    var spi = jar.getEntry("META-INF/services/com.superior.datatunnel.api.DataTunnel" + direction);
                    if (spi == null) continue;
                    try (var reader = new BufferedReader(
                            new InputStreamReader(jar.getInputStream(spi), java.nio.charset.StandardCharsets.UTF_8))) {
                        for (String row; (row = reader.readLine()) != null; ) {
                            String[] kv = row.split("#", 2)[0].split("=", 2);
                            if (kv.length == 2)
                                for (String name : kv[0].split(",")) {
                                    String old = names.putIfAbsent(name.trim().toLowerCase(Locale.ROOT), module);
                                    require(old == null || old.equals(module), "alias collision");
                                }
                        }
                    }
                }
            }
        }
        Set<String> needed = new HashSet<>();
        boolean all = request == null
                || request.path("command").asText().equals("plugins")
                || request.path("interactive").asBoolean();
        if (!all) {
            if (!request.path("command").asText().equals("sql")) needed.add("jdbc");
            String sql = request.path("input").asText().toLowerCase(Locale.ROOT);
            var match = Pattern.compile("(?i)\\b(?:source|sink)\\s*\\(\\s*['\"]([a-z0-9_.-]+)")
                    .matcher(sql);
            while (match.find()) needed.add(names.getOrDefault(match.group(1), match.group(1)));
            if (sql.contains("distcp") || sql.contains("export")) needed.addAll(List.of("hdfs", "s3", "jdbc", "hive"));
            if (sql.contains("help") || sql.contains("/*") || sql.contains("--")) all = true;
            if (needed.contains("kafka")) needed.addAll(List.of("doris", "starrocks", "lake"));
        }
        for (var e : modules.entrySet()) {
            String module = e.getKey();
            if (!all && !needed.contains(module)) continue;
            if (!versions.containsKey(module)) {
                rt.libraries.add(e.getValue());
                continue;
            }
            var files = SparkRuntime.jars(e.getValue().getParent());
            for (Path jar : files) validate(jar);
            privateFiles.put(module, files);
            if (all && !requestIsTerminal(request)) {
                if (temp == null) temp = Files.createTempDirectory("dt-inventory-");
                rt.libraries.add(Files.copy(e.getValue(), temp.resolve("dt-" + module + ".jar")));
            }
        }
    }

    private static boolean requestIsTerminal(ObjectNode request) {
        return request != null && request.path("command").asText().equals("sql");
    }

    static void validate(Path file) throws Exception {
        try (var jar = new JarFile(file.toFile())) {
            require(
                    jar.getManifest() == null
                            || jar.getManifest().getMainAttributes().getValue("Class-Path") == null,
                    "manifest classpath");
            for (var entries = jar.entries(); entries.hasMoreElements(); ) {
                String path = entries.nextElement().getName().replaceFirst("^META-INF/versions/[0-9]+/", "");
                require(
                        !path.matches("(?i).*\\.(so|dll|dylib)") && !path.equals("META-INF/services/java.sql.Driver"),
                        "requires process isolation");
                require(
                        !path.matches(
                                "(java|javax|scala|org/apache/(spark|hadoop)|org/slf4j|org/apache/logging|com/superior/datatunnel/(api|sdk|common|core))/.*\\.class"),
                        "shared ABI");
            }
        }
    }

    void stage(Path work, List<String> flags) throws Exception {
        if (privateFiles.isEmpty()) return;
        var refs = new ArrayList<String>();
        var files = new ArrayList<String>();
        for (var e : privateFiles.entrySet()) {
            for (Path p : e.getValue()) {
                String hash = SparkRuntime.sha(p);
                String id = "dt-" + e.getKey() + "-" + hash + ".jar";
                Path staged = Files.copy(p, work.resolve(id));
                require(SparkRuntime.sha(staged).equals(hash), "changed module");
                files.add(staged.toUri().toASCIIString());
                refs.add(e.getKey() + ":" + hash);
            }
        }
        String joined = String.join(",", files);
        int i = flags.indexOf("--files");
        if (i < 0) flags.addAll(List.of("--files", joined));
        else flags.set(i + 1, flags.get(i + 1) + "," + joined);
        flags.addAll(List.of(
                "--conf",
                "spark.datatunnel.modules=" + String.join(",", refs),
                "--conf",
                "spark.plugins=com.superior.datatunnel.common.util.TaskModules"));
    }
}
