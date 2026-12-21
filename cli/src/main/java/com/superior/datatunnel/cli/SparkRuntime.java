package com.superior.datatunnel.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

/** Checks a Spark installation without linking Spark into the launcher. */
final class SparkRuntime {
    static final ObjectMapper JSON = new ObjectMapper();
    final Path home;
    final Path submit;
    final Path core;
    Path drivers;
    ModulePlan plan;
    boolean cluster;
    String resources = "";
    final List<Path> libraries;
    final JsonNode release;
    final boolean certified;

    static List<Path> jars(Path dir) throws IOException {
        try (var files = Files.walk(dir)) {
            return files.filter(p -> p.toString().endsWith(".jar")).sorted().collect(Collectors.toList());
        }
    }

    static void require(boolean valid, String key) throws IOException {
        if (!valid) throw new IOException(key);
    }

    static String sha(Path file) throws Exception {
        var md = MessageDigest.getInstance("SHA-256");
        try (var stream = Files.newInputStream(file)) {
            stream.transferTo(new java.security.DigestOutputStream(java.io.OutputStream.nullOutputStream(), md));
        }
        return String.format("%064x", new java.math.BigInteger(1, md.digest()));
    }

    static Path one(List<Path> files, String prefix) throws IOException {
        var matches = files.stream()
                .filter(p -> p.getFileName().toString().startsWith(prefix))
                .collect(Collectors.toList());
        require(matches.size() == 1, prefix);
        return matches.get(0);
    }

    SparkRuntime(Path root, Path spark, boolean strict, Configuration settings) throws Exception {
        home = root.toRealPath();
        submit = spark.toRealPath().resolve("bin/spark-submit");
        require(Files.isExecutable(submit), "spark-submit");
        release = JSON.readTree(home.resolve("release.json").toFile());
        String line = release.get("line").asText();
        String binary = line.equals("3.5") ? "2.12" : "2.13";
        int jdk = Runtime.version().feature();
        require(line.equals("3.5") ? jdk == 11 || jdk == 17 : line.equals("4.1") && (jdk == 17 || jdk == 21), "java");
        // spark-submit uses jars/*, not nested Connect REPL classpaths.
        List<Path> external;
        try (var top = Files.list(spark.resolve("jars"))) {
            external = top.filter(p -> p.toString().endsWith(".jar")).collect(Collectors.toList());
        }
        String engine = one(external, "spark-core_").getFileName().toString();
        String scala = one(external, "scala-library-").getFileName().toString();
        require(
                engine.startsWith("spark-core_" + binary + "-" + line + ".")
                        && scala.startsWith("scala-library-" + binary + "."),
                "binary");
        certified = engine.equals(
                        "spark-core_" + binary + "-" + release.get("spark").asText() + ".jar")
                && scala.equals("scala-library-" + release.get("scala").asText() + ".jar");
        require(certified || !strict, "strict");
        if (!certified) System.err.println("Uncertified Spark/Scala patch combination");
        verifyApi(external);
        libraries = jars(home.resolve("lib"));
        libraries.removeIf(p -> p.startsWith(home.resolve("lib/cli")));
        libraries.addAll(jars(home.resolve("connectors")));
        core = one(libraries, "datatunnel-core-");
        require(core.getFileName().toString().endsWith("-spark-" + line + "_" + binary + ".jar"), "core");
        var expected = new HashSet<Path>();
        for (String entry : Files.readAllLines(home.resolve("SHA256SUMS"))) {
            Path p = home.resolve(entry.substring(66)).normalize();
            require(
                    p.startsWith(home)
                            && p.toRealPath().startsWith(home)
                            && expected.add(p)
                            && sha(p).equals(entry.substring(0, 64)),
                    "checksum");
        }
        require(expected.contains(home.resolve("release.json")) && expected.containsAll(libraries), "dependencies");
        libraries.remove(core);
        drivers = settings.dir("drivers", home.resolve("drivers")).toRealPath();
        libraries.addAll(jars(drivers));
    }

    private static void verifyApi(List<Path> external) throws Exception {
        var urls = new ArrayList<URL>();
        for (Path p : external) {
            require(!p.getFileName().toString().startsWith("datatunnel-"), "duplicate core");
            urls.add(p.toUri().toURL());
        }
        try (var loader = new URLClassLoader(urls.toArray(URL[]::new), ClassLoader.getPlatformClassLoader())) {
            for (String name : List.of(
                    "org.apache.spark.SparkContext",
                    "org.apache.spark.sql.SparkSession",
                    "org.apache.spark.sql.execution.SparkPlan",
                    "scala.Predef")) {
                require(
                        java.util.Collections.list(loader.getResources(name.replace('.', '/') + ".class"))
                                        .size()
                                == 1,
                        "spark API");
            }
            Class<?> session = loader.loadClass("org.apache.spark.sql.SparkSession");
            require(
                    session.getMethod("sql", String.class)
                            .getReturnType()
                            .getName()
                            .equals("org.apache.spark.sql.Dataset"),
                    "SQL ABI");
            session.getMethod("sparkContext");
            session.getMethod("builder");
        }
    }

    List<String> command(List<String> flags, boolean sql, Path report) throws Exception {
        List<String> cmd = new ArrayList<>(List.of(submit.toString()));
        List<String> jars =
                libraries.stream().map(p -> p.toUri().toASCIIString()).collect(Collectors.toList());
        Set<String> seen = new HashSet<>();
        var manifest = new ArrayList<String>();
        Set<String> names = new HashSet<>();
        for (int i = 0; i < flags.size(); i += 2)
            if (flags.get(i).equals("--master")) {
                String master = flags.get(i + 1);
                cluster = master.equals("yarn") || master.startsWith("spark://");
                Request.check(
                        cluster || master.equals("local") || master.matches("local\\[(?:[0-9]+|\\*)(?:,[0-9]+)?\\]"));
            }
        for (int i = 0; i < flags.size(); i += 2) {
            String flag = flags.get(i), value = flags.get(i + 1);
            if (!Set.of(
                                    "--master",
                                    "--deploy-mode",
                                    "--queue",
                                    "--name",
                                    "--driver-memory",
                                    "--executor-memory",
                                    "--executor-cores",
                                    "--num-executors",
                                    "--conf",
                                    "--jars",
                                    "--files")
                            .contains(flag)
                    || value.isBlank()
                    || value.startsWith("-")
                    || (!flag.equals("--conf") && !seen.add(flag))) throw new IllegalArgumentException();
            if (flag.equals("--conf")
                    && !value.matches(
                            "spark\\.(sql\\.[A-Za-z0-9_.]+|default\\.parallelism|executor\\.instances|task\\.cpus)=[^\\r\\n]+"))
                throw new IllegalArgumentException();
            if (flag.equals("--deploy-mode") && !value.equals("client")) throw new IllegalArgumentException();
            if (cluster && (flag.equals("--files") || flag.equals("--jars"))) {
                var paths = new ArrayList<String>();
                for (String part : value.split(",", -1)) {
                    Path path = (part.startsWith("file:") ? Path.of(java.net.URI.create(part)) : Path.of(part))
                            .toRealPath();
                    String name = path.getFileName().toString();
                    Request.check(Files.isRegularFile(path)
                            && name.matches("[A-Za-z0-9_.-]+")
                            && names.add(name)
                            && !name.startsWith("dt-"));
                    manifest.add((flag.equals("--files") ? "file" : "jar") + ":" + sha(path) + ":" + name);
                    paths.add(flag.equals("--files") ? path.toUri().toASCIIString() : path.toString());
                }
                value = String.join(",", paths);
            }
            if (flag.equals("--jars")) {
                for (String jar : value.split(",", -1)) {
                    Path p = Path.of(jar).toRealPath();
                    try (var zip = new JarFile(p.toFile())) {
                        if (zip.stream()
                                .anyMatch(e -> e.getName().startsWith("com/superior/datatunnel/")
                                        || e.getName().startsWith("org/apache/spark/")
                                        || e.getName().startsWith("scala/"))) throw new IllegalArgumentException();
                    }
                    jars.add(p.toUri().toASCIIString());
                }
            } else {
                cmd.add(flag);
                cmd.add(value);
            }
        }
        if (plan != null) plan.stage(report.getParent(), cmd);
        if (cluster) {
            if (!seen.contains("--deploy-mode")) cmd.addAll(List.of("--deploy-mode", "client"));
            if (!manifest.isEmpty())
                cmd.addAll(List.of("--conf", "spark.datatunnel.resources=" + String.join(",", manifest)));
            for (String arg : cmd)
                if (arg.startsWith("spark.datatunnel.modules=")) manifest.add(arg.substring(arg.indexOf('=') + 1));
            resources = String.join(",", manifest);
        }
        // Spark's JDBC path also uses DriverManager from the parent loader.
        var drivers = libraries.stream()
                .filter(p -> p.startsWith(this.drivers))
                .map(Path::toString)
                .collect(Collectors.joining(java.io.File.pathSeparator));
        if (!drivers.isEmpty()) cmd.addAll(List.of("--driver-class-path", drivers));
        if (!seen.contains("--master")) cmd.addAll(List.of("--master", "local[2]"));
        cmd.addAll(List.of(
                "--jars",
                String.join(",", jars),
                "--class",
                "com.superior.datatunnel.core." + (sql ? "SqlApplication" : "BatchCli"),
                core.toString(),
                report.toString()));
        return cmd;
    }
}
