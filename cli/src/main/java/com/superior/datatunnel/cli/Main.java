package com.superior.datatunnel.cli;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import picocli.CommandLine;
import picocli.CommandLine.*;

@Command(
        name = "datatunnel",
        description =
                "sql -f FILE | status/cancel --application-id ID | version | doctor | plugins list | validate | explain | run")
public final class Main {
    static final Map<String, Integer> EXIT =
            Map.of("SUCCEEDED", 0, "INVALID", 2, "FAILED", 3, "PARTIAL", 4, "CANCELLED", 5);
    static final Map<String, String> STAGES = Map.of(
            "DT-ARG",
            "input",
            "DT-DEP",
            "dependencies",
            "DT-RUN",
            "execution",
            "DT-COMMIT-UNKNOWN",
            "commit",
            "DT-UNKNOWN",
            "unknown");

    @Parameters(arity = "1..4")
    List<String> words;

    @Option(names = "--application-id")
    String applicationId;

    @Option(names = "--sql-file")
    Path sqlFile;

    @Option(names = "--config")
    Path config;

    @Option(names = "--bindings")
    Path bindings;

    @Option(names = "--conf-dir")
    Path confDir;

    @Option(names = "--properties-file")
    Path properties;

    final Configuration settings = new Configuration();

    @Option(names = "--profile")
    String profile;

    @Option(names = "--param")
    List<String> params = new ArrayList<>();

    @Option(names = "--format")
    String format = "json";

    @Option(names = "--compatibility")
    String compatibility = "compatible";

    @Option(
            names = {"--help", "-h"},
            usageHelp = true)
    boolean help;

    final List<String> flags = new ArrayList<>();
    final Path home = Path.of(System.getenv().getOrDefault("DATATUNNEL_HOME", "."));
    String command;

    @Option(names = {"-f", "--file"})
    Path script;

    @Option(names = {"-e", "--execute"})
    String expression;

    @Option(names = "--limit")
    int limit = 100;

    @Option(names = "--truncate")
    int truncate = 50;

    @Option(names = "--quiet")
    boolean quiet;

    @Option(names = "--history")
    boolean history;

    boolean interactive;

    @Option(names = "--connector")
    String connector;

    @Option(names = "--verbose")
    boolean verbose;

    static ObjectNode error(String state, String code) {
        if (!STAGES.containsKey(code)) code = "DT-UNKNOWN";
        return Request.JSON
                .createObjectNode()
                .put("state", state)
                .put("errorCode", code)
                .put("stage", STAGES.get(code))
                .put("retryable", false)
                .put("guide", "troubleshooting.md#" + code.toLowerCase(Locale.ROOT));
    }

    static ObjectNode classify(ObjectNode result, String command) {
        String state = result.path("state").asText();
        Request.check(EXIT.containsKey(state));
        if (state.equals("SUCCEEDED") && command.equals("run")) {
            var report = Request.object(result.get("report"));
            Request.check(report.path("state").asText().equals("SUCCEEDED"));
            if (report.hasNonNull("readRows")
                    && report.hasNonNull("committedRows")
                    && !report.get("readRows").equals(report.get("committedRows"))) state = "PARTIAL";
        }
        if (state.equals("SUCCEEDED")) return result;
        String fallback =
                state.equals("INVALID") ? "DT-ARG" : state.equals("PARTIAL") ? "DT-COMMIT-UNKNOWN" : "DT-UNKNOWN";
        var safe = error(state, result.path("errorCode").asText(fallback));
        if (result.has("runId")) safe.set("runId", result.get("runId"));
        if (command.equals("sql"))
            for (String key : List.of("output", "statement", "line"))
                if (result.has(key)) safe.set(key, result.get(key));
        return safe;
    }

    ObjectNode execute(SparkRuntime runtime, ObjectNode data) throws Exception {
        Path dir = Files.createTempDirectory("datatunnel-");
        Path report = dir.resolve("result.json");
        try {
            var cmd = runtime.command(flags, command.equals("sql"), report);
            var job = new ProcessBuilder(cmd)
                    .directory(dir.toFile())
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .redirectError(ProcessBuilder.Redirect.DISCARD)
                    .start();
            if (!quiet && !interactive) System.err.println("DataTunnel submitting Spark job");
            try {
                if (interactive) return TerminalClient.run(job, report, data, runtime.plan.names.keySet(), history);
                try (var out = job.getOutputStream()) {
                    Request.JSON.writeValue(out, data);
                }
                Path marker = dir.resolve("application");
                String id = null;
                while (!job.waitFor(300, java.util.concurrent.TimeUnit.MILLISECONDS)) {
                    if (id == null && Files.exists(marker)) {
                        id = Files.readString(marker);
                        if (!quiet) System.err.println("applicationId=" + id + " resources=" + runtime.resources);
                    }
                }
                if (id == null && Files.exists(marker)) id = Files.readString(marker);
                ObjectNode reply;
                if (job.exitValue() != 0 || !Files.exists(report))
                    reply = error("FAILED", command.equals("run") ? "DT-COMMIT-UNKNOWN" : "DT-UNKNOWN");
                else reply = classify(Request.read(report), command);
                if (runtime.cluster) {
                    if (id == null) return error("FAILED", "DT-UNKNOWN").put("applicationState", "UNKNOWN");
                    String state = reply.path("state").asText();
                    if (YarnControl.valid(id) && state.equals("SUCCEEDED")) {
                        state = YarnControl.control("status", id)
                                .path("applicationState")
                                .asText();
                        if (!state.equals("SUCCEEDED")) reply = error("FAILED", "DT-UNKNOWN");
                    }
                    reply.put("applicationId", id)
                            .put("applicationState", state)
                            .put("resources", runtime.resources);
                    if (!quiet) System.err.println("applicationId=" + id + " applicationState=" + state);
                }
                return reply;
            } catch (Exception failed) {
                if (job.isAlive()) job.destroy();
                return error("FAILED", command.equals("run") ? "DT-COMMIT-UNKNOWN" : "DT-UNKNOWN");
            }
        } finally {
            try (var paths = Files.walk(dir)) {
                paths.sorted(Comparator.reverseOrder()).forEach(p -> {
                    try {
                        Files.deleteIfExists(p);
                    } catch (java.io.IOException ignored) {
                    }
                });
            } catch (java.io.IOException ignored) {
            }
        }
    }

    ObjectNode handle() {
        ObjectNode data;
        boolean light;
        try {
            command = words.get(0);
            if (Set.of("status", "cancel").contains(command)) {
                Request.check(words.size() == 1
                        && flags.isEmpty()
                        && script == null
                        && expression == null
                        && sqlFile == null
                        && config == null
                        && bindings == null
                        && params.isEmpty()
                        && profile == null
                        && connector == null
                        && !history
                        && !verbose
                        && format.equals("json"));
                return YarnControl.control(command, applicationId);
            }
            Request.check(applicationId == null);
            light = Set.of("version", "doctor", "plugins").contains(command);
            Request.check(command.equals("plugins") ? words.size() >= 2 : words.size() == 1);
            Request.check(Set.of("compatible", "strict").contains(compatibility));
            boolean sql = command.equals("sql");
            Request.check(
                    sql
                            ? Set.of("json", "csv", "vertical", "table").contains(format)
                            : format.equals("json") || (light && format.equals("table")));
            interactive = sql && script == null && expression == null;
            Request.check((!history || interactive) && (!interactive || System.console() != null));
            Request.check(limit > 0 && limit <= 100000 && truncate >= 0);
            Request.check(command.equals("doctor") || (connector == null && !verbose));
            Request.check(
                    sql
                            ? interactive || (script != null) != (expression != null)
                            : script == null && expression == null && !quiet && limit == 100 && truncate == 50);
            if (light || sql)
                Request.check(sqlFile == null
                        && config == null
                        && bindings == null
                        && params.isEmpty()
                        && profile == null
                        && (!light || flags.isEmpty()));
            settings.apply(this);
            if (sql) {
                String text = interactive ? "" : script == null ? expression : Files.readString(script);
                Request.check(interactive || !text.isBlank());
                data = Request.JSON
                        .createObjectNode()
                        .put("command", "sql")
                        .put("interactive", interactive)
                        .put("input", text)
                        .put("format", format)
                        .put("quiet", quiet)
                        .put("limit", limit)
                        .put("truncate", truncate);
            } else data = light && !command.equals("plugins") ? null : Request.build(this);
        } catch (Exception invalid) {
            return error("INVALID", "DT-ARG");
        }
        ObjectNode result;
        try {
            var runtime = new SparkRuntime(
                    home, Path.of(System.getenv("SPARK_HOME")), compatibility.equals("strict"), settings);
            var drivers = new Drivers(runtime.drivers);
            Path base =
                    settings.dir("connectors", Path.of(System.getProperty("user.home"), ".datatunnel", "connectors"));
            try (var store = new PluginStore(base, runtime.release)) {
                if (command.equals("plugins") && !words.equals(List.of("plugins", "list")))
                    return store.access(words.subList(1, words.size()));
                store.access(List.of());
                try (var plan = new ModulePlan(runtime, store, data)) {
                    runtime.plan = plan;
                    if (data == null) {
                        result = Request.object(runtime.release.deepCopy());
                        result.remove("line");
                        result.put("java", System.getProperty("java.version")).put("state", "SUCCEEDED");
                        if (command.equals("doctor")) {
                            SparkRuntime.require(
                                    Files.isWritable(Path.of(System.getProperty("java.io.tmpdir"))), "tmp");
                            var checks = result.putObject("checks");
                            for (String check : List.of(
                                    "manifest", "core", "spark", "scala", "java", "dependencies", "permissions"))
                                checks.putObject(check)
                                        .put("status", "PASS")
                                        .put("expected", check)
                                        .put("fix", "");
                            result.set("propertySources", Request.JSON.valueToTree(settings.sources));
                            drivers.diagnose(result, connector, verbose, runtime);
                        }
                    } else if (light) result = Inventory.list(runtime);
                    else result = execute(runtime, data);
                }
            }
        } catch (IllegalArgumentException invalid) {
            return error("INVALID", "DT-ARG");
        } catch (Exception | LinkageError failure) {
            result = error("FAILED", "DT-DEP");
            if (light)
                result.putObject("checks")
                        .putObject("dependencies")
                        .put("status", "FAIL")
                        .put("expected", "matching runtime")
                        .put("fix", "Check SPARK_HOME, JAVA_HOME and SHA256SUMS");
        }
        result.put("command", command);
        if (data != null) {
            try {
                result.put("inputDigest", Request.digest(data));
            } catch (Exception invalid) {
                throw new IllegalStateException(invalid);
            }
            if (profile != null && result.path("state").asText().equals("SUCCEEDED")) {
                result.put("profile", profile);
                result.set("configOrigins", data.get("origins"));
            }
        }
        return result;
    }

    public static void main(String[] argv) {
        Main main = new Main();
        var cli = new CommandLine(main).setExpandAtFiles(false);
        for (String key : List.of(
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
                "--files")) {
            cli.getCommandSpec()
                    .addOption(Model.OptionSpec.builder(key)
                            .arity("1")
                            .type(String[].class)
                            .build());
        }
        ObjectNode result;
        try {
            var parsed = cli.parseArgs(argv);
            if (main.words != null
                    && !main.words.isEmpty()
                    && main.words.get(0).equals("sql")
                    && !parsed.hasMatchedOption("--format")) main.format = "table";
            if (main.help || List.of(argv).equals(List.of("help"))) {
                cli.usage(System.out);
                return;
            }
            for (var option : new LinkedHashSet<>(parsed.matchedOptions())) {
                if (option.type() == String[].class) {
                    for (String value : option.stringValues()) {
                        main.flags.add(option.longestName());
                        main.flags.add(value);
                    }
                }
            }
            result = main.handle();
        } catch (ParameterException invalid) {
            result = error("INVALID", "DT-ARG");
        }
        if ("sql".equals(main.command)) {
            String output = result.path("output").asText();
            if (!output.isEmpty()) System.out.println(output);
            result.remove("output");
            if (!"SUCCEEDED".equals(result.path("state").asText())) System.err.println(result);
        } else if ("table".equals(main.format) && result.has("plugins")) {
            System.out.println("NAME\tDIRECTION\tSTATUS\tVERSION\tSOURCE");
            for (var plugin : result.get("plugins"))
                plugin.get("directions").fields().forEachRemaining(entry -> {
                    var info = entry.getValue();
                    System.out.println(String.join(
                            "\t",
                            plugin.get("name").asText(),
                            entry.getKey(),
                            info.get("status").asText(),
                            info.get("version").asText(),
                            info.get("source").asText()));
                });
        } else if ("table".equals(main.format))
            result.fields().forEachRemaining(e -> System.out.println(e.getKey() + "\t" + e.getValue()));
        else System.out.println(result);
        System.exit(EXIT.get(result.get("state").asText()));
    }
}
