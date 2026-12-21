package com.superior.datatunnel.cli;

import java.nio.file.*;
import java.util.*;

final class Configuration {
    final Map<String, String> values = new LinkedHashMap<>();
    final Map<String, String> sources = new TreeMap<>();
    static final Map<String, String> FLAGS = Map.of(
            "--master",
            "spark.master",
            "--name",
            "spark.app.name",
            "--num-executors",
            "spark.executor.instances",
            "--executor-memory",
            "spark.executor.memory",
            "--driver-memory",
            "spark.driver.memory",
            "--executor-cores",
            "spark.executor.cores",
            "--queue",
            "spark.yarn.queue",
            "--deploy-mode",
            "spark.submit.deployMode");

    static boolean sensitive(String key) {
        return key.matches(
                "(?i).*(password|passwd|secret|credential|token|access[._-]?key|private[._-]?key|authorization).*");
    }

    void layer(Path file, String name) throws Exception {
        var props = new Properties() {
            @Override
            public synchronized Object put(Object key, Object value) {
                Request.check(!containsKey(key));
                return super.put(key, value);
            }
        };
        try (var in = Files.newBufferedReader(file)) {
            props.load(in);
        }
        for (String k : props.stringPropertyNames()) {
            Request.check(FLAGS.containsValue(k)
                    || Set.of("datatunnel.drivers.dir", "datatunnel.connectors.dir")
                            .contains(k)
                    || k.matches("spark\\.(sql\\.[A-Za-z0-9_.]+|default\\.parallelism|task\\.cpus)"));
            set(k, props.getProperty(k), name);
        }
    }

    void set(String k, String v, String source) {
        Request.check(!v.isBlank() && !sensitive(k) && !v.contains("${") && !v.contains("\n") && !v.contains("\r"));
        values.put(k, v);
        sources.put(k, source);
    }

    Path dir(String key, Path fallback) {
        return Path.of(values.getOrDefault(
                "datatunnel." + key + ".dir",
                System.getenv()
                        .getOrDefault("DATATUNNEL_" + key.toUpperCase(Locale.ROOT) + "_DIR", fallback.toString())));
    }

    void apply(Main main) throws Exception {
        Path conf = main.confDir != null
                ? main.confDir
                : Path.of(System.getenv()
                        .getOrDefault(
                                "DATATUNNEL_CONF_DIR", main.home.resolve("conf").toString()));
        if (main.confDir != null) Request.check(Files.isDirectory(conf));
        Path defaults = conf.resolve("datatunnel-defaults.conf");
        if (Files.exists(defaults)) layer(defaults, "defaults");
        if (main.properties != null) layer(main.properties, "properties");
        if (main.bindings == null) main.bindings = conf.resolve("connections.json");
        var args = new ArrayList<>(main.flags);
        main.flags.clear();
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < args.size(); i += 2) {
            String flag = args.get(i), v = args.get(i + 1), k = FLAGS.get(flag);
            if (flag.equals("--conf")) {
                int eq = v.indexOf('=');
                Request.check(eq > 0);
                k = v.substring(0, eq);
                Request.check(
                        k.startsWith("spark.") && !FLAGS.containsValue(k) || k.equals("spark.executor.instances"));
                v = v.substring(eq + 1);
            }
            if (k == null) {
                main.flags.addAll(List.of(flag, v));
                continue;
            }
            Request.check(seen.add(k));
            set(k, v, "cli");
        }
        values.forEach((k, v) -> {
            if (!k.startsWith("spark.")) return;
            String flag = FLAGS.entrySet().stream()
                    .filter(e -> e.getValue().equals(k))
                    .map(Map.Entry::getKey)
                    .findFirst()
                    .orElse("--conf");
            main.flags.addAll(List.of(flag, flag.equals("--conf") ? k + "=" + v : v));
        });
    }
}
