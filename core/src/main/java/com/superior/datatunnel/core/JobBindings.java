package com.superior.datatunnel.core;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;

/** One resolution pass per attempt. Values are never treated as SQL or as new references. */
final class JobBindings {
    private static final Pattern REF = Pattern.compile("\\$\\{(param|env|conf|secret|runtime)\\.([A-Za-z_][\\w.-]*)}");

    private final SparkJobs.ParameterResolver resolver;

    private final String runId;

    private final Map<String, Object> values = new LinkedHashMap<>();

    final Map<String, String> origins = new LinkedHashMap<>();

    JobBindings(SparkJobs.ParameterResolver resolver, String runId) {
        this.resolver = resolver;
        this.runId = runId;
    }

    private Object resolve(Object input, String path, boolean credential) {
        if (!(input instanceof String) || !input.toString().contains("${")) {
            return input;
        }
        var ref = REF.matcher(input.toString());
        if (!ref.matches()
                || (credential
                        ? !ref.group(1).matches("secret|env")
                        : ref.group(1).equals("secret"))) {
            throw new IllegalArgumentException(path + " invalid reference");
        }
        String domain = ref.group(1);
        String key = ref.group(2);
        String name = domain + "." + key;
        Object value;
        try {
            value = values.computeIfAbsent(name, ignored -> {
                if (domain.equals("runtime")) {
                    return key.equals("run_id") ? runId : null;
                }
                return resolver.resolve(domain, key);
            });
        } catch (RuntimeException failure) {
            value = null;
        }
        if (value == null) {
            throw new IllegalArgumentException(path + " unresolved " + name);
        }
        origins.put(
                path,
                name + (credential ? " [redacted]" : " " + value.getClass().getSimpleName()));
        return value;
    }

    Properties properties(Properties template, String path) {
        var result = new Properties();
        for (String key : template.stringPropertyNames()) {
            var value = resolve(template.getProperty(key), path + "." + key, true);
            if (!(value instanceof String)) {
                throw new IllegalArgumentException(path + "." + key + " requires string");
            }
            result.setProperty(key, (String) value);
        }
        return result;
    }

    String identifier(Map<String, Object> options, String key, String path) {
        var value = resolve(options.get(key), path + "." + key, false);
        if (!(value instanceof String) || !((String) value).matches("[A-Za-z_][A-Za-z0-9_]*")) {
            throw new IllegalArgumentException(path + "." + key + " requires a simple identifier");
        }
        return (String) value;
    }

    private Object boundary(Map<String, Object> source, String key) {
        Object value = resolve(source.get(key), "source.options." + key, false);
        if (value instanceof Integer
                || value instanceof Long
                || value instanceof java.math.BigDecimal
                || value instanceof java.time.LocalDate
                || value instanceof java.time.Instant) {
            return value;
        }
        throw new IllegalArgumentException("source.options." + key + " requires a numeric, date or instant bound");
    }

    java.util.function.UnaryOperator<Dataset<Row>> window(Map<String, Object> source) {
        if (!source.containsKey("windowColumn")
                && !source.containsKey("windowStart")
                && !source.containsKey("windowEnd")) {
            return rows -> rows;
        }
        String column = identifier(source, "windowColumn", "source.options");
        Object start = boundary(source, "windowStart");
        Object end = boundary(source, "windowEnd");
        if (!start.getClass().equals(end.getClass())) {
            throw new IllegalArgumentException("source.options.windowEnd type mismatch");
        }
        return rows -> rows.filter(functions
                .col(column)
                .geq(functions.lit(start))
                .and(functions.col(column).lt(functions.lit(end))));
    }
}
