package com.superior.datatunnel.core;

import com.superior.datatunnel.sdk.DataTunnelJobSpec;
import com.superior.datatunnel.sdk.ExecutionPlan;
import com.superior.datatunnel.sdk.JobJson;
import com.superior.datatunnel.sdk.RunReport;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.Semaphore;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

/** Session-local bindings for the full JDBC copy protocol. Credentials never enter JobSpec. */
public final class SparkJobs {
    private static final Map<SparkSession, SparkJobs> SESSIONS = Collections.synchronizedMap(new WeakHashMap<>());

    private final Map<String, Endpoint> bindings;

    private final Semaphore permits;

    public static final class Endpoint {
        private final String url;

        private final String type;

        private final Properties properties = new Properties();

        public Endpoint(String type, String url, Properties properties) {
            if (!url.startsWith("jdbc:" + type + ":")) {
                throw new IllegalArgumentException("JDBC type and URL mismatch");
            }
            this.url = url;
            this.type = type;
            this.properties.putAll(properties);
        }
    }

    private SparkJobs(Map<String, Endpoint> bindings, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("positive run limit required");
        }
        this.bindings = Map.copyOf(bindings);
        permits = new Semaphore(limit);
    }

    public static void bind(SparkSession session, Map<String, Endpoint> bindings, int limit) {
        SESSIONS.put(session, new SparkJobs(bindings, limit));
    }

    public static void unbind(SparkSession session) {
        SESSIONS.remove(session);
    }

    private Endpoint resolve(String type, Map<String, Object> options, String path) {
        String name = identifier(options, "datasource", path);
        Endpoint endpoint = bindings.get(name);
        if (endpoint == null || !type.equals(endpoint.type)) {
            throw new IllegalArgumentException(path + ".datasource binding unavailable for " + type);
        }
        return endpoint;
    }

    private static String identifier(Map<String, Object> options, String key, String path) {
        var value = options.get(key);
        if (!(value instanceof String) || !((String) value).matches("[A-Za-z_][A-Za-z0-9_]*")) {
            throw new IllegalArgumentException(path + "." + key + " requires a simple identifier");
        }
        return (String) value;
    }

    private static void validate(Map<String, Object> opts, String path, Set<String> keys) {
        for (String key : opts.keySet()) {
            if (!keys.contains(key)) {
                throw new IllegalArgumentException("Unsupported " + path + "." + key);
            }
        }
    }

    public static ExecutionPlan plan(DataTunnelJobSpec job) {
        if (job.sinks.size() != 1) {
            throw new IllegalArgumentException("One JDBC sink required");
        }
        validate(job.options, "options", Set.of("maxRetries", "guarantee"));
        if (((Number) job.options.getOrDefault("maxRetries", 0)).intValue() != 0) {
            throw new IllegalArgumentException("Automatic JDBC retries unavailable");
        }
        validate(
                job.source.options,
                "source.options",
                Set.of("tableName", "datasource", "columns", "syncMode", "parallelism"));
        var sink = job.sinks.get(0);
        validate(
                sink.options,
                "sinks[0].options",
                Set.of("tableName", "datasource", "columns", "writeMode", "batchSize", "guarantee"));
        var columns = job.source.options.get("columns");
        if (!(columns instanceof List) || !columns.equals(sink.options.get("columns"))) {
            throw new IllegalArgumentException("Matching explicit source and sink columns required");
        }
        for (Object column : (List<?>) columns) {
            if (!column.toString().matches("[A-Za-z_][A-Za-z0-9_]*")) {
                throw new IllegalArgumentException("columns requires simple identifiers");
            }
        }
        return new ExecutionPlan(
                job,
                Set.of("FULL"),
                1,
                1,
                List.of(new ExecutionPlan.Target(Set.of("APPEND"), ExecutionPlan.Guarantee.AT_LEAST_ONCE, 1)));
    }

    public static RunReport submitJson(SparkSession session, String json) {
        return submit(session, JobJson.read(json));
    }

    public static RunReport submit(SparkSession session, DataTunnelJobSpec job) {
        var plan = plan(job);
        var bound = SESSIONS.get(session);
        if (bound == null) {
            throw new IllegalStateException("No JDBC bindings for session");
        }
        var source = job.source.options;
        var sink = job.sinks.get(0);
        var in = bound.resolve(job.source.type, source, "source.options");
        var out = bound.resolve(sink.type, sink.options, "sinks[0].options");
        String table = identifier(source, "tableName", "source.options");
        String dest = identifier(sink.options, "tableName", "sinks[0].options");
        if (in.url.equals(out.url) && dest.equalsIgnoreCase(table)) {
            throw new IllegalArgumentException("Cannot append into source table");
        }
        var columns = ((List<?>) source.get("columns"))
                .stream().map(v -> functions.col(v.toString())).toArray(org.apache.spark.sql.Column[]::new);
        var run = new SparkRun(session, job.jobId, source.get("datasource") + "." + table, bound.permits);
        var writer = new Properties();
        writer.putAll(out.properties);
        if (sink.options.containsKey("batchSize")) {
            writer.setProperty("batchsize", sink.options.get("batchSize").toString());
        }
        return run.transfer(s -> s.read().jdbc(in.url, table, in.properties).select(columns), rows -> rows.coalesce(
                        plan.parallelism)
                .write()
                .mode(SaveMode.Append)
                .jdbc(out.url, dest, writer));
    }
}
