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

    public interface DataSourceProvider {
        Endpoint lookup(String name);
    }

    public interface ParameterResolver {
        Object resolve(String namespace, String name);
    }

    private final DataSourceProvider bindings;

    private final ParameterResolver resolver;

    private final Semaphore permits;

    private final ConnectionBudget budget;

    /** Share one instance across bindings using the same database capacity. */
    public static final class ConnectionBudget {
        private final Semaphore slots;

        public ConnectionBudget(int connections) {
            if (connections < 1) {
                throw new IllegalArgumentException("Positive JDBC connection budget required");
            }
            slots = new Semaphore(connections, true);
        }

        public int available() {
            return slots.availablePermits();
        }

        private <T> T reserve(int count, java.util.function.Supplier<T> action) {
            if (!slots.tryAcquire(count)) {
                throw new IllegalStateException("JDBC connection budget exhausted");
            }
            try {
                return action.get();
            } finally {
                slots.release(count);
            }
        }
    }

    public static final class Endpoint {
        private final String url;

        private final String type;

        private final Properties properties = new Properties();

        private final int readLimit;

        private final boolean allowQuery;

        public Endpoint(String type, String url, Properties properties) {
            this(type, url, properties, 1, false);
        }

        public Endpoint(String type, String url, Properties properties, int readLimit, boolean allowQuery) {
            if (readLimit < 1) {
                throw new IllegalArgumentException("Positive JDBC read limit required");
            }
            this.readLimit = readLimit;
            this.allowQuery = allowQuery;
            if (!url.startsWith("jdbc:" + type + ":")) {
                throw new IllegalArgumentException("JDBC type and URL mismatch");
            }
            this.url = url;
            this.type = type;
            this.properties.putAll(properties);
        }
    }

    private SparkJobs(DataSourceProvider bindings, ParameterResolver resolver, int limit, ConnectionBudget budget) {
        this.budget = budget;
        if (limit < 1) {
            throw new IllegalArgumentException("positive run limit required");
        }
        this.bindings = bindings;
        this.resolver = resolver;
        permits = new Semaphore(limit);
    }

    public static void bind(SparkSession session, Map<String, Endpoint> bindings, int limit) {
        bind(session, Map.copyOf(bindings)::get, (namespace, name) -> null, limit);
    }

    public static void bind(SparkSession session, DataSourceProvider provider, ParameterResolver resolver, int limit) {
        SESSIONS.put(session, new SparkJobs(provider, resolver, limit, new ConnectionBudget(Integer.MAX_VALUE)));
    }

    public static void bind(
            SparkSession session,
            DataSourceProvider provider,
            ParameterResolver resolver,
            int limit,
            ConnectionBudget budget) {
        if (session.sparkContext().getConf().getBoolean("spark.speculation", false)) {
            throw new IllegalArgumentException("Bounded JDBC requires spark.speculation=false");
        }
        SESSIONS.put(session, new SparkJobs(provider, resolver, limit, java.util.Objects.requireNonNull(budget)));
    }

    public static void unbind(SparkSession session) {
        SESSIONS.remove(session);
    }

    private Endpoint resolve(String type, String name, String path) {
        Endpoint endpoint;
        try {
            endpoint = bindings.lookup(name);
        } catch (RuntimeException failure) {
            endpoint = null;
        }
        if (endpoint == null || !type.equals(endpoint.type)) {
            throw new IllegalArgumentException(path + ".datasource binding unavailable for " + type);
        }
        return endpoint;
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
                Set.of(
                        "tableName",
                        "datasource",
                        "columns",
                        "syncMode",
                        "parallelism",
                        "query",
                        "partitionColumn",
                        "lowerBound",
                        "upperBound",
                        "windowColumn",
                        "windowStart",
                        "windowEnd"));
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
        int partitions = new JdbcRead(job.source.options).partitions;
        return new ExecutionPlan(
                job,
                Set.of("FULL"),
                partitions,
                partitions,
                List.of(new ExecutionPlan.Target(Set.of("APPEND"), ExecutionPlan.Guarantee.AT_LEAST_ONCE, partitions)));
    }

    public static RunReport submitJson(SparkSession session, String json) {
        return submit(session, JobJson.read(json));
    }

    public static RunReport submit(SparkSession session, DataTunnelJobSpec job) {
        return new Prepared(session, job, true).execute();
    }

    // Preserve the existing exception contract of submit() for SDK callers.
    static RunReport submitForCli(SparkSession session, DataTunnelJobSpec job) throws Exception {
        var prepared = new Prepared(session, job, true);
        try {
            return prepared.execute();
        } catch (Exception failure) {
            if (prepared.run.state() == SparkRun.State.FAILED || prepared.run.state() == SparkRun.State.CANCELLED) {
                return prepared.run.report();
            }
            throw failure;
        }
    }

    public static Map<String, Object> inspect(SparkSession session, DataTunnelJobSpec job) {
        return new Prepared(session, job, false).inspect();
    }

    private static final class Prepared {
        private final ConnectionBudget budget;

        private final JdbcRead read;

        private final SparkRun run;

        private final ExecutionPlan plan;

        private final JobBindings parameters;

        private final Endpoint in;

        private final Endpoint out;

        private final Properties reader;

        private final Properties writer;

        private final String table;

        private final String dest;

        private final java.util.function.UnaryOperator<org.apache.spark.sql.Dataset<org.apache.spark.sql.Row>> window;

        private Prepared(SparkSession session, DataTunnelJobSpec job, boolean execute) {
            plan = plan(job);
            read = new JdbcRead(job.source.options);
            var bound = SESSIONS.get(session);
            if (bound == null) {
                throw new IllegalStateException("No JDBC bindings for session");
            }
            budget = bound.budget;
            var source = job.source.options;
            var sink = job.sinks.get(0);
            run = execute
                    ? new SparkRun(
                            session,
                            job.jobId,
                            source.get("datasource") + "." + source.getOrDefault("tableName", "query"),
                            bound.permits)
                    : null;
            parameters = new JobBindings(bound.resolver, execute ? run.runId : null);
            window = parameters.window(source);
            table = source.containsKey("query") ? null : parameters.identifier(source, "tableName", "source.options");
            dest = parameters.identifier(sink.options, "tableName", "sinks[0].options");
            in = bound.resolve(
                    job.source.type, parameters.identifier(source, "datasource", "source.options"), "source.options");
            out = bound.resolve(
                    sink.type,
                    parameters.identifier(sink.options, "datasource", "sinks[0].options"),
                    "sinks[0].options");
            if (read.partitions > in.readLimit) {
                throw new IllegalArgumentException("source.options.parallelism exceeds JDBC read limit");
            }
            if (table == null && !in.allowQuery) {
                throw new IllegalArgumentException("Custom query not enabled on source connection");
            }
            if (in.url.equals(out.url) && (table == null || dest.equalsIgnoreCase(table))) {
                throw new IllegalArgumentException("Cannot append into source table");
            }
            JdbcInspection.requireDriver(in.url, "source");
            JdbcInspection.requireDriver(out.url, "sinks[0]");
            reader = parameters.properties(in.properties, "source.connection");
            writer = parameters.properties(out.properties, "sinks[0].connection");
            if (sink.options.containsKey("batchSize")) {
                writer.setProperty("batchsize", sink.options.get("batchSize").toString());
            }
        }

        private Map<String, Object> inspect() {
            return budget.reserve(
                    1,
                    () -> JdbcInspection.describe(
                            plan, parameters.origins, in.url, reader, table, out.url, writer, dest));
        }

        private RunReport execute() {
            // One writer, one driver connection and at most one reader per planned partition.
            return budget.reserve(Math.addExact(read.partitions, 2), this::transfer);
        }

        private RunReport transfer() {
            var columns = ((List<?>) plan.job.source.options.get("columns"))
                    .stream().map(v -> functions.col(v.toString())).toArray(org.apache.spark.sql.Column[]::new);
            var report = run.transfer(
                    s -> window.apply(read.read(s, in.url, table, reader)).select(columns),
                    rows -> (plan.parallelism > 1 ? rows.repartition(1) : rows.coalesce(1))
                            .write()
                            .mode(SaveMode.Append)
                            .jdbc(out.url, dest, writer));
            return new RunReport(
                    report.jobId,
                    report.runId,
                    report.unitId,
                    report.attempt,
                    report.state,
                    report.readRows,
                    report.committedRows,
                    parameters.origins);
        }
    }
}
