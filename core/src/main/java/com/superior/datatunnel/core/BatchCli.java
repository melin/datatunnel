package com.superior.datatunnel.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.superior.datatunnel.sdk.JobJson;
import com.superior.datatunnel.sdk.JobSql;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.spark.sql.SparkSession;

/** Local SparkSubmit bridge. Only the launcher owns stdout and the exit contract. */
public final class BatchCli {
    private BatchCli() {}

    private static final ObjectMapper JSON = new ObjectMapper();

    private static Map<String, Object> execute(Path reportPath) throws Exception {
        var request = JSON.readTree(System.in);
        String command = request.path("command").asText();
        if (command.equals("plugins")) {
            var registry = new com.superior.datatunnel.common.util.ConnectorRegistry(
                    org.apache.spark.package$.MODULE$.SPARK_VERSION(), scala.util.Properties.versionNumberString());
            return Map.of("state", "SUCCEEDED", "plugins", registry.inventory());
        }
        String content = request.path("input").asText();
        var spec = request.path("sql").asBoolean() ? JobSql.parse(content) : JobJson.read(content);
        SparkJobs.plan(spec);
        if (request.hasNonNull("profile")) {
            for (Object name : new Object[] {
                spec.source.options.get("datasource"), spec.sinks.get(0).options.get("datasource")
            }) {
                if (String.valueOf(name).startsWith("${param.")) {
                    throw new IllegalArgumentException("Profile binding cannot come from a parameter");
                }
            }
        }
        var endpoints = new HashMap<String, SparkJobs.Endpoint>();
        request.path("connections").fields().forEachRemaining(entry -> {
            var node = entry.getValue();
            var props = new Properties();
            for (String key : java.util.List.of("user", "password")) {
                if (node.has(key)) {
                    props.setProperty(key, node.get(key).asText());
                }
            }
            endpoints.put(
                    entry.getKey(),
                    new SparkJobs.Endpoint(
                            node.path("type").asText(),
                            node.path("url").asText(),
                            props,
                            node.path("readLimit").asInt(1),
                            false));
        });
        try (var session = SparkSession.builder()
                        .appName("datatunnel-cli")
                        .config("spark.ui.enabled", "false")
                        .getOrCreate();
                var modules = com.superior.datatunnel.common.util.ModuleSpace.open(
                        session.sparkContext().getConf().get("spark.datatunnel.modules", ""))) {
            ClusterResources.check(session, reportPath);
            SparkJobs.bind(
                    session,
                    endpoints::get,
                    (domain, key) -> {
                        if (domain.equals("env")) {
                            return System.getenv(key);
                        }
                        return request.path(domain).path(key).textValue();
                    },
                    1);
            try {
                if (command.equals("run")) {
                    var report = SparkJobs.submitForCli(session, spec);
                    if ("UNKNOWN".equals(report.origins.get("commit"))) {
                        return Map.of(
                                "state", report.state.name(), "errorCode", "DT-COMMIT-UNKNOWN", "runId", report.runId);
                    }
                    if (!report.state.name().equals("SUCCEEDED")) {
                        return Map.of("state", report.state.name(), "errorCode", "DT-RUN", "runId", report.runId);
                    }
                    return Map.of("state", report.state.name(), "report", report);
                }
                if (!command.equals("validate") && !command.equals("explain")) {
                    throw new IllegalArgumentException();
                }
                var inspection = SparkJobs.inspect(session, spec);
                return Map.of("state", "SUCCEEDED", "inspection", inspection);
            } finally {
                SparkJobs.unbind(session);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, Object> result;
        try {
            result = execute(Path.of(args[0]));
        } catch (IllegalArgumentException invalid) {
            result = Map.of("state", "INVALID");
        } catch (LinkageError missing) {
            result = Map.of("state", "FAILED", "errorCode", "DT-DEP");
        } catch (Exception failure) {
            result = Map.of("state", "FAILED", "errorCode", "DT-UNKNOWN");
        }
        JSON.writeValue(Path.of(args[0]).toFile(), result);
    }
}
