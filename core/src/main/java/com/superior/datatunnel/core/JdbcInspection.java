package com.superior.datatunnel.core;

import com.superior.datatunnel.sdk.ExecutionPlan;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/** Metadata only. Never run a test query or attempt a write to infer permissions. */
final class JdbcInspection {
    private JdbcInspection() {}

    static void requireDriver(String url, String path) {
        try {
            DriverManager.getDriver(url);
        } catch (SQLException failure) {
            throw new IllegalArgumentException(path + " JDBC driver unavailable");
        }
    }

    private static Map<String, String> columns(String url, Properties properties, String table) {
        var result = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
        try (var connection = DriverManager.getConnection(url, properties)) {
            var meta = connection.getMetaData();
            String name = meta.storesUpperCaseIdentifiers()
                    ? table.toUpperCase(Locale.ROOT)
                    : meta.storesLowerCaseIdentifiers() ? table.toLowerCase(Locale.ROOT) : table;
            try (var rows = meta.getColumns(connection.getCatalog(), connection.getSchema(), name, null)) {
                while (rows.next()) {
                    if (name.equals(rows.getString("TABLE_NAME"))) {
                        result.put(
                                rows.getString("COLUMN_NAME"),
                                rows.getString("TYPE_NAME") + "(" + rows.getInt("COLUMN_SIZE") + ","
                                        + rows.getInt("DECIMAL_DIGITS") + ")");
                    }
                }
            }
        } catch (SQLException | RuntimeException unavailable) {
            return Map.of();
        }
        return result;
    }

    static Map<String, Object> describe(
            ExecutionPlan plan,
            Map<String, String> origins,
            String source,
            Properties reader,
            String table,
            String target,
            Properties writer,
            String dest) {
        Map<String, String> input = table == null ? Map.of() : columns(source, reader, table);
        var output = columns(target, writer, dest);
        var differences = new ArrayList<String>();
        for (Object column : (List<?>) plan.job.source.options.get("columns")) {
            String name = column.toString();
            if (!input.containsKey(name)) {
                differences.add("source missing or unknown: " + name);
            }
            if (!output.containsKey(name)) {
                differences.add("sink missing or unknown: " + name);
            } else if (input.containsKey(name) && !input.get(name).equals(output.get(name))) {
                differences.add(name + ": " + input.get(name) + " -> " + output.get(name));
            }
        }
        return Map.of(
                "permissions",
                "UNKNOWN",
                "origins",
                origins,
                "columnDifferences",
                differences,
                "capabilities",
                plan.guarantees,
                "plan",
                Map.of(
                        "read",
                        plan.readMode,
                        "write",
                        plan.writeModes,
                        "parallelism",
                        plan.parallelism,
                        "window",
                        plan.job.source.options.containsKey("windowColumn")));
    }
}
