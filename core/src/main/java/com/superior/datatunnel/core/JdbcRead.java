package com.superior.datatunnel.core;

import java.util.Map;
import java.util.Properties;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/** Range bounds are stride hints. A separate typed window supplies business filters. */
public final class JdbcRead {
    private final String query;

    private final String column;

    private final long lower;

    private final long upper;

    public final int partitions;

    public JdbcRead(Map<String, Object> source) {
        boolean custom = source.containsKey("query");
        if (custom == source.containsKey("tableName")) {
            throw new IllegalArgumentException("Exactly one of source.options.query and tableName required");
        }
        Object text = source.get("query");
        if (custom
                && (!(text instanceof String)
                        || !text.toString().matches("(?is)\\s*select\\s+[^;]+")
                        || text.toString().contains("${"))) {
            throw new IllegalArgumentException("source.options.query requires one bound SELECT");
        }
        query = (String) text;
        boolean range = source.containsKey("partitionColumn")
                || source.containsKey("lowerBound")
                || source.containsKey("upperBound");
        if (range) {
            Object key = source.get("partitionColumn");
            if (custom || !(key instanceof String) || !key.toString().matches("[A-Za-z_][A-Za-z0-9_]*")) {
                throw new IllegalArgumentException("Range requires a table and simple partitionColumn");
            }
            column = (String) key;
            lower = bound(source, "lowerBound");
            upper = bound(source, "upperBound");
            partitions = ((Number) source.getOrDefault("parallelism", 1)).intValue();
            if (lower >= upper || partitions < 1) {
                throw new IllegalArgumentException("Invalid JDBC range bounds or parallelism");
            }
        } else {
            column = null;
            lower = 0;
            upper = 0;
            partitions = 1;
        }
    }

    private static long bound(Map<String, Object> source, String key) {
        var value = source.get(key);
        if (!(value instanceof Long || value instanceof Integer || value instanceof java.math.BigInteger)) {
            throw new IllegalArgumentException("source.options." + key + " requires an integer");
        }
        try {
            return Long.parseLong(value.toString());
        } catch (NumberFormatException overflow) {
            throw new IllegalArgumentException("source.options." + key + " out of range");
        }
    }

    public Dataset<Row> read(SparkSession spark, String url, String table, Properties properties) {
        if (query != null) {
            return spark.read().jdbc(url, "(" + query + ") dt_query", properties);
        }
        if (column == null) {
            return spark.read().jdbc(url, table, properties);
        }
        return spark.read().jdbc(url, table, column, lower, upper, partitions, properties);
    }
}
