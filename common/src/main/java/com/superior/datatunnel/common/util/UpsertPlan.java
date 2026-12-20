package com.superior.datatunnel.common.util;

import com.superior.datatunnel.api.UpsertSink;
import java.io.IOException;
import java.util.List;
import java.util.Set;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public final class UpsertPlan {
    private final UpsertSink sink;

    public final String table;

    public final String version;

    public final List<String> keys;

    UpsertPlan(UpsertSink sink, String table, String version, List<String> keys) throws IOException {
        this.sink = sink;
        this.table = table;
        this.version = version;
        this.keys = List.copyOf(keys);
        if (keys.isEmpty()
                || keys.stream().anyMatch(String::isBlank)
                || Set.copyOf(keys).size() != keys.size()) {
            throw new IllegalArgumentException("UPSERT requires distinct key columns");
        }
        check();
    }

    private void check() throws IOException {
        var target = sink.inspect(table);
        if (!target.version.equals(version)) {
            throw new IllegalArgumentException("UPSERT target version mismatch");
        }
        if (!target.uniqueKeys.contains(keys)) {
            throw new IllegalArgumentException("UPSERT requires a matching unique key " + keys);
        }
    }

    public void execute(Dataset<Row> rows) throws IOException {
        check();
        for (String key : keys) {
            rows.schema().fieldIndex(key);
        }
        sink.upsert(table, keys, rows);
    }
}
