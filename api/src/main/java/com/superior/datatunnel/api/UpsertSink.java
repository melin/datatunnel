package com.superior.datatunnel.api;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/** Implementations inspect the actual destination. Unknown or partial keys must not be advertised. */
public interface UpsertSink extends DataTunnelSink {
    final class Target {
        public final String version;

        public final Set<List<String>> uniqueKeys;

        public Target(String version, Set<List<String>> uniqueKeys) {
            if (version == null || version.isBlank()) {
                throw new IllegalArgumentException("Missing target version");
            }
            this.version = version;
            this.uniqueKeys =
                    uniqueKeys.stream().map(List::copyOf).collect(java.util.stream.Collectors.toUnmodifiableSet());
        }
    }

    Target inspect(String table) throws IOException;

    void upsert(String table, List<String> keys, Dataset<Row> rows) throws IOException;
}
