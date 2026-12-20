package com.superior.datatunnel.plugin.lake;

import java.io.IOException;
import java.net.URL;
import java.util.Collections;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/** Batch only. The declared runtime must be present before Spark starts. */
public enum LakeCatalog {
    PAIMON("org.apache.paimon.spark.SparkCatalog", "paimon-spark-"),
    ICEBERG("org.apache.iceberg.spark.SparkCatalog", "iceberg-spark-runtime-");

    private final String implementation;

    private final String artifact;

    LakeCatalog(String implementation, String artifact) {
        this.implementation = implementation;
        this.artifact = artifact;
    }

    public void verify(SparkSession spark) throws IOException {
        String version = spark.version();
        String suffix;
        if (version.startsWith("3.5.")) {
            suffix = "3.5_2.12";
        } else if (version.startsWith("4.1.")) {
            suffix = "4.1_2.13";
        } else {
            throw new IllegalArgumentException("Unsupported Spark " + version);
        }
        String expected = artifact + suffix + "-";
        var loader = Thread.currentThread().getContextClassLoader();
        List<URL> resources = Collections.list(loader.getResources(implementation.replace('.', '/') + ".class"));
        String path = resources.size() == 1 ? resources.get(0).getPath().split("!", 2)[0] : "";
        if (!path.substring(path.lastIndexOf('/') + 1).startsWith(expected) || !path.endsWith(".jar")) {
            throw new IllegalStateException(
                    "Missing, mixed or mismatched runtime. Require exactly one " + expected + "*.jar");
        }
        try {
            Class.forName(implementation, false, loader);
        } catch (ClassNotFoundException | LinkageError failure) {
            throw new IllegalStateException(
                    "Incompatible " + expected + " runtime for Java "
                            + Runtime.version().feature(),
                    failure);
        }
    }

    public void configure(SparkSession spark, String name, String warehouse) throws IOException {
        verify(spark);
        if (!name.matches("[A-Za-z][A-Za-z0-9_]*") || name.equalsIgnoreCase("spark_catalog") || warehouse.isBlank()) {
            throw new IllegalArgumentException("Expected an isolated catalog and warehouse");
        }
        String key = "spark.sql.catalog." + name;
        if (spark.conf().getOption(key).isDefined()) {
            throw new IllegalStateException("Catalog already configured");
        }
        spark.conf().set(key + ".warehouse", warehouse);
        if (this == ICEBERG) {
            spark.conf().set(key + ".type", "hadoop");
        }
        spark.conf().set(key, implementation);
    }

    private void checkTable(SparkSession spark, String table) throws IOException {
        verify(spark);
        if (!table.matches("[A-Za-z][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*){2}")
                || !implementation.equals(spark.conf().get("spark.sql.catalog." + table.split("\\.")[0], ""))) {
            throw new IllegalArgumentException("Expected a configured catalog.namespace.table for " + name());
        }
    }

    public Dataset<Row> read(SparkSession spark, String table) throws IOException {
        checkTable(spark, table);
        return spark.table(table);
    }

    public void append(Dataset<Row> input, String table) throws Exception {
        checkTable(input.sparkSession(), table);
        input.writeTo(table).append();
    }
}
