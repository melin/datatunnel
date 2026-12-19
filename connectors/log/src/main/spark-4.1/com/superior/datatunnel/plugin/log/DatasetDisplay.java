package com.superior.datatunnel.plugin.log;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

final class DatasetDisplay {
    private DatasetDisplay() {}

    static String show(Dataset<Row> dataset, int rows, int truncate, boolean vertical) {
        return ((org.apache.spark.sql.classic.Dataset<Row>) dataset).showString(rows, truncate, vertical);
    }
}
