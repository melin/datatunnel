package com.superior.datatunnel.api;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ServiceLoader;

/** Vendor extensions stay on the shared API class loader. */
public interface JdbcDialectProvider extends Serializable {
    String identifier();

    String quote(String identifier);

    default DatabaseMetaData metadata(Connection connection) throws SQLException {
        return connection.getMetaData();
    }

    default String typeName(int jdbcType) {
        return java.sql.JDBCType.valueOf(jdbcType).getName();
    }

    default int[] writeBatch(Statement statement) throws SQLException {
        return statement.executeBatch();
    }

    static JdbcDialectProvider lookup(String name) {
        JdbcDialectProvider result = null;
        for (var candidate : ServiceLoader.load(JdbcDialectProvider.class)) {
            if (name.equalsIgnoreCase(candidate.identifier())) {
                if (result != null) {
                    throw new IllegalArgumentException(
                            "Duplicate JDBC dialect " + result.getClass() + " and " + candidate.getClass());
                }
                result = candidate;
            }
        }
        if (result == null) {
            throw new IllegalArgumentException("Missing JDBC dialect " + name);
        }
        return result;
    }
}
