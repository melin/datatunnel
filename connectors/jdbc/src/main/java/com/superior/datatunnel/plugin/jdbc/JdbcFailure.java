package com.superior.datatunnel.plugin.jdbc;

import java.sql.SQLException;

/** Driver state retained beneath either Spark dialect exception. Classification never schedules a retry. */
public final class JdbcFailure {
    public enum Category {
        CONSTRAINT,
        CONNECTION,
        OTHER
    }

    private final String sqlState;

    private final Category category;

    private JdbcFailure(String state) {
        sqlState = state;
        if (state != null && state.startsWith("23")) {
            category = Category.CONSTRAINT;
        } else if (state != null && state.startsWith("08")) {
            category = Category.CONNECTION;
        } else {
            category = Category.OTHER;
        }
    }

    public static JdbcFailure from(Throwable error) {
        for (int i = 0; error != null && i < 32; i++, error = error.getCause()) {
            if (error instanceof SQLException && ((SQLException) error).getSQLState() != null) {
                return new JdbcFailure(((SQLException) error).getSQLState());
            }
        }
        return new JdbcFailure(null);
    }

    public String getSqlState() {
        return sqlState;
    }

    public Category getCategory() {
        return category;
    }
}
