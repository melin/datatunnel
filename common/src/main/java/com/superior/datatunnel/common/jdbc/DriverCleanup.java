package com.superior.datatunnel.common.jdbc;

import java.sql.DriverManager;
import java.sql.SQLException;

/** DriverManager filters registrations by the caller class loader. Run inside the driver loader. */
public final class DriverCleanup implements Runnable {
    @Override
    public void run() {
        var drivers = DriverManager.getDrivers();
        while (drivers.hasMoreElements()) {
            var driver = drivers.nextElement();
            if (driver.getClass().getClassLoader() == getClass().getClassLoader()) {
                try {
                    DriverManager.deregisterDriver(driver);
                } catch (SQLException error) {
                    throw new IllegalStateException("Cannot release JDBC driver", error);
                }
            }
        }
    }
}
