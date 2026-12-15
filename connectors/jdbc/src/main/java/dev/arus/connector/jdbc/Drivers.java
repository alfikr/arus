package dev.arus.connector.jdbc;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;

/**
 * This plugin's own JDBC drivers, used directly instead of through {@link DriverManager}.
 *
 * All plugins of a job share one classloader (spec §5.7), and each bundles its drivers relocated. A driver registers
 * itself with the JVM-wide DriverManager when its class initializes, and DriverManager hands a URL to the first
 * registered driver that accepts it. Another plugin asking DriverManager for {@code jdbc:postgresql:} (Debezium in
 * the CDC source does) could then get a connection of this plugin's relocated driver and fail casting it to its own.
 * So this plugin connects through its driver instances and takes them out of DriverManager again.
 */
final class Drivers {
    private Drivers() {}

    private static final Driver POSTGRES = own(new org.postgresql.Driver());
    private static final Driver MYSQL = own(mysql());

    private static Driver mysql() {
        try {
            return new com.mysql.cj.jdbc.Driver();
        } catch (SQLException e) {
            throw new IllegalStateException("MySQL driver", e);
        }
    }

    private static Driver own(Driver d) {
        for (var e = DriverManager.getDrivers(); e.hasMoreElements(); ) {
            Driver r = e.nextElement();
            if (r.getClass() == d.getClass()) {
                try {
                    DriverManager.deregisterDriver(r);
                } catch (SQLException ignored) {
                    // not registered by this classloader; nothing to take back
                }
            }
        }
        return d;
    }

    static Connection connect(String url, Properties p) throws SQLException {
        Driver d = url.startsWith("jdbc:postgresql:") ? POSTGRES : url.startsWith("jdbc:mysql:") ? MYSQL : null;
        if (d == null) throw new SQLException("no driver for this URL (postgresql and mysql are supported)", "08001");
        Connection c = d.connect(url, p);
        if (c == null) throw new SQLException("the driver does not accept this URL", "08001");
        return c;
    }
}
