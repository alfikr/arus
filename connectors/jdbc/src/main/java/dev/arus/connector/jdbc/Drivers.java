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

    /**
     * Loaded on the first MySQL URL only. Connector/J starts a thread that closes abandoned connections when its
     * driver class loads; this plugin closes every connection it opens, and the thread would keep the job's
     * classloader after the job (roadmap M1.5 finding 20), so it is switched off first. The property name is
     * relocated together with the driver, so it concerns this plugin's copy only.
     */
    private static final class MySql {
        static final Driver DRIVER;

        static {
            if (System.getProperty("com.mysql.cj.disableAbandonedConnectionCleanup") == null)
                System.setProperty("com.mysql.cj.disableAbandonedConnectionCleanup", "true");
            try {
                DRIVER = own(new com.mysql.cj.jdbc.Driver());
            } catch (SQLException e) {
                throw new IllegalStateException("MySQL driver", e);
            }
        }
    }

    /** Loaded on the first SQL Server URL only, like the MySQL driver. */
    private static final class SqlServer {
        static final Driver DRIVER = own(new com.microsoft.sqlserver.jdbc.SQLServerDriver());
    }

    /**
     * Deregisters every JDBC driver of this plugin's classloader that is still in DriverManager (this plugin's own
     * are taken out when they load, but another library of the job, such as Calcite in arus-job.jar, may have put
     * one there): run when Flink releases the job's classloader. DriverManager lets only a class that can see a
     * driver deregister it, so this is done here, in the plugin's classloader.
     */
    static void deregisterAll() {
        ClassLoader own = Drivers.class.getClassLoader();
        for (var e = DriverManager.getDrivers(); e.hasMoreElements(); ) {
            Driver d = e.nextElement();
            if (d.getClass().getClassLoader() != own) continue;
            try {
                DriverManager.deregisterDriver(d);
            } catch (SQLException | SecurityException ignored) {
                // nothing more to do; the classloader then stays until the process ends
            }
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
        Driver d = url.startsWith("jdbc:postgresql:") ? POSTGRES : url.startsWith("jdbc:mysql:") ? MySql.DRIVER
                : url.startsWith("jdbc:sqlserver:") ? SqlServer.DRIVER : null;
        if (d == null) throw new SQLException("no driver for this URL (postgresql, mysql and sqlserver are supported)", "0A000");
        Connection c = d.connect(url, p);
        if (c == null) throw new SQLException("the driver does not accept this URL", "0A000");
        return c;
    }
}
