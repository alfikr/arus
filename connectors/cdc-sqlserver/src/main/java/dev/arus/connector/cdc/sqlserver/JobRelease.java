package dev.arus.connector.cdc.sqlserver;

import dev.arus.connector.cdc.common.JobResources;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import org.apache.flink.cdc.connectors.base.relational.connection.JdbcConnectionPools;
import org.apache.flink.cdc.connectors.sqlserver.source.dialect.SqlServerPooledDataSourceFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What this plugin leaves in the JVM after a job, taken back so that the job's classloader can be collected (roadmap
 * M1.5 finding 20), as in arus.cdc-postgres: Flink CDC's static Hikari connection pools, and the JDBC drivers of the
 * job's classloader in DriverManager, among them this plugin's relocated SQL Server driver, which Debezium finds
 * through DriverManager.
 */
final class JobRelease implements JobResources {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(JobRelease.class);
    static final String HOOK = "arus.cdc-sqlserver.release";

    @Override public String hook() { return HOOK; }

    @Override
    public void ensureDriver() throws SQLException {
        for (var e = DriverManager.getDrivers(); e.hasMoreElements(); )
            if (e.nextElement().getClass() == com.microsoft.sqlserver.jdbc.SQLServerDriver.class) return;
        DriverManager.registerDriver(new com.microsoft.sqlserver.jdbc.SQLServerDriver());
    }

    @Override
    public void release() {
        try {
            JdbcConnectionPools.getInstance(new SqlServerPooledDataSourceFactory()).clear();
        } catch (Exception | LinkageError e) {
            LOG.warn("closing Flink CDC's connection pools: {}", e.toString());
        }
        ClassLoader own = JobRelease.class.getClassLoader();
        for (var e = DriverManager.getDrivers(); e.hasMoreElements(); ) {
            Driver d = e.nextElement();
            if (d.getClass().getClassLoader() != own) continue;
            try {
                DriverManager.deregisterDriver(d);
            } catch (SQLException | SecurityException ex) {
                LOG.warn("deregistering JDBC driver {}: {}", d.getClass().getName(), ex.toString());
            }
        }
    }
}
