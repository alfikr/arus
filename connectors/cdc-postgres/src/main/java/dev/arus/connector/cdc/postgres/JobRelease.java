package dev.arus.connector.cdc.postgres;

import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import org.apache.flink.cdc.connectors.base.relational.connection.JdbcConnectionPools;
import org.apache.flink.cdc.connectors.postgres.source.PostgresConnectionPoolFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What this plugin leaves in the JVM after a job, taken back so that the job's classloader can be collected (roadmap
 * M1.5 finding 20). On a Flink cluster every job loads arus-job.jar and the plugins in a classloader of its own, in
 * the task manager and in the job manager. Anything from that classloader still reachable after the job keeps all of
 * its classes in metaspace, and the cluster's processes run out of it after a number of jobs. Found in heap dumps:
 * <ul>
 *   <li>Flink CDC keeps its Hikari connection pools in a static singleton; their housekeeper thread and connections
 *       (and with them pgjdbc's cleaner thread) stay. {@link #release} closes them.</li>
 *   <li>JDBC drivers of the job's classloader stay registered in the JVM-wide {@link DriverManager}: this plugin's
 *       relocated PostgreSQL driver (Debezium connects through DriverManager) and Calcite's driver from arus-job.jar.
 *       DriverManager lets only a class that can see a driver deregister it, so this is done here, in the plugin's
 *       classloader, and not by the engine.</li>
 * </ul>
 * In the task manager this runs when Flink releases the job's classloader (after the job's last task there). In the
 * job manager the enumerator's {@code close} is the only signal. An enumerator is also closed when the job fails
 * over, and a new one is then created in the same classloader; {@link #ensureDriver} registers the PostgreSQL driver
 * Debezium needs again wherever a reader or an enumerator is created, and the pools are created again on demand.
 */
final class JobRelease {
    private static final Logger LOG = LoggerFactory.getLogger(JobRelease.class);
    static final String HOOK = "arus.cdc-postgres.release";

    private JobRelease() {}

    /** For {@link dev.arus.connector.cdc.common.MeteredSource}. */
    static final class Resources implements dev.arus.connector.cdc.common.JobResources {
        private static final long serialVersionUID = 1L;

        @Override public String hook() { return HOOK; }

        @Override public void ensureDriver() throws SQLException { JobRelease.ensureDriver(); }

        @Override public void release() { JobRelease.release(); }
    }


    /** Debezium finds this plugin's driver through DriverManager: registers it again if a release took it out. */
    static void ensureDriver() throws SQLException {
        for (var e = DriverManager.getDrivers(); e.hasMoreElements(); )
            if (e.nextElement().getClass() == org.postgresql.Driver.class) return;
        DriverManager.registerDriver(new org.postgresql.Driver());
    }

    /** Closes Flink CDC's connection pools and deregisters the drivers of this classloader. */
    static void release() {
        try {
            // the pools are created again on demand (Flink CDC calls getInstance whenever it opens a connection)
            JdbcConnectionPools.getInstance(new PostgresConnectionPoolFactory()).clear();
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
