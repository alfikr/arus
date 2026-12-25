package dev.arus.connector.cdc.common;

import java.io.Serializable;
import java.sql.SQLException;

/**
 * What a source plugin leaves in the JVM after a job and takes back, so the job's classloader can be collected
 * (roadmap M1.5 finding 20): connection pools, and JDBC drivers registered with DriverManager. {@link MeteredSource}
 * calls {@link #ensureDriver} where a reader or an enumerator is created, registers {@link #release} with the job's
 * classloader in the task manager, and calls it when the enumerator closes in the job manager.
 */
public interface JobResources extends Serializable {
    /** Name of the classloader release hook; one per plugin. */
    String hook();

    /** Registers the JDBC driver Debezium finds through DriverManager, if a release took it out. */
    void ensureDriver() throws SQLException;

    /** Closes the connection pools and deregisters the drivers of this classloader. Must not throw. */
    void release();
}
