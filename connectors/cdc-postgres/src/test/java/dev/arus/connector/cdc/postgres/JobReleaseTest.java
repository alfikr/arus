package dev.arus.connector.cdc.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Collections;
import org.junit.jupiter.api.Test;

/**
 * The release takes this plugin's driver out of DriverManager, so that DriverManager no longer holds the job's
 * classloader, and a reader or an enumerator created afterwards in the same classloader (a failover) registers it
 * again, because Debezium connects through DriverManager.
 */
class JobReleaseTest {
    static final String URL = "jdbc:postgresql://127.0.0.1:1/none";

    static long registered() {
        return Collections.list(DriverManager.getDrivers()).stream()
                .filter(d -> d.getClass() == org.postgresql.Driver.class).count();
    }

    @Test
    void releaseDeregistersAndEnsureRegistersOnce() throws SQLException {
        JobRelease.ensureDriver();
        assertEquals(1, registered());
        assertSame(org.postgresql.Driver.class, DriverManager.getDriver(URL).getClass());

        JobRelease.release();
        assertEquals(0, registered());
        assertThrows(SQLException.class, () -> DriverManager.getDriver(URL));

        JobRelease.ensureDriver();
        JobRelease.ensureDriver();
        assertEquals(1, registered());
        assertSame(org.postgresql.Driver.class, DriverManager.getDriver(URL).getClass());
    }
}
