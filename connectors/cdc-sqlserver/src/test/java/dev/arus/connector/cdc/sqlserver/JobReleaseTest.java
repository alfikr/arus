package dev.arus.connector.cdc.sqlserver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Collections;
import org.junit.jupiter.api.Test;

/** As for arus.cdc-postgres: the release takes the driver out of DriverManager, and ensureDriver puts it back once. */
class JobReleaseTest {
    static final String URL = "jdbc:sqlserver://127.0.0.1:1";

    static long registered() {
        return Collections.list(DriverManager.getDrivers()).stream()
                .filter(d -> d.getClass() == com.microsoft.sqlserver.jdbc.SQLServerDriver.class).count();
    }

    @Test
    void releaseDeregistersAndEnsureRegistersOnce() throws SQLException {
        JobRelease r = new JobRelease();
        r.ensureDriver();
        assertEquals(1, registered());
        assertSame(com.microsoft.sqlserver.jdbc.SQLServerDriver.class, DriverManager.getDriver(URL).getClass());

        r.release();
        assertEquals(0, registered());
        assertThrows(SQLException.class, () -> DriverManager.getDriver(URL));

        r.ensureDriver();
        r.ensureDriver();
        assertEquals(1, registered());
    }
}
