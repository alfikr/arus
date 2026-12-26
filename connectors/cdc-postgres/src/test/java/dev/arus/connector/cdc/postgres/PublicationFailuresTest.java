package dev.arus.connector.cdc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import dev.arus.spi.PipelineStop;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;

class PublicationFailuresTest {
    final PublicationFailures failures = new PublicationFailures("s1", "arus_s1");

    static final String SERVER = "ERROR: publication \"arus_s1\" does not exist\n  Where: slot \"s1\", output plugin "
            + "\"pgoutput\", in the change callback, associated LSN 0/1A2B3C";

    @Test
    void aMissingPublicationDeepInTheChainIsSourceLost() {
        Throwable t = new RuntimeException("One or more fetchers have encountered exception",
                new RuntimeException("streaming failed", new SQLException(SERVER, "42704")));
        PipelineStop stop = failures.stop(t);
        assertNotNull(stop);
        assertEquals(PipelineStop.Status.SOURCE_LOST, stop.status());
        assertTrue(stop.detail().startsWith("slot s1 cannot decode its changes: publication arus_s1 did not exist"), stop.detail());
        assertTrue(stop.detail().contains("pg_drop_replication_slot('s1')"), stop.detail());
    }

    @Test
    void aWrapperThatKeptOnlyTheMessageCountsToo() {
        assertNotNull(failures.stop(new RuntimeException("org.postgresql.util.PSQLException: " + SERVER)));
    }

    /** {@code lc_messages = 'de_DE'}: the words are translated, the state and the name are not. */
    @Test
    void aTranslatedServerMessageCountsByItsState() {
        String de = "FEHLER: Publikation »arus_s1« existiert nicht\n  Kontext: Slot »s1«, Ausgabe-Plugin »pgoutput«, "
                + "im Callback change";
        assertNotNull(failures.stop(new RuntimeException("streaming failed", new SQLException(de, "42704"))));
        // a wrapper that kept only the translated message cannot be told apart: restarted as before
        assertNull(failures.stop(new RuntimeException(de)));
    }

    @Test
    void anotherPublicationOrObjectIsRestartedAsBefore() {
        assertNull(failures.stop(new SQLException("ERROR: publication \"other\" does not exist", "42704")));
        assertNull(failures.stop(new SQLException("ERROR: type \"x\" does not exist", "42704")));
    }

    @Test
    void otherFailuresAreRestartedAsBefore() {
        assertNull(failures.stop(new SQLException("connection refused", "08001")));
        assertNull(failures.stop(new SQLException("relation \"t\" does not exist", "42P01")));
        // the same words under another state: not the decoding error
        assertNull(failures.stop(new SQLException(SERVER, "XX000")));
        RuntimeException loop = new RuntimeException("a");
        loop.initCause(new RuntimeException("b", loop));
        assertNull(failures.stop(loop));
    }
}
