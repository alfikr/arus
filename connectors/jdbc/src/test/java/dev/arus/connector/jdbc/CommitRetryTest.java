package dev.arus.connector.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.arus.connector.jdbc.JdbcCommitter.WriteFailed;
import dev.arus.connector.jdbc.SqlErrors.Kind;
import dev.arus.spi.PipelineStop;
import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class CommitRetryTest {
    @Test
    void failuresAreSortedByWhatTryingAgainCanDo() {
        // PostgreSQL
        assertEquals(Kind.TRANSIENT, SqlErrors.kind(new SQLException("x", "08006")));
        assertEquals(Kind.TRANSIENT, SqlErrors.kind(new SQLException("x", "40P01")));
        assertEquals(Kind.TRANSIENT, SqlErrors.kind(new SQLException("x", "40001")));
        assertEquals(Kind.TRANSIENT, SqlErrors.kind(new SQLException("x", "57P01")));
        assertEquals("server_shutdown", SqlErrors.reason(new SQLException("x", "57P01")));
        assertEquals("deadlock", SqlErrors.reason(new SQLException("x", "40001", 1213)));
        assertEquals(Kind.DATA, SqlErrors.kind(new SQLException("x", "23505")));
        assertEquals(Kind.DATA, SqlErrors.kind(new SQLException("x", "22001")));
        assertEquals(Kind.DATA, SqlErrors.kind(new SQLException("x", "22P02")));
        assertEquals(Kind.OTHER, SqlErrors.kind(new SQLException("x", "28P01")));
        assertEquals(Kind.OTHER, SqlErrors.kind(new SQLException("x", "42P01")));
        // MySQL: integrity errors share 23000, the vendor code tells them apart; lock wait timeout is HY000
        assertEquals(Kind.DATA, SqlErrors.kind(new SQLException("x", "23000", 1062)));
        assertEquals(Kind.TRANSIENT, SqlErrors.kind(new SQLException("x", "HY000", 1205)));
        assertEquals(Kind.TRANSIENT, SqlErrors.kind(new SQLException("x", "40001", 1213)));
        // SQL Server
        assertEquals(Kind.DATA, SqlErrors.kind(new SQLException("x", "23000", 2627)));
        assertEquals(Kind.TRANSIENT, SqlErrors.kind(new SQLException("x", "S0001", 1222)));
        // JDBC's own classes, and nothing at all
        assertEquals(Kind.TRANSIENT, SqlErrors.kind(new SQLTransientConnectionException("x")));
        assertEquals(Kind.OTHER, SqlErrors.kind(null));
        // a batch: the cause is the next exception
        BatchUpdateException batch = new BatchUpdateException("batch", "08006", 0, new int[0], null);
        batch.setNextException(new SQLException("x", "23505"));
        assertEquals(Kind.DATA, SqlErrors.kind(SqlErrors.root(batch)));
    }

    static WriteFailed failed(Kind kind) { return new WriteFailed("writing 1 changes failed: " + kind, kind, kind.name()); }

    /** A write that fails with {@code kinds} in turn, then passes. */
    static final class Script implements JdbcCommitter.Write {
        final List<Kind> kinds;
        int runs;

        Script(Kind... kinds) { this.kinds = List.of(kinds); }

        @Override public void run() throws WriteFailed {
            if (runs++ < kinds.size()) throw failed(kinds.get(runs - 1));
        }
    }

    @Test
    void transientFailuresAreTriedAgainWithGrowingWaits() throws Exception {
        Script s = new Script(Kind.TRANSIENT, Kind.TRANSIENT, Kind.TRANSIENT);
        List<Long> waits = new ArrayList<>();
        JdbcCommitter.retrying(s, 1, (f, wait, attempt, allowed) -> waits.add(wait));
        assertEquals(4, s.runs);
        assertEquals(List.of(1L, 2L, 4L), waits);
    }

    @Test
    void transientFailuresBeyondTheTriesFailTheJobOver() {
        Kind[] kinds = new Kind[JdbcCommitter.TRANSIENT_RETRIES + 1];
        java.util.Arrays.fill(kinds, Kind.TRANSIENT);
        Script s = new Script(kinds);
        WriteFailed f = assertThrows(WriteFailed.class, () -> JdbcCommitter.retrying(s, 0, (x, w, a, n) -> {}));
        assertEquals(Kind.TRANSIENT, f.kind);
        assertEquals(JdbcCommitter.TRANSIENT_RETRIES + 1, s.runs);
    }

    @Test
    void refusedDataStopsThePipelineAfterAFewTries() {
        Kind[] kinds = new Kind[JdbcCommitter.DATA_RETRIES + 1];
        java.util.Arrays.fill(kinds, Kind.DATA);
        Script s = new Script(kinds);
        PipelineStop stop = assertThrows(PipelineStop.class, () -> JdbcCommitter.retrying(s, 0, (x, w, a, n) -> {}));
        assertSame(PipelineStop.Status.REJECTED, stop.status());
        assertTrue(stop.getMessage().startsWith("REJECTED: writing 1 changes failed: DATA (6 tries)"), stop.getMessage());
        assertEquals(JdbcCommitter.DATA_RETRIES + 1, s.runs);
    }

    @Test
    void refusedDataThatPassesTheSecondTimeGoesOn() throws Exception {
        Script s = new Script(Kind.DATA);
        JdbcCommitter.retrying(s, 0, (x, w, a, n) -> {});
        assertEquals(2, s.runs);
    }

    @Test
    void onlyTheFailureThatEndsTheTriesIsCounted() throws Exception {
        List<Kind> given = new ArrayList<>();
        JdbcCommitter.retrying(new Script(Kind.TRANSIENT, Kind.TRANSIENT), 0, (x, w, a, n) -> {}, f -> given.add(f.kind));
        assertEquals(List.of(), given);
        assertThrows(WriteFailed.class, () -> JdbcCommitter.retrying(new Script(Kind.OTHER), 0, (x, w, a, n) -> {},
                f -> given.add(f.kind)));
        Kind[] data = new Kind[JdbcCommitter.DATA_RETRIES + 1];
        java.util.Arrays.fill(data, Kind.DATA);
        assertThrows(PipelineStop.class, () -> JdbcCommitter.retrying(new Script(data), 0, (x, w, a, n) -> {},
                f -> given.add(f.kind)));
        assertEquals(List.of(Kind.OTHER, Kind.DATA), given);
    }

    @Test
    void aMissingDriverIsNotTransientAndSaysWhy() {
        java.sql.SQLException e = assertThrows(java.sql.SQLException.class,
                () -> Drivers.connect("jdbc:oracle:thin:@db:1521/x", new java.util.Properties()));
        assertEquals(Kind.OTHER, SqlErrors.kind(e));
        assertTrue(SqlErrors.describe(e).contains("no driver for this URL"), SqlErrors.describe(e));
    }

    @Test
    void aStatementThatCannotBePreparedKeepsItsSqlState() {
        java.sql.SQLException lost = new java.sql.SQLException("connection reset", "08S01");
        assertEquals(Kind.TRANSIENT, SqlErrors.kind(SqlErrors.root(new IllegalStateException(SqlErrors.describe(lost), lost))));
    }

    @Test
    void otherFailuresAreNotTriedAgain() {
        Script s = new Script(Kind.OTHER);
        assertThrows(WriteFailed.class, () -> JdbcCommitter.retrying(s, 0, (x, w, a, n) -> {}));
        assertEquals(1, s.runs);
    }
}
