package dev.arus.connector.cdc.sqlserver;

import dev.arus.spi.Config;
import dev.arus.spi.Monitor;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Monitor {@code capture_lag}: whether SQL Server still records the changes the pipeline reads. Unlike a PostgreSQL
 * slot, SQL Server keeps no position per reader: its capture job (run by SQL Server Agent) copies changes from the
 * transaction log into change tables, and the cleanup job deletes what is older than its retention (3 days by
 * default) whether a reader has read it or not. So this monitor watches the capture job, and the source itself stops
 * with SOURCE_LOST when it is restored to a position the cleanup has already passed ({@link CheckingDialect}).
 *
 * Lag is the larger of the latency of the capture job's last scan (seconds from commit to change table) and the
 * seconds since its last scan ended: a stopped capture job (Agent down) shows as growing lag, and the transaction
 * log cannot be truncated meanwhile ({@code log_reuse_wait_desc = REPLICATION}).
 *
 * Levels: ABSENT when CDC is not enabled for the database or a table has no capture instance (changes are not
 * recorded; on a restore the pipeline stops with SOURCE_LOST); CRITICAL at {@code critical_lag_s}; WARN at
 * {@code warn_lag_s}, or when no scan was seen since the server started. Needs VIEW DATABASE STATE.
 */
final class CaptureMonitor implements Monitor {
    record Thresholds(long warnLagSeconds, long criticalLagSeconds) {
        static Thresholds of(Config capture) {
            int warn = capture.integer("warn_lag_s", 60), critical = capture.integer("critical_lag_s", 600);
            if (warn < 0 || critical < 0) throw new IllegalArgumentException("thresholds must not be negative");
            return new Thresholds(warn, critical);
        }
    }

    private final Config config;
    private final Thresholds thresholds;
    private Connection conn;

    CaptureMonitor(Config config) {
        this.config = config;
        this.thresholds = Thresholds.of(config.sub("capture"));
    }

    @Override public String name() { return "capture_lag"; }

    @Override public String event() { return "arus.source.capture_lagging"; }

    @Override
    public Result check() throws SQLException {
        if (conn == null || conn.isClosed() || !conn.isValid(5)) {
            if (conn != null) conn.close();
            conn = MsCatalog.connect(config);
        }
        try (Statement st = conn.createStatement()) {
            String logWait;
            try (ResultSet rs = st.executeQuery("SELECT is_cdc_enabled, log_reuse_wait_desc FROM sys.databases WHERE database_id = DB_ID()")) {
                rs.next();
                if (!rs.getBoolean(1)) return new Result(Level.ABSENT, "CDC is not enabled for database " + config.string("database"), Map.of());
                logWait = rs.getString(2);
            }
            List<String> uncaptured = uncaptured(conn, config.strings("tables"));
            if (!uncaptured.isEmpty())
                return new Result(Level.ABSENT, "no capture instance for " + uncaptured + ": their changes are not recorded", Map.of());
            Map<String, Number> m = new LinkedHashMap<>();
            try (ResultSet rs = st.executeQuery("SELECT TOP 1 latency, DATEDIFF(second, end_time, SYSDATETIME()) "
                    + "FROM sys.dm_cdc_log_scan_sessions WHERE session_id > 0 ORDER BY session_id DESC")) {
                if (!rs.next())
                    return new Result(Level.WARN, "no capture scan since the server started: is SQL Server Agent running?", m);
                long latency = rs.getLong(1), sinceScan = Math.max(0, rs.getLong(2));
                long lag = Math.max(latency, sinceScan);
                m.put("lag_seconds", lag);
                m.put("scan_latency_seconds", latency);
                m.put("seconds_since_scan", sinceScan);
                String detail = String.format("capture lag %d s (last scan %d s ago, latency %d s), log_reuse_wait %s", lag,
                        sinceScan, latency, logWait);
                Level level = lag >= thresholds.criticalLagSeconds() ? Level.CRITICAL
                        : lag >= thresholds.warnLagSeconds() ? Level.WARN : Level.OK;
                return new Result(level, detail, m);
            }
        }
    }

    /** Tables of the list without a capture instance (or not visible to the user). */
    static List<String> uncaptured(Connection conn, List<String> tables) throws SQLException {
        List<String> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(*) FROM cdc.change_tables WHERE source_object_id = OBJECT_ID(?)")) {
            for (String t : tables) {
                ps.setString(1, MsCatalog.quoted(t));
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next() || rs.getInt(1) == 0) out.add(t);
                }
            }
        }
        return out;
    }

    @Override
    public void close() throws SQLException {
        if (conn != null) conn.close();
    }
}
