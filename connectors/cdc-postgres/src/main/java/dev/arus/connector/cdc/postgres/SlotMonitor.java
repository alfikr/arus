package dev.arus.connector.cdc.postgres;

import dev.arus.spi.Config;
import dev.arus.spi.Monitor;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Monitor {@code slot_lag} (spec §5.6): how much WAL the replication slot holds in the source database, whether a
 * reader is attached, and whether the slot was invalidated ({@code wal_status = lost}, after
 * {@code max_slot_wal_keep_size} was exceeded), in which case the pipeline cannot continue without a gap.
 *
 * Levels: LOST for an invalidated slot; CRITICAL at {@code critical_lag_mb} or when PostgreSQL reports the slot as
 * {@code unreserved} (about to be invalidated); WARN at {@code warn_lag_mb} or after {@code warn_inactive_min}
 * without a reader; ABSENT before the first start creates the slot.
 */
final class SlotMonitor implements Monitor {
    record Thresholds(long warnLagBytes, long criticalLagBytes, long warnInactiveMillis) {
        static Thresholds of(Config slot) {
            int warn = slot.integer("warn_lag_mb", 512), critical = slot.integer("critical_lag_mb", 4096);
            int inactive = slot.integer("warn_inactive_min", 15);
            if (warn < 0 || critical < 0 || inactive < 0) throw new IllegalArgumentException("thresholds must not be negative");
            return new Thresholds(warn * 1024L * 1024L, critical * 1024L * 1024L, inactive * 60_000L);
        }
    }

    private final Config config;
    private final String slot;
    private final Thresholds thresholds;
    private Connection conn;
    /** When this monitor first saw the slot without a reader; PostgreSQL 16 does not record it. */
    private Long inactiveSince;

    SlotMonitor(Config config) {
        this.config = config;
        this.slot = config.sub("slot").string("name");
        this.thresholds = Thresholds.of(config.sub("slot"));
    }

    @Override public String name() { return "slot_lag"; }

    @Override public String event() { return "arus.source.slot_lagging"; }

    @Override
    public Result check() throws SQLException {
        if (conn == null || conn.isClosed() || !conn.isValid(5)) {
            if (conn != null) conn.close();
            conn = PgCatalog.connect(config);
        }
        try (PreparedStatement ps = conn.prepareStatement("SELECT active, "
                + "pg_wal_lsn_diff(pg_current_wal_lsn(), coalesce(confirmed_flush_lsn, restart_lsn))::bigint, "
                + "wal_status, safe_wal_size FROM pg_replication_slots WHERE slot_name = ?")) {
            ps.setString(1, slot);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    inactiveSince = null;
                    return new Result(Level.ABSENT, "slot " + slot + " does not exist", Map.of());
                }
                boolean active = rs.getBoolean(1);
                long lag = rs.getLong(2);
                String walStatus = rs.getString(3);
                Object safe = rs.getObject(4);
                long now = System.currentTimeMillis();
                if (active) inactiveSince = null;
                else if (inactiveSince == null) inactiveSince = now;
                long inactiveMs = active ? 0 : now - inactiveSince;
                Map<String, Number> m = new LinkedHashMap<>();
                m.put("lag_bytes", lag);
                m.put("active", active ? 1 : 0);
                m.put("inactive_seconds", inactiveMs / 1000);
                if (safe != null) m.put("safe_wal_size_bytes", ((Number) safe).longValue());
                String detail = String.format("slot %s: lag %.1f MB, %s, wal_status %s", slot, lag / 1048576.0,
                        active ? "active" : "inactive for " + inactiveMs / 1000 + " s", walStatus);
                Level level;
                if ("lost".equals(walStatus)) level = Level.LOST;
                else if (lag >= thresholds.criticalLagBytes() || "unreserved".equals(walStatus)) level = Level.CRITICAL;
                else if (lag >= thresholds.warnLagBytes() || inactiveMs >= thresholds.warnInactiveMillis()) level = Level.WARN;
                else level = Level.OK;
                return new Result(level, detail, m);
            }
        }
    }

    @Override
    public void close() throws SQLException {
        if (conn != null) conn.close();
    }
}
