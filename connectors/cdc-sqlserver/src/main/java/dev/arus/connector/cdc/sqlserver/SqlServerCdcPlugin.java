package dev.arus.connector.cdc.sqlserver;

import dev.arus.connector.cdc.common.MeteredSource;
import dev.arus.connector.cdc.common.Positions;
import dev.arus.connector.cdc.common.RecordConverter;
import dev.arus.connector.cdc.common.SnapshotTracker;
import dev.arus.spi.ArusRecord;
import dev.arus.spi.Config;
import dev.arus.spi.ConnectorContext;
import dev.arus.spi.Monitor;
import dev.arus.spi.ProbeResult;
import dev.arus.spi.Problem;
import dev.arus.spi.Schema;
import dev.arus.spi.SourcePlugin;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.sqlserver.source.SqlServerSourceBuilder.SqlServerIncrementalSource;
import org.apache.flink.cdc.connectors.sqlserver.source.config.SqlServerSourceConfigFactory;
import org.apache.flink.cdc.connectors.sqlserver.source.offset.LsnFactory;
import org.apache.kafka.connect.data.Struct;

/**
 * {@code arus.cdc-sqlserver}: SQL Server change data capture through Flink CDC's incremental source. It reads the
 * change tables that SQL Server's capture job fills from the transaction log, so CDC must be enabled for the
 * database and for each table beforehand ({@code sys.sp_cdc_enable_db}, {@code sys.sp_cdc_enable_table}), and SQL
 * Server Agent must run.
 *
 * <pre>
 * source:
 *   type: cdc
 *   connector: arus.cdc-sqlserver@0.1.0
 *   hostname: db.internal
 *   port: 1433
 *   database: shop
 *   username: arus
 *   password: ${env:SHOP_DB_PASSWORD}
 *   encrypt: true                          # TLS to the server; the driver's default
 *   trust_server_certificate: false        # true accepts any certificate (test servers only)
 *   tables: [dbo.orders, dbo.order_items]
 *   operations: [snapshot, insert, update, delete]
 *   snapshot: { mode: initial }            # initial | never
 *   capture: { warn_lag_s: 60, critical_lag_s: 600 }
 *   chunk_size: 8096
 * </pre>
 *
 * There is no slot: SQL Server keeps no position per reader, and deletes changes older than the cleanup job's
 * retention (3 days by default) whether they were read or not. A pipeline restored after that stops with SOURCE_LOST
 * ({@link CheckingDialect}). TRUNCATE TABLE is refused by SQL Server on a table with CDC, so there is no truncate
 * operation. A column added to a source table reaches the change table only with a new capture instance; until then
 * its changes are not captured (see the class comment of {@link CaptureMonitor} and the tutorial).
 */
public final class SqlServerCdcPlugin implements SourcePlugin {
    static final String ID = "arus.cdc-sqlserver";
    static final Set<String> OPERATIONS = Set.of("snapshot", "insert", "update", "delete");

    @Override public String id() { return ID; }

    @Override
    public List<Problem> validate(Config c) {
        List<Problem> p = new ArrayList<>();
        for (String k : List.of("hostname", "database", "username"))
            if (!c.has(k)) p.add(Problem.error(c.path() + "." + k, "is required"));
        List<String> tables = c.strings("tables");
        if (tables.isEmpty()) p.add(Problem.error(c.path() + ".tables", "list at least one schema.table"));
        for (String t : tables)
            if (!t.matches("[A-Za-z_#@][A-Za-z0-9_#@$]*\\.[A-Za-z_#@][A-Za-z0-9_#@$]*"))
                p.add(Problem.error(c.path() + ".tables", t + " must be schema.table, e.g. dbo.orders"));
        try {
            CaptureMonitor.Thresholds th = CaptureMonitor.Thresholds.of(c.sub("capture"));
            if (th.warnLagSeconds() > th.criticalLagSeconds())
                p.add(Problem.error(c.path() + ".capture.warn_lag_s", "must not be above critical_lag_s"));
        } catch (IllegalArgumentException | Config.ConfigException e) {
            p.add(Problem.error(c.path() + ".capture", e.getMessage()));
        }
        List<String> ops = operations(c);
        for (String o : ops) {
            if (o.equals("truncate"))
                p.add(Problem.error(c.path() + ".operations", "truncate: SQL Server refuses TRUNCATE TABLE on a table with CDC, "
                        + "so there is none to capture"));
            else if (!OPERATIONS.contains(o)) p.add(Problem.error(c.path() + ".operations", "unknown operation " + o));
        }
        String mode = c.sub("snapshot").string("mode", ops.contains("snapshot") ? "initial" : "never");
        if (!Set.of("initial", "never").contains(mode))
            p.add(Problem.error(c.path() + ".snapshot.mode", "must be initial or never"));
        else if (mode.equals("initial") != ops.contains("snapshot"))
            p.add(Problem.error(c.path() + ".snapshot.mode", "snapshot.mode " + mode + " contradicts operations "
                    + ops + ": list snapshot exactly when the mode is initial"));
        if (!c.bool("encrypt", true))
            p.add(Problem.warning(c.path() + ".encrypt", "false: the connection to SQL Server, password included, is not encrypted"));
        else if (c.bool("trust_server_certificate", false))
            p.add(Problem.warning(c.path() + ".trust_server_certificate", "true accepts any server certificate; use it on test "
                    + "servers only"));
        return p;
    }

    static List<String> operations(Config c) {
        return c.has("operations") ? c.strings("operations") : List.of("snapshot", "insert", "update", "delete");
    }

    /**
     * Everything the source needs from the database (spec §5.7 {@code probe}): CDC enabled for the database, a
     * capture instance per table that captures every column, SELECT on the tables, membership of each capture
     * instance's gating role, and a running capture job. The cleanup job's retention is shown: a pipeline stopped
     * longer than that loses changes.
     */
    @Override
    public ProbeResult probe(Config c) {
        List<ProbeResult.Check> checks = new ArrayList<>();
        try (Connection conn = MsCatalog.connect(c); Statement st = conn.createStatement()) {
            checks.add(new ProbeResult.Check("connection", true, conn.getMetaData().getDatabaseProductName() + " "
                    + conn.getMetaData().getDatabaseProductVersion()));
            boolean enabled;
            try (ResultSet rs = st.executeQuery("SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()")) {
                enabled = rs.next() && rs.getBoolean(1);
            }
            checks.add(new ProbeResult.Check("cdc_database", enabled, enabled ? "CDC enabled for " + c.string("database")
                    : "CDC is not enabled for " + c.string("database") + ": EXEC sys.sp_cdc_enable_db (needs sysadmin)"));
            List<String> tables = c.strings("tables");
            try {
                MsCatalog.read(c);
                List<String> unreadable = new ArrayList<>();
                try (PreparedStatement ps = conn.prepareStatement("SELECT HAS_PERMS_BY_NAME(?, 'OBJECT', 'SELECT')")) {
                    for (String t : tables) {
                        ps.setString(1, MsCatalog.quoted(t));
                        try (ResultSet rs = ps.executeQuery()) {
                            if (!rs.next() || rs.getInt(1) != 1) unreadable.add(t);
                        }
                    }
                }
                checks.add(new ProbeResult.Check("tables", unreadable.isEmpty(), unreadable.isEmpty()
                        ? String.join(", ", tables) : "no SELECT privilege on " + unreadable));
                if (enabled) checks.add(captureInstances(conn, c, tables));
            } catch (IllegalArgumentException e) {
                checks.add(new ProbeResult.Check("tables", false, e.getMessage()));
            }
            if (enabled) {
                checks.add(captureJob(conn));
                checks.add(retention(conn));
            }
        } catch (Exception e) {
            checks.add(new ProbeResult.Check("connection", false, e.getMessage()));
        }
        return new ProbeResult(checks);
    }

    /** A capture instance per table, capturing all of its columns, readable by the user (gating role). */
    private static ProbeResult.Check captureInstances(Connection conn, Config c, List<String> tables) throws SQLException {
        // source table → capture instances: captured columns and gating role
        Map<String, List<String[]>> instances = new HashMap<>();
        try (CallableStatement cs = conn.prepareCall("{call sys.sp_cdc_help_change_data_capture}");
             ResultSet rs = cs.executeQuery()) {
            while (rs.next())
                instances.computeIfAbsent(rs.getString("source_schema") + "." + rs.getString("source_table"), k -> new ArrayList<>())
                        .add(new String[]{rs.getString("capture_instance"), rs.getString("captured_column_list"), rs.getString("role_name")});
        }
        List<String> problems = new ArrayList<>();
        Map<String, Set<String>> columns = new HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(?)");
             PreparedStatement role = conn.prepareStatement("SELECT IS_ROLEMEMBER(?)")) {
            for (String t : tables) {
                List<String[]> list = instances.get(t);
                if (list == null) {
                    problems.add(t + " has no capture instance (EXEC sys.sp_cdc_enable_table @source_schema, @source_name, "
                            + "@role_name = NULL)");
                    continue;
                }
                Set<String> cols = new LinkedHashSet<>();
                ps.setString(1, MsCatalog.quoted(t));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) cols.add(rs.getString(1));
                }
                columns.put(t, cols);
                // Debezium reads the newest instance; with two, the newer one decides
                String[] newest = list.get(list.size() - 1);
                Set<String> captured = new LinkedHashSet<>();
                for (String col : newest[1].split(",")) captured.add(col.trim().replaceAll("^\\[|\\]$", "").replace("]]", "]"));
                List<String> missing = cols.stream().filter(x -> !captured.contains(x)).toList();
                if (!missing.isEmpty())
                    problems.add(t + ": capture instance " + newest[0] + " does not capture " + missing + " (columns added after "
                            + "it was created): create a new capture instance");
                if (newest[2] != null) {
                    role.setString(1, newest[2]);
                    try (ResultSet rs = role.executeQuery()) {
                        if (!rs.next() || rs.getInt(1) != 1)
                            problems.add(t + ": the user is not a member of gating role " + newest[2] + " of " + newest[0]);
                    }
                }
            }
        }
        return problems.isEmpty() ? new ProbeResult.Check("capture_instances", true, "every table is captured with all columns")
                : new ProbeResult.Check("capture_instances", false, String.join("; ", problems));
    }

    /** The capture job (SQL Server Agent) scans the log every few seconds; its last scan shows that it runs. */
    private static ProbeResult.Check captureJob(Connection conn) {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(
                "SELECT DATEDIFF(second, MAX(end_time), SYSDATETIME()) FROM sys.dm_cdc_log_scan_sessions WHERE session_id > 0")) {
            rs.next();
            long since = rs.getLong(1);
            if (rs.wasNull())
                return new ProbeResult.Check("capture_job", false, "no capture scan since the server started: SQL Server Agent "
                        + "must run the capture job");
            return since <= 60 ? new ProbeResult.Check("capture_job", true, "last scan " + since + " s ago")
                    : new ProbeResult.Check("capture_job", false, "last scan " + since + " s ago: the capture job does not run "
                    + "(SQL Server Agent stopped, or the job disabled)");
        } catch (SQLException e) {
            return ProbeResult.Check.warn("capture_job", "cannot read sys.dm_cdc_log_scan_sessions (needs VIEW DATABASE STATE), "
                    + "which the capture_lag monitor also reads: " + e.getMessage());
        }
    }

    private static ProbeResult.Check retention(Connection conn) {
        try (CallableStatement cs = conn.prepareCall("{call sys.sp_cdc_help_jobs}"); ResultSet rs = cs.executeQuery()) {
            while (rs.next()) {
                if (!"cleanup".equals(rs.getString("job_type"))) continue;
                long minutes = rs.getLong("retention");
                return new ProbeResult.Check("retention", true, minutes + " min (" + (minutes / 1440.0 > 1 ? String.format("%.1f days", minutes / 1440.0)
                        : String.format("%.1f h", minutes / 60.0)) + "): a pipeline stopped longer than this loses changes "
                        + "and stops with SOURCE_LOST on restore");
            }
            return ProbeResult.Check.warn("retention", "no cleanup job: change tables grow until one is created");
        } catch (SQLException e) {
            return ProbeResult.Check.warn("retention", "cannot read the cleanup job's retention (sys.sp_cdc_help_jobs needs "
                    + "db_owner); the default is 3 days: a pipeline stopped longer than the retention loses changes");
        }
    }

    @Override
    public List<Monitor> monitors(Config c) { return List.of(new CaptureMonitor(c)); }

    @Override public Schema outputSchema(Config c) { return MsCatalog.read(c); }

    @Override
    public Source<ArusRecord, ?, ?> createSource(ConnectorContext ctx) {
        Config c = ctx.config();
        List<String> ops = operations(c);
        Set<ArusRecord.Op> listen = EnumSet.noneOf(ArusRecord.Op.class);
        if (ops.contains("snapshot")) listen.add(ArusRecord.Op.READ);
        if (ops.contains("insert")) listen.add(ArusRecord.Op.CREATE);
        if (ops.contains("update")) listen.add(ArusRecord.Op.UPDATE);
        if (ops.contains("delete")) listen.add(ArusRecord.Op.DELETE);
        List<String> tables = c.strings("tables");
        Properties dbz = new Properties();
        dbz.setProperty("decimal.handling.mode", "precise");
        // declared lengths of text columns in the event schema, so a changed nvarchar(n) is noticed (RecordConverter)
        dbz.setProperty("column.propagate.source.type", ".*");
        // Debezium waits this long when the change tables have nothing new, and Flink CDC notices the end of a snapshot
        // chunk only after such a wait (roadmap M1.5 finding 19): 100 ms instead of 500, ten cheap queries a second
        dbz.setProperty("poll.interval.ms", "100");
        // driver properties of Debezium's own connections
        dbz.setProperty("database.encrypt", String.valueOf(c.bool("encrypt", true)));
        dbz.setProperty("database.trustServerCertificate", String.valueOf(c.bool("trust_server_certificate", false)));
        dbz.setProperty("database.applicationName", "arus");
        RecordConverter converter = new RecordConverter(ctx.schema(), listen, ID, ctx.schemaChange(), new LsnPositions(),
                MsCatalog.maxLsn(c));
        SqlServerSourceConfigFactory f = new SqlServerSourceConfigFactory();
        f.hostname(c.string("hostname"));
        f.port(c.integer("port", 1433));
        f.databaseList(c.string("database"));
        f.tableList(tables.toArray(String[]::new));
        f.username(c.string("username"));
        f.password(c.string("password", ""));
        int chunkSize = c.integer("chunk_size", 8096);
        f.splitSize(chunkSize);
        f.skipSnapshotBackfill(true);
        f.startupOptions(ops.contains("snapshot") ? StartupOptions.initial() : StartupOptions.latest());
        f.debeziumProperties(dbz);
        SqlServerIncrementalSource<ArusRecord> source = new SqlServerIncrementalSource<>(f, converter, new LsnFactory(),
                new CheckingDialect(f.create(0), c.bool("encrypt", true), c.bool("trust_server_certificate", false)));
        SnapshotTracker tracker = ops.contains("snapshot") ? new SnapshotTracker(tables, MsCatalog.rowEstimates(c), chunkSize) : null;
        return MeteredSource.wrap(source, converter, tracker, new JobRelease());
    }

    /**
     * Commit LSN, change LSN and event serial number, as hex of fixed width: events order by commit first, so a
     * transaction's changes come after everything committed before it.
     */
    static final class LsnPositions implements Positions {
        private static final long serialVersionUID = 1L;

        @Override
        public String of(Struct source) {
            String commit = lsn(source.getString("commit_lsn"));
            if (commit == null) return null;
            String change = lsn(source.getString("change_lsn"));
            Long serial = source.getInt64("event_serial_no");
            return commit + (change == null ? "00000000000000000000" : change) + String.format("%016X", serial == null ? 0 : serial);
        }

        /** {@code 0000002b:00000730:001d} → {@code 0000002B00000730001D}; null for none. */
        static String lsn(String s) {
            if (s == null || s.equals("NULL")) return null;
            String h = s.replace(":", "").toUpperCase();
            return h.length() == 20 ? h : null;
        }
    }
}
