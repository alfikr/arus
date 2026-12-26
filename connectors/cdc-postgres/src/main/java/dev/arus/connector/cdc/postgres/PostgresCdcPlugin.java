package dev.arus.connector.cdc.postgres;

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
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.postgres.source.PostgresSourceBuilder.PostgresIncrementalSource;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfigFactory;
import org.apache.flink.cdc.connectors.postgres.source.offset.PostgresOffsetFactory;

/**
 * {@code arus.cdc-postgres}: PostgreSQL logical replication (pgoutput) through Flink CDC's incremental source.
 *
 * <pre>
 * source:
 *   type: cdc
 *   connector: arus.cdc-postgres@0.1.0
 *   hostname: db.internal
 *   port: 5432
 *   database: shop
 *   username: arus
 *   password: ${env:SHOP_DB_PASSWORD}
 *   tables: [public.orders, public.order_items]
 *   operations: [snapshot, insert, update, delete]
 *   snapshot: { mode: initial }          # initial | never
 *   slot: { name: arus_orders, warn_lag_mb: 512, critical_lag_mb: 4096, warn_inactive_min: 15 }
 *   publication: arus_orders              # default arus_&lt;slot&gt;; created for the listed tables only
 *   chunk_size: 8096
 * </pre>
 */
public final class PostgresCdcPlugin implements SourcePlugin {
    static final String ID = "arus.cdc-postgres";
    static final Set<String> OPERATIONS = Set.of("snapshot", "insert", "update", "delete", "truncate");

    @Override public String id() { return ID; }

    @Override
    public List<Problem> validate(Config c) {
        List<Problem> p = new ArrayList<>();
        for (String k : List.of("hostname", "database", "username"))
            if (!c.has(k)) p.add(Problem.error(c.path() + "." + k, "is required"));
        List<String> tables = c.strings("tables");
        if (tables.isEmpty()) p.add(Problem.error(c.path() + ".tables", "list at least one schema.table"));
        for (String t : tables)
            if (!t.matches("[A-Za-z_][A-Za-z0-9_$]*\\.[A-Za-z_][A-Za-z0-9_$]*"))
                p.add(Problem.error(c.path() + ".tables", t + " must be schema.table"));
        if (!c.sub("slot").has("name")) p.add(Problem.error(c.path() + ".slot.name", "is required"));
        else if (!c.sub("slot").string("name").matches("[a-z0-9_]{1,63}"))
            p.add(Problem.error(c.path() + ".slot.name", "lower-case letters, digits and _ only (PostgreSQL slot names)"));
        try {
            SlotMonitor.Thresholds th = SlotMonitor.Thresholds.of(c.sub("slot"));
            if (th.warnLagBytes() > th.criticalLagBytes())
                p.add(Problem.error(c.path() + ".slot.warn_lag_mb", "must not be above critical_lag_mb"));
        } catch (IllegalArgumentException | Config.ConfigException e) {
            p.add(Problem.error(c.path() + ".slot", e.getMessage()));
        }
        List<String> ops = operations(c);
        for (String o : ops)
            if (!OPERATIONS.contains(o)) p.add(Problem.error(c.path() + ".operations", "unknown operation " + o));
        String mode = c.sub("snapshot").string("mode", ops.contains("snapshot") ? "initial" : "never");
        if (!Set.of("initial", "never").contains(mode))
            p.add(Problem.error(c.path() + ".snapshot.mode", "must be initial or never"));
        else if (mode.equals("initial") != ops.contains("snapshot"))
            p.add(Problem.error(c.path() + ".snapshot.mode", "snapshot.mode " + mode + " contradicts operations "
                    + ops + ": list snapshot exactly when the mode is initial"));
        return p;
    }

    static List<String> operations(Config c) {
        return c.has("operations") ? c.strings("operations") : List.of("snapshot", "insert", "update", "delete", "truncate");
    }

    /**
     * Everything the source needs from the database (spec §5.7 {@code probe}): logical WAL, the REPLICATION
     * attribute, readable tables, the slot (free, or existing and usable), and the publication (existing with all
     * tables, or creatable because the user owns them); of an existing slot also that its changes can be decoded
     * ({@link #decoding}). {@code max_slot_wal_keep_size} unset is a warning: it is the
     * last guard against a stopped pipeline filling the database's disk (spec §5.6).
     */
    @Override
    public ProbeResult probe(Config c) {
        List<ProbeResult.Check> checks = new ArrayList<>();
        try (Connection conn = PgCatalog.connect(c); Statement st = conn.createStatement()) {
            checks.add(new ProbeResult.Check("connection", true, conn.getMetaData().getDatabaseProductVersion()));
            String wal = one(st, "SHOW wal_level");
            checks.add(new ProbeResult.Check("wal_level", wal.equals("logical"), "wal_level=" + wal + " (needs logical)"));
            boolean superuser = "t".equals(one(st, "SELECT rolsuper FROM pg_roles WHERE rolname = current_user"));
            checks.add(new ProbeResult.Check("replication_privilege",
                    "t".equals(one(st, "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user")),
                    "REPLICATION role attribute"));
            List<String> tables = c.strings("tables");
            try {
                PgCatalog.read(c);
                List<String> unreadable = new ArrayList<>(), notOwned = new ArrayList<>();
                try (PreparedStatement ps = conn.prepareStatement(
                        "SELECT has_table_privilege(?::regclass, 'SELECT'), pg_has_role(c.relowner, 'USAGE') "
                                + "FROM pg_class c WHERE c.oid = ?::regclass")) {
                    for (String t : tables) {
                        ps.setString(1, t);
                        ps.setString(2, t);
                        try (ResultSet rs = ps.executeQuery()) {
                            rs.next();
                            if (!rs.getBoolean(1)) unreadable.add(t);
                            if (!rs.getBoolean(2)) notOwned.add(t);
                        }
                    }
                }
                checks.add(new ProbeResult.Check("tables", unreadable.isEmpty(), unreadable.isEmpty()
                        ? String.join(", ", tables) : "no SELECT privilege on " + unreadable + " (needed for the snapshot)"));
                checks.add(publication(conn, c, tables, notOwned, superuser));
                if (operations(c).contains("snapshot")) {
                    List<String> unanalyzed = rowEstimates(c).entrySet().stream().filter(e -> e.getValue() < 0)
                            .map(java.util.Map.Entry::getKey).toList();
                    checks.add(unanalyzed.isEmpty() ? new ProbeResult.Check("row_estimates", true, "pg_class.reltuples known")
                            : ProbeResult.Check.warn("row_estimates", unanalyzed + " never analyzed: the snapshot percentage "
                                    + "cannot estimate their chunks until they are split; run ANALYZE first"));
                }
            } catch (IllegalArgumentException e) {
                checks.add(new ProbeResult.Check("tables", false, e.getMessage()));
            }
            checks.add(slot(conn, c));
            ProbeResult.Check decoding = decoding(conn, c);
            if (decoding != null) checks.add(decoding);
            String keep = one(st, "SHOW max_slot_wal_keep_size");
            checks.add(keep.equals("-1")
                    ? ProbeResult.Check.warn("max_slot_wal_keep_size", "-1 (unlimited): a stopped pipeline's slot can hold "
                            + "WAL until the disk is full; set a limit as the last guard (spec §5.6)")
                    : new ProbeResult.Check("max_slot_wal_keep_size", true, keep));
        } catch (Exception e) {
            checks.add(new ProbeResult.Check("connection", false, e.getMessage()));
        }
        return new ProbeResult(checks);
    }

    private static String one(Statement st, String sql) throws java.sql.SQLException {
        try (ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    private static ProbeResult.Check publication(Connection conn, Config c, List<String> tables, List<String> notOwned,
                                                 boolean superuser) throws java.sql.SQLException {
        String name = publicationName(c);
        List<String> in = new ArrayList<>();
        boolean exists;
        try (PreparedStatement ps = conn.prepareStatement("SELECT schemaname || '.' || tablename FROM pg_publication_tables "
                + "WHERE pubname = ?"); PreparedStatement ex = conn.prepareStatement("SELECT 1 FROM pg_publication WHERE pubname = ?")) {
            ex.setString(1, name);
            try (ResultSet rs = ex.executeQuery()) { exists = rs.next(); }
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) { while (rs.next()) in.add(rs.getString(1)); }
        }
        if (exists) {
            List<String> missing = tables.stream().filter(t -> !in.contains(t)).toList();
            if (missing.isEmpty()) return new ProbeResult.Check("publication", true, name + " covers all tables");
            boolean canAlter = superuser || notOwned.isEmpty();
            return new ProbeResult.Check("publication", canAlter, name + " lacks " + missing
                    + (canAlter ? "; the source adds them" : "; add them, or let a user who owns the tables do it"));
        }
        if (superuser || notOwned.isEmpty()) return new ProbeResult.Check("publication", true, name + " is created on first start");
        return new ProbeResult.Check("publication", false, name + " does not exist and cannot be created: the user does not own "
                + notOwned + " (CREATE PUBLICATION ... FOR TABLE needs ownership); create it beforehand");
    }

    private static ProbeResult.Check slot(Connection conn, Config c) throws java.sql.SQLException {
        String name = c.sub("slot").string("name");
        try (PreparedStatement ps = conn.prepareStatement("SELECT plugin, database, wal_status FROM pg_replication_slots "
                + "WHERE slot_name = ?"); Statement st = conn.createStatement()) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    if (!"pgoutput".equals(rs.getString(1)) || !c.string("database").equals(rs.getString(2)))
                        return new ProbeResult.Check("slot", false, name + " exists for plugin " + rs.getString(1)
                                + " in database " + rs.getString(2) + ", not pgoutput in " + c.string("database"));
                    if ("lost".equals(rs.getString(3)))
                        return new ProbeResult.Check("slot", false, name + " was invalidated (wal_status lost): the pipeline "
                                + "needs a new snapshot (SOURCE_LOST)");
                    return new ProbeResult.Check("slot", true, name + " exists, wal_status " + rs.getString(3));
                }
            }
            int free = Integer.parseInt(one(st, "SELECT current_setting('max_replication_slots')::int - count(*) FROM pg_replication_slots"));
            return new ProbeResult.Check("slot", free > 0, free > 0 ? name + " is created on first start (" + free + " free)"
                    : "no free replication slot (max_replication_slots)");
        }
    }

    /** How long {@link #decoding} decodes before it gives up. */
    static final int DECODING_TIMEOUT_S = 15;

    /**
     * Whether the changes of an existing slot can be decoded: its first change after the slot's position, peeked
     * (the slot does not move) through pgoutput with the pipeline's publication. Null when there is no slot to check.
     *
     * pgoutput looks the publication up in the catalog as it was at each change's position. A slot made before its
     * publication cannot decode a change committed in between, in any table of the database ("publication does not
     * exist"), and every restart of the pipeline fails the same way. Debezium makes the publication before the slot,
     * so this happens with a slot made by hand or by another tool, or a publication dropped and made again. A slot
     * made before its publication with no change in between decodes fine, and so passes here.
     */
    static ProbeResult.Check decoding(Connection conn, Config c) throws java.sql.SQLException {
        String slot = c.sub("slot").string("name"), pub = publicationName(c);
        try (PreparedStatement ps = conn.prepareStatement("SELECT active FROM pg_replication_slots WHERE slot_name = ? "
                + "AND plugin = 'pgoutput' AND database = current_database() AND wal_status IS DISTINCT FROM 'lost'")) {
            ps.setString(1, slot);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                if (rs.getBoolean(1)) return new ProbeResult.Check("slot_decoding", true, slot + " is in use: not checked");
            }
        }
        boolean auto = conn.getAutoCommit();
        conn.setAutoCommit(false);
        try (Statement st = conn.createStatement(); PreparedStatement peek = conn.prepareStatement(
                "SELECT count(*) FROM pg_logical_slot_peek_binary_changes(?, NULL, 1, 'proto_version', '1', "
                        + "'publication_names', ?)")) {
            st.execute("SET LOCAL statement_timeout = '" + DECODING_TIMEOUT_S + "s'");
            peek.setString(1, slot);
            peek.setString(2, '"' + pub.replace("\"", "\"\"") + '"');
            try (ResultSet rs = peek.executeQuery()) { rs.next(); }
            return new ProbeResult.Check("slot_decoding", true, slot + " decodes with publication " + pub);
        } catch (java.sql.SQLException e) {
            String state = e.getSQLState() == null ? "" : e.getSQLState();
            if (new PublicationFailures(slot, pub).missingPublication(e))   // by state and name, in any lc_messages
                return new ProbeResult.Check("slot_decoding", false, slot + " cannot decode its changes: it was created "
                        + "before publication " + pub + " existed, and a change committed in between needs the publication at its "
                        + "position; every restart fails the same way. Drop the slot (SELECT pg_drop_replication_slot('"
                        + slot + "')) and start without --restore: the pipeline creates it again and reads a new snapshot");
            if (state.equals("57014"))
                return ProbeResult.Check.warn("slot_decoding", "the first change of " + slot + " did not decode within "
                        + DECODING_TIMEOUT_S + " s (a long backlog or a large transaction): not checked");
            if (state.equals("55006"))   // the slot became active meanwhile
                return new ProbeResult.Check("slot_decoding", true, slot + " is in use: not checked");
            return ProbeResult.Check.warn("slot_decoding", "could not decode " + slot + ": SQLState " + state + " "
                    + e.getMessage());
        } finally {
            conn.rollback();
            conn.setAutoCommit(auto);
        }
    }

    static String publicationName(Config c) { return c.string("publication", "arus_" + c.sub("slot").string("name")); }

    @Override
    public List<Monitor> monitors(Config c) { return List.of(new SlotMonitor(c)); }

    @Override public Schema outputSchema(Config c) { return PgCatalog.read(c); }

    @Override
    public Source<ArusRecord, ?, ?> createSource(ConnectorContext ctx) {
        Config c = ctx.config();
        List<String> ops = operations(c);
        Set<ArusRecord.Op> listen = EnumSet.noneOf(ArusRecord.Op.class);
        if (ops.contains("snapshot")) listen.add(ArusRecord.Op.READ);
        if (ops.contains("insert")) listen.add(ArusRecord.Op.CREATE);
        if (ops.contains("update")) listen.add(ArusRecord.Op.UPDATE);
        if (ops.contains("delete")) listen.add(ArusRecord.Op.DELETE);
        if (ops.contains("truncate")) listen.add(ArusRecord.Op.TRUNCATE);
        String slot = c.sub("slot").string("name");
        List<String> tables = c.strings("tables");
        Properties dbz = new Properties();
        dbz.setProperty("publication.name", publicationName(c));
        dbz.setProperty("publication.autocreate.mode", "filtered");   // only the listed tables; no superuser needed
        dbz.setProperty("decimal.handling.mode", "precise");
        // TRUNCATE as an event; the sink decides with on_truncate (roadmap M1.5 finding 9)
        dbz.setProperty("truncate.handling.mode", "include");
        // declared lengths of text columns in the event schema, so a changed varchar(n) is noticed (RecordConverter)
        dbz.setProperty("column.propagate.source.type", ".*");
        // Flink CDC sees that a snapshot chunk is done only when a poll of the Debezium queue comes back empty, after
        // poll.interval.ms (500 ms by default): a pause that long after every chunk (roadmap M1.5 finding 19)
        dbz.setProperty("poll.interval.ms", "20");
        long built = currentLsn(c);
        RecordConverter converter = new RecordConverter(ctx.schema(), listen, ID, ctx.schemaChange(), new LsnPositions(),
                built < 0 ? null : LsnPositions.format(built));
        // what PostgresSourceBuilder does, with ReplayingDialect in place of PostgresDialect: no change is dropped by
        // the snapshot filter of the stream reader (defect M1.4 no. 1)
        PostgresSourceConfigFactory f = new PostgresSourceConfigFactory();
        f.hostname(c.string("hostname"));
        f.port(c.integer("port", 5432));
        f.database(c.string("database"));
        f.schemaList(tables.stream().map(t -> t.substring(0, t.indexOf('.'))).distinct().toArray(String[]::new));
        f.tableList(tables.toArray(String[]::new));
        f.username(c.string("username"));
        f.password(c.string("password", ""));
        f.slotName(slot);
        f.decodingPluginName("pgoutput");
        int chunkSize = c.integer("chunk_size", 8096);
        f.splitSize(chunkSize);
        f.skipSnapshotBackfill(true);
        f.startupOptions(ops.contains("snapshot") ? StartupOptions.initial() : StartupOptions.latest());
        f.debeziumProperties(dbz);
        PostgresIncrementalSource<ArusRecord> source = new PostgresIncrementalSource<>(f, converter, new PostgresOffsetFactory(),
                new ReplayingDialect(f.create(0)));
        SnapshotTracker tracker = ops.contains("snapshot") ? new SnapshotTracker(tables, rowEstimates(c), chunkSize) : null;
        return MeteredSource.wrap(source, converter, tracker, new JobRelease.Resources(),
                new PublicationFailures(slot, publicationName(c)));
    }

    /**
     * {@code pg_class.reltuples} per table: the planner's row estimate, kept by ANALYZE and autovacuum. -1 for a
     * table never analyzed, and for all tables when the catalog cannot be read; the snapshot percentage then counts
     * only the chunks split so far ({@link dev.arus.connector.cdc.common.SnapshotProgress}).
     */
    static java.util.Map<String, Long> rowEstimates(Config c) {
        java.util.Map<String, Long> m = new java.util.LinkedHashMap<>();
        try (Connection conn = PgCatalog.connect(c);
             PreparedStatement ps = conn.prepareStatement("SELECT reltuples::bigint FROM pg_class WHERE oid = ?::regclass")) {
            for (String t : c.strings("tables")) {
                ps.setString(1, t);
                try (ResultSet rs = ps.executeQuery()) {
                    m.put(t, rs.next() ? rs.getLong(1) : -1L);
                }
            }
        } catch (java.sql.SQLException e) {
            for (String t : c.strings("tables")) m.putIfAbsent(t, -1L);
        }
        return m;
    }

    /** The event's LSN, the position of the change in the WAL, as 16 hex digits. */
    static final class LsnPositions implements Positions {
        private static final long serialVersionUID = 1L;

        static String format(long lsn) { return String.format("%016X", lsn); }

        @Override
        public String of(org.apache.kafka.connect.data.Struct source) {
            Long lsn = source.getInt64("lsn");
            return lsn == null ? null : format(lsn);
        }
    }

    /**
     * WAL position now, after the catalog was read for the port schema: events below it may predate a column
     * added since (see {@link RecordConverter}). -1 when it cannot be read: then no event counts as older.
     */
    private static long currentLsn(Config c) {
        try (Connection conn = PgCatalog.connect(c); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT pg_current_wal_lsn() - '0/0'")) {
            rs.next();
            return rs.getLong(1);
        } catch (java.sql.SQLException e) {
            return -1;
        }
    }
}
