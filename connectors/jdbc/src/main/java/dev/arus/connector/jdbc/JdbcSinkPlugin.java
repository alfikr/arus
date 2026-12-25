package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.Config;
import dev.arus.spi.ConnectorContext;
import dev.arus.spi.LogicalType;
import dev.arus.spi.ProbeResult;
import dev.arus.spi.Problem;
import dev.arus.spi.Schema;
import dev.arus.spi.Secrets;
import dev.arus.spi.SinkPlugin;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.api.connector.sink2.Sink;

/**
 * {@code arus.jdbc}: idempotent upsert into PostgreSQL, MySQL or SQL Server tables (spec §5.8). SQL Server URLs are
 * {@code jdbc:sqlserver://host:1433;databaseName=shop;encrypt=true}; the upsert there is a MERGE.
 *
 * <pre>
 * sink:
 *   type: jdbc
 *   connector: arus.jdbc@0.1.0
 *   url: jdbc:mysql://replica:3306/shop
 *   username: arus
 *   password: ${env:REPLICA_PASSWORD}
 *   table_mapping: { public.orders: shop.orders }   # default: the same name
 *   upsert_key: primary_key
 *   on_delete: delete                                # delete | soft_delete | ignore
 *   soft_delete_column: deleted_at                   # required for soft_delete
 *   schema_change: fail                              # fail | evolve | ignore
 *   write_mode: upsert                               # upsert | ordered
 *   on_truncate: fail                                # fail | delete | ignore
 *   foreign_keys: enforce                            # enforce | ignore: the sink's session skips foreign key checks
 *   commit_table: arus_commits                       # write_mode ordered: applied committables
 *   batch_size: 500
 *   max_buffered_rows: 100000                        # changes per subtask held in memory; 0: no bound
 *   spill_table: arus_spill                          # where a full buffer goes until its checkpoint completes
 *   bulk_write: copy                                 # copy (PostgreSQL default) | batch
 * </pre>
 *
 * {@code bulk_write: copy} (PostgreSQL only, its default) writes the upserts of a table that gather in a transaction
 * with COPY into a temporary staging table and one {@code INSERT … SELECT … ON CONFLICT} ({@link PgCopy}); fewer than
 * {@link JdbcCommitter#COPY_MIN} of them, and every delete, go row by row as under {@code batch}. The result is the
 * same; COPY is several times faster for snapshots and big checkpoints.
 *
 * {@code max_buffered_rows} bounds the changes a sink subtask holds in memory between two checkpoints. A full buffer
 * is written to {@code spill_table} in the target (created if missing) with its fields still protected, and applied
 * to the target tables with the rest of the checkpoint, after it completes ({@link Spill}). A snapshot of a big table
 * then needs memory for {@code max_buffered_rows} changes, not for everything read in one checkpoint interval; the
 * price is that spilled changes are written twice.
 *
 * {@code write_mode: upsert} writes the last change per row of each checkpoint, in any order across rows.
 * {@code write_mode: ordered} writes every change in source order, so the target passes through the source's states
 * and constraints across rows that the source also enforces hold (roadmap M1.5 finding 8). It needs sink parallelism
 * 1, keeps every change of an interval in memory, and records applied checkpoints in {@code commit_table}, which the
 * sink creates if it is missing.
 *
 * {@code on_truncate} says what a truncate at the source does: {@code fail} stops the pipeline with TRUNCATED, so
 * the target is not left silently holding rows the source no longer has; {@code delete} removes every row of the
 * table as {@code on_delete} removes one (DELETE, or setting the soft delete column; nothing under ignore), in one
 * transaction with the other changes, which needs sink parallelism 1; {@code ignore} keeps the rows.
 *
 * {@code foreign_keys: ignore} turns foreign key checks off in the sink's own session: {@code SET SESSION
 * foreign_key_checks = 0} on MySQL, {@code SET session_replication_role = replica} on PostgreSQL. The latter needs a
 * superuser or the SET privilege on that parameter (PostgreSQL 15), and also keeps the target's triggers and
 * cascading foreign key actions from firing for the sink's writes. The target then holds what the source holds,
 * in whatever order rows arrive; other sessions still see the constraints.
 * SQL Server has no such session setting, so there it is refused.
 */
public final class JdbcSinkPlugin implements SinkPlugin {
    static final String ID = "arus.jdbc";

    @Override public String id() { return ID; }

    @Override
    public List<Problem> validate(Config c) {
        List<Problem> p = new ArrayList<>();
        String path = c.path();
        if (!c.has("url")) p.add(Problem.error(path + ".url", "is required"));
        else try {
            Dialect.of(c.string("url"));
        } catch (IllegalArgumentException e) {
            p.add(Problem.error(path + ".url", e.getMessage()));
        }
        if (!c.has("username")) p.add(Problem.error(path + ".username", "is required"));
        String onDelete = c.string("on_delete", "delete");
        if (!Set.of("delete", "soft_delete", "ignore").contains(onDelete))
            p.add(Problem.error(path + ".on_delete", "must be delete, soft_delete or ignore"));
        if (onDelete.equals("soft_delete") && !c.has("soft_delete_column"))
            p.add(Problem.error(path + ".soft_delete_column", "is required when on_delete is soft_delete"));
        if (!c.string("upsert_key", "primary_key").equals("primary_key"))
            p.add(Problem.error(path + ".upsert_key", "only primary_key is supported"));
        if (!Set.of("fail", "evolve", "ignore").contains(c.string("schema_change", "fail")))
            p.add(Problem.error(path + ".schema_change", "must be fail, evolve or ignore"));
        if (!Set.of("upsert", "ordered").contains(c.string("write_mode", "upsert")))
            p.add(Problem.error(path + ".write_mode", "must be upsert or ordered"));
        if (c.has("commit_table") && !c.string("write_mode", "upsert").equals("ordered"))
            p.add(Problem.warning(path + ".commit_table", "is used only with write_mode ordered"));
        String onTruncate = c.string("on_truncate", "fail");
        if (!Set.of("fail", "delete", "ignore").contains(onTruncate))
            p.add(Problem.error(path + ".on_truncate", "must be fail, delete or ignore"));
        else if (onTruncate.equals("delete") && onDelete.equals("ignore"))
            p.add(Problem.warning(path + ".on_truncate", "delete removes rows as on_delete does, and on_delete is ignore, so a "
                    + "truncate removes nothing"));
        if (!Set.of("enforce", "ignore").contains(c.string("foreign_keys", "enforce")))
            p.add(Problem.error(path + ".foreign_keys", "must be enforce or ignore"));
        String bulk = c.string("bulk_write", null);
        if (bulk != null && !Set.of("copy", "batch").contains(bulk))
            p.add(Problem.error(path + ".bulk_write", "must be copy or batch"));
        else if ("copy".equals(bulk) && !c.string("url", "jdbc:postgresql:").startsWith("jdbc:postgresql:"))
            p.add(Problem.error(path + ".bulk_write", "copy needs PostgreSQL; MySQL and SQL Server write with batch"));
        if (foreignKeysIgnored(c) && c.string("url", "").startsWith("jdbc:sqlserver:"))
            p.add(Problem.error(path + ".foreign_keys", "ignore is not supported on SQL Server: it has no session setting that "
                    + "turns foreign key checks off (ALTER TABLE ... NOCHECK CONSTRAINT would turn them off for every session)"));
        if (c.integer("batch_size", 500) < 1) p.add(Problem.error(path + ".batch_size", "must be at least 1"));
        if (maxBuffered(c) < 0) p.add(Problem.error(path + ".max_buffered_rows", "must be 0 (no bound) or more"));
        else if (maxBuffered(c) == 0 && c.has("spill_table"))
            p.add(Problem.warning(path + ".spill_table", "is used only when max_buffered_rows is more than 0"));
        String pw = c.reference("password");
        if (pw != null && !pw.isEmpty() && !Secrets.isReference(pw))
            p.add(Problem.warning(path + ".password", "written in the pipeline; use a reference such as ${env:DB_PASSWORD} "
                    + "so the password stays out of the definition and the job graph"));
        return p;
    }

    /**
     * Connection, and for each table in {@code table_mapping}: that it exists and that the user may write it (and,
     * with {@code schema_change: evolve}, alter it). Privileges are read from the catalog on PostgreSQL; on MySQL
     * only existence is checked.
     */
    @Override
    public ProbeResult probe(Config c) {
        List<ProbeResult.Check> checks = new ArrayList<>();
        try (Connection conn = TargetCatalog.connect(c)) {
            checks.add(new ProbeResult.Check("connection", true, conn.getMetaData().getDatabaseProductName() + " "
                    + conn.getMetaData().getDatabaseProductVersion()));
            Dialect d = Dialect.of(c.string("url"));
            boolean evolve = c.string("schema_change", "fail").equals("evolve");
            if (ordered(c)) checks.add(creatableCheck(conn, d, "commit table", commitTable(c)));
            if (maxBuffered(c) > 0) checks.add(creatableCheck(conn, d, "spill table", spillTable(c)));
            if (foreignKeysIgnored(c)) {
                String refused = sessionSetupRefused(conn, d, c);
                checks.add(new ProbeResult.Check("foreign_keys: ignore", refused == null, refused == null
                        ? "the session may turn foreign key checks off" : "the session may not turn foreign key checks off: "
                        + refused + (d == Dialect.POSTGRES ? " (needs a superuser, or GRANT SET ON PARAMETER "
                        + "session_replication_role on PostgreSQL 15 and later)" : "")));
            }
            for (String target : c.stringMap("table_mapping").values()) {
                TargetCatalog.Table t = TargetCatalog.read(conn, d, target);
                if (t == null) {
                    checks.add(new ProbeResult.Check("table " + target, false, "does not exist"));
                    continue;
                }
                constraintChecks(conn, d, target, t, c, checks);
                if (d == Dialect.MYSQL) {
                    checks.add(new ProbeResult.Check("table " + target, true, "exists"));
                    continue;
                }
                List<String> missing = new ArrayList<>();
                if (d == Dialect.SQLSERVER) {
                    String q = d.table(TargetCatalog.qualified(conn, d, target));
                    try (var ps = conn.prepareStatement("SELECT HAS_PERMS_BY_NAME(?, 'OBJECT', 'INSERT'), "
                            + "HAS_PERMS_BY_NAME(?, 'OBJECT', 'UPDATE'), HAS_PERMS_BY_NAME(?, 'OBJECT', 'DELETE'), "
                            + "HAS_PERMS_BY_NAME(?, 'OBJECT', 'ALTER')")) {
                        for (int i = 1; i <= 4; i++) ps.setString(i, q);
                        try (var rs = ps.executeQuery()) {
                            rs.next();
                            if (rs.getInt(1) != 1) missing.add("INSERT");
                            if (rs.getInt(2) != 1) missing.add("UPDATE");
                            if (rs.getInt(3) != 1 && !c.string("on_delete", "delete").equals("ignore")) missing.add("DELETE");
                            if (evolve && rs.getInt(4) != 1) missing.add("ALTER (for schema_change: evolve)");
                        }
                    }
                    checks.add(new ProbeResult.Check("table " + target, missing.isEmpty(),
                            missing.isEmpty() ? "writable" : "missing " + missing));
                    continue;
                }
                try (var ps = conn.prepareStatement("SELECT has_table_privilege(?::regclass, 'INSERT'), "
                        + "has_table_privilege(?::regclass, 'UPDATE'), has_table_privilege(?::regclass, 'DELETE'), "
                        + "pg_has_role((SELECT relowner FROM pg_class WHERE oid = ?::regclass), 'USAGE')")) {
                    for (int i = 1; i <= 4; i++) ps.setString(i, target);
                    try (var rs = ps.executeQuery()) {
                        rs.next();
                        if (!rs.getBoolean(1)) missing.add("INSERT");
                        if (!rs.getBoolean(2)) missing.add("UPDATE");
                        if (!rs.getBoolean(3) && !c.string("on_delete", "delete").equals("ignore")) missing.add("DELETE");
                        if (evolve && !rs.getBoolean(4)) missing.add("ownership (ALTER TABLE for schema_change: evolve)");
                    }
                }
                checks.add(new ProbeResult.Check("table " + target, missing.isEmpty(),
                        missing.isEmpty() ? "writable" : "missing " + missing));
            }
        } catch (SQLException e) {
            checks.add(new ProbeResult.Check("connection", false, SqlErrors.describe(e)));
        }
        return new ProbeResult(checks);
    }

    /**
     * The target's constraints across rows as WARN checks. Probe does not know the sink's parallelism; the checks are
     * those of one subtask, and validate repeats them with the real parallelism, where some become errors.
     */
    private static void constraintChecks(Connection conn, Dialect d, String target, TargetCatalog.Table t, Config c,
                                         List<ProbeResult.Check> checks) throws SQLException {
        Set<String> targets = new HashSet<>();
        for (String m : c.stringMap("table_mapping").values()) targets.add(TargetCatalog.qualified(conn, d, m));
        String q = TargetCatalog.qualified(conn, d, target);
        for (Problem pr : TargetConstraints.check("", q, TargetCatalog.constraints(conn, d, target, t.primaryKey()), targets, 1,
                ordered(c), foreignKeysIgnored(c), c.string("on_delete", "delete"), d))
            checks.add(ProbeResult.Check.warn("table " + target + " constraints", pr.message()));
    }

    static boolean ordered(Config c) { return c.string("write_mode", "upsert").equals("ordered"); }

    static boolean foreignKeysIgnored(Config c) { return c.string("foreign_keys", "enforce").equals("ignore"); }

    /** The statement that turns foreign key checks off for the session; null when {@code foreign_keys: enforce}. */
    static String sessionSetup(Config c, Dialect d) {
        if (!foreignKeysIgnored(c) || d == Dialect.SQLSERVER) return null;   // SQL Server: refused by validate
        return d == Dialect.POSTGRES ? "SET session_replication_role = replica" : "SET SESSION foreign_key_checks = 0";
    }

    /** Whether the user may run {@link #sessionSetup}; tried in a transaction that is rolled back. Null if it may. */
    static String sessionSetupRefused(Connection conn, Dialect d, Config c) {
        String setup = sessionSetup(c, d);
        if (setup == null) return null;
        try {
            boolean auto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (var st = conn.createStatement()) {
                st.execute(d == Dialect.POSTGRES ? "SET LOCAL session_replication_role = replica" : setup);
            } finally {
                conn.rollback();
                if (d == Dialect.MYSQL) try (var st = conn.createStatement()) { st.execute("SET SESSION foreign_key_checks = 1"); }
                conn.setAutoCommit(auto);
            }
            return null;
        } catch (SQLException e) {
            return SqlErrors.describe(e);
        }
    }

    static String commitTable(Config c) { return c.string("commit_table", "arus_commits"); }

    static String spillTable(Config c) { return c.string("spill_table", "arus_spill"); }

    static int maxBuffered(Config c) { return c.integer("max_buffered_rows", 100_000); }

    /** The commit table or the spill table exists, or the sink can create it when the job is built. */
    private static ProbeResult.Check creatableCheck(Connection conn, Dialect d, String what, String name) throws SQLException {
        if (TargetCatalog.read(conn, d, name) != null) return new ProbeResult.Check(what + " " + name, true, "exists");
        boolean may = true;
        if (d == Dialect.POSTGRES) {
            int i = name.indexOf('.');
            try (var ps = conn.prepareStatement("SELECT has_schema_privilege(?, 'CREATE')")) {
                ps.setString(1, i < 0 ? "public" : name.substring(0, i));
                try (var rs = ps.executeQuery()) {
                    may = rs.next() && rs.getBoolean(1);
                }
            }
        } else if (d == Dialect.SQLSERVER) {
            // CREATE TABLE in the database, and ALTER on the schema the table goes into
            int i = name.indexOf('.');
            try (var ps = conn.prepareStatement("SELECT HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'CREATE TABLE'), "
                    + "HAS_PERMS_BY_NAME(?, 'SCHEMA', 'ALTER')")) {
                ps.setString(1, i < 0 ? d.defaultSchema(conn) : name.substring(0, i));
                try (var rs = ps.executeQuery()) {
                    may = rs.next() && rs.getInt(1) == 1 && rs.getInt(2) == 1;
                }
            }
        }
        return new ProbeResult.Check(what + " " + name, may, may ? "missing; created when the job is built"
                : "missing, and the user may not create it");
    }

    /**
     * {@code CREATE TABLE IF NOT EXISTS} that holds when pipelines start at the same time against one target:
     * PostgreSQL's check is not safe against a concurrent create, which then fails with a unique violation on its
     * catalog (or duplicate_table; MySQL 1050). The table exists by then; the statement is run once more to be sure.
     */
    static void createIfAbsent(Connection conn, String create) throws SQLException {
        try (var st = conn.createStatement()) {
            st.execute(create);
        } catch (SQLException e) {
            // SQL Server: 2714 "There is already an object named ..."
            boolean race = "23505".equals(e.getSQLState()) || "42P07".equals(e.getSQLState()) || e.getErrorCode() == 1050
                    || e.getErrorCode() == 2714;
            if (!race) throw e;
            if (!conn.getAutoCommit()) conn.rollback();
            try (var st = conn.createStatement()) {
                st.execute(create);
            }
        }
    }

    static String target(Config c, String source) { return c.stringMap("table_mapping").getOrDefault(source, source); }

    @Override
    public List<Problem> acceptsSchema(Config c, Schema schema) { return acceptsSchema(c, schema, 1); }

    /** Also the target's constraints across rows ({@link TargetConstraints}), which depend on the sink's parallelism. */
    @Override
    public List<Problem> acceptsSchema(Config c, Schema schema, int parallelism) {
        List<Problem> p = new ArrayList<>();
        String path = c.path();
        Dialect d = Dialect.of(c.string("url"));
        if (c.string("on_truncate", "fail").equals("delete") && parallelism > 1)
            p.add(Problem.error(path + ".on_truncate", "delete needs sink parallelism 1, it is " + parallelism + ": the "
                    + "table's rows are spread over the subtasks, and a truncate committed by one would not order with the "
                    + "rows the others commit"));
        if (ordered(c) && parallelism > 1)
            p.add(Problem.error(path + ".write_mode", "ordered needs sink parallelism 1, it is " + parallelism + ": changes of "
                    + "different subtasks are committed in separate transactions, so the source order is lost"));
        Set<String> mapped = new HashSet<>(c.stringMap("table_mapping").keySet());
        try (Connection conn = TargetCatalog.connect(c)) {
            if (foreignKeysIgnored(c)) {
                String refused = sessionSetupRefused(conn, d, c);
                if (refused != null)
                    p.add(Problem.error(path + ".foreign_keys", "ignore: the user may not turn foreign key checks off: " + refused
                            + (d == Dialect.POSTGRES ? "; it needs a superuser, or GRANT SET ON PARAMETER "
                            + "session_replication_role (PostgreSQL 15 and later)" : "")));
                else if (d == Dialect.POSTGRES)
                    p.add(Problem.warning(path + ".foreign_keys", "ignore runs the sink's session with session_replication_role "
                            + "replica: the target's triggers and cascading foreign key actions do not fire for its writes"));
            }
            Set<String> targets = new HashSet<>();
            for (Schema.Table s : schema.tables()) targets.add(TargetCatalog.qualified(conn, d, target(c, s.name())));
            for (Schema.Table s : schema.tables()) {
                mapped.remove(s.name());
                String tname = target(c, s.name());
                TargetCatalog.Table t = TargetCatalog.read(conn, d, tname);
                String at = path + ".table_mapping." + s.name();
                if (t == null) {
                    p.add(Problem.error(at, "target table " + tname + " does not exist"));
                    continue;
                }
                if (s.primaryKey().isEmpty()) {
                    p.add(Problem.error(at, "source table " + s.name() + " has no primary key to upsert on"));
                    continue;
                }
                if (!new HashSet<>(t.primaryKey()).equals(new HashSet<>(s.primaryKey())))
                    p.add(Problem.error(at, "target primary key " + t.primaryKey() + " differs from the source key "
                            + s.primaryKey() + "; upserts would not find their row"));
                for (Schema.Field f : s.fields()) {
                    TargetCatalog.Column col = t.columns().get(f.name());
                    if (col == null) {
                        p.add(Problem.error(at, "column " + f.name() + " is missing in " + tname));
                    } else if (col.type() == null) {
                        p.add(Problem.error(at, "column " + tname + "." + f.name() + " has type " + col.dbType()
                                + ", which the sink does not support"));
                    } else if (!f.type().fitsInto(col.type())) {
                        p.add(Problem.error(at, f.name() + ": " + f.type() + " does not fit " + col.dbType() + " ("
                                + col.type() + ") without losing information; use schema_cast to accept the loss"));
                    } else if (f.nullable() && !col.nullable()) {
                        p.add(Problem.warning(at, f.name() + " can be NULL at the source but is NOT NULL in " + tname));
                    }
                }
                p.addAll(TargetConstraints.check(at, TargetCatalog.qualified(conn, d, tname),
                        TargetCatalog.constraints(conn, d, tname, t.primaryKey()), targets, parallelism,
                        ordered(c), foreignKeysIgnored(c), c.string("on_delete", "delete"), d));
                if (c.string("on_delete", "delete").equals("soft_delete")) {
                    String sd = c.string("soft_delete_column");
                    TargetCatalog.Column col = t.columns().get(sd);
                    if (col == null) p.add(Problem.error(path + ".soft_delete_column", sd + " is missing in " + tname));
                    else if (col.type() == null || !Set.of(LogicalType.Kind.TIMESTAMP, LogicalType.Kind.TIMESTAMP_LTZ)
                            .contains(col.type().kind()))
                        p.add(Problem.error(path + ".soft_delete_column", sd + " must be a timestamp column"));
                    else if (s.field(sd) != null)
                        p.add(Problem.error(path + ".soft_delete_column", sd + " is also a source column"));
                }
            }
        } catch (SQLException e) {
            p.add(Problem.error(path, "cannot read the target catalog: " + e.getMessage()));
        }
        for (String m : mapped) p.add(Problem.warning(path + ".table_mapping." + m, "the source does not read this table"));
        return p;
    }

    @Override
    public Sink<ArusRecord> createSink(ConnectorContext ctx) {
        Config c = ctx.config();
        Dialect d = Dialect.of(c.string("url"));
        String onDelete = c.string("on_delete", "delete");
        List<TablePlan> plans = new ArrayList<>();
        CommitMarks marks = null;
        Spill spill = maxBuffered(c) > 0 ? Spill.of(d, spillTable(c)) : null;
        try (Connection conn = TargetCatalog.connect(c)) {
            boolean copy = d == Dialect.POSTGRES && !c.string("bulk_write", "copy").equals("batch");
            for (Schema.Table s : ctx.schema().tables()) {
                String tname = target(c, s.name());
                TargetCatalog.Table t = TargetCatalog.read(conn, d, tname);
                if (t == null) throw new IllegalStateException("target table " + tname + " does not exist");
                List<String> cols = new ArrayList<>(s.fields().stream().map(Schema.Field::name).toList());
                List<String> ph = new ArrayList<>(cols.stream().map(n -> d.placeholder(t.columns().get(n).dbType())).toList());
                if (onDelete.equals("soft_delete")) {
                    // a row inserted again after a delete is alive again; NULL is a literal, nothing to bind
                    cols.add(c.string("soft_delete_column"));
                    ph.add("NULL");
                }
                String where = s.primaryKey().stream().map(k -> d.quote(k) + " = " + d.placeholder(t.columns().get(k).dbType()))
                        .collect(Collectors.joining(" AND "));
                String table = d.table(tname);
                boolean truncates = c.string("on_truncate", "fail").equals("delete");
                String sd = onDelete.equals("soft_delete") ? d.quote(c.string("soft_delete_column")) : null;
                LogicalType[] types = s.fields().stream().map(Schema.Field::type).toArray(LogicalType[]::new);
                int[] key = s.primaryKey().stream().mapToInt(s::indexOf).toArray();
                plans.add(new TablePlan(s.name(), tname,
                        d.upsert(table, cols, ph, s.primaryKey()),
                        onDelete.equals("delete") ? "DELETE FROM " + table + " WHERE " + where : null,
                        sd != null ? "UPDATE " + table + " SET " + sd + " = ? WHERE " + where : null,
                        !truncates || onDelete.equals("ignore") ? null
                                : sd != null ? "UPDATE " + table + " SET " + sd + " = ? WHERE " + sd + " IS NULL"
                                : "DELETE FROM " + table,
                        types, key,
                        copy ? PgCopy.plan(plans.size(), table, cols, ph, types, key, s.primaryKey()) : null));
            }
            if (ordered(c)) {
                marks = CommitMarks.of(d, commitTable(c));
                createIfAbsent(conn, marks.create());
            }
            if (spill != null) createIfAbsent(conn, spill.create());
        } catch (SQLException e) {
            throw new IllegalStateException("cannot read the target catalog: " + e.getMessage(), e);
        }
        // The job graph gets the reference; the committer resolves it on the task.
        Map<String, Object> conn = new java.util.HashMap<>();
        conn.put("url", c.reference("url"));
        conn.put("username", c.reference("username"));
        conn.put("password", c.reference("password") == null ? "" : c.reference("password"));
        return new JdbcSink(conn, plans, c.integer("batch_size", 500), ctx.wireSchema(), ctx.decryptor(), marks, sessionSetup(c, d),
                c.string("on_truncate", "fail"), maxBuffered(c), spill);
    }

    @Override
    public List<String> addColumns(Config c, Schema.Table table, List<String> columns) {
        Dialect d = Dialect.of(c.string("url"));
        String tname = target(c, table.name());
        List<String> added = new ArrayList<>();
        try (Connection conn = TargetCatalog.connect(c)) {
            TargetCatalog.Table t = TargetCatalog.read(conn, d, tname);
            if (t == null) throw new IllegalStateException("target table " + tname + " does not exist");
            for (String name : columns) {
                Schema.Field f = table.field(name);
                if (f == null) throw new IllegalArgumentException(name + " is not a column of " + table.name());
                TargetCatalog.Column col = t.columns().get(name);
                if (col != null) {
                    if (col.type() == null || !f.type().fitsInto(col.type()))
                        throw new IllegalStateException(tname + "." + name + " exists as " + col.dbType() + ", which does not hold "
                                + f.type());
                    continue;
                }
                String type = d.ddlType(f.type());
                if (type == null) throw new IllegalStateException(f.type() + " has no column type in " + d.name().toLowerCase());
                try (var st = conn.createStatement()) {
                    st.execute(d.addColumn(d.table(tname), d.quote(name), type));
                }
                added.add(name);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("adding columns to " + tname + " failed: " + SqlErrors.describe(e));
        }
        return added;
    }
}
