package dev.arus.connector.cdc.postgres;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.Config;
import dev.arus.spi.ConnectorContext;
import dev.arus.spi.ProbeResult;
import dev.arus.spi.Problem;
import dev.arus.spi.Schema;
import dev.arus.spi.SourcePlugin;
import java.sql.Connection;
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
 *   slot: { name: arus_orders }
 *   publication: arus_orders              # default arus_&lt;slot&gt;; created for the listed tables only
 *   chunk_size: 8096
 * </pre>
 */
public final class PostgresCdcPlugin implements SourcePlugin {
    static final String ID = "arus.cdc-postgres";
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
            if (!t.matches("[A-Za-z_][A-Za-z0-9_$]*\\.[A-Za-z_][A-Za-z0-9_$]*"))
                p.add(Problem.error(c.path() + ".tables", t + " must be schema.table"));
        if (!c.sub("slot").has("name")) p.add(Problem.error(c.path() + ".slot.name", "is required"));
        else if (!c.sub("slot").string("name").matches("[a-z0-9_]{1,63}"))
            p.add(Problem.error(c.path() + ".slot.name", "lower-case letters, digits and _ only (PostgreSQL slot names)"));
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
        return c.has("operations") ? c.strings("operations") : List.of("snapshot", "insert", "update", "delete");
    }

    @Override
    public ProbeResult probe(Config c) {
        List<ProbeResult.Check> checks = new ArrayList<>();
        try (Connection conn = PgCatalog.connect(c); Statement st = conn.createStatement()) {
            checks.add(new ProbeResult.Check("connection", true, conn.getMetaData().getDatabaseProductVersion()));
            try (ResultSet rs = st.executeQuery("SHOW wal_level")) {
                rs.next();
                String wal = rs.getString(1);
                checks.add(new ProbeResult.Check("wal_level", wal.equals("logical"), "wal_level=" + wal + " (needs logical)"));
            }
            try (ResultSet rs = st.executeQuery("SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user")) {
                rs.next();
                checks.add(new ProbeResult.Check("replication_privilege", rs.getBoolean(1), "REPLICATION role attribute"));
            }
            try {
                PgCatalog.read(c);
                checks.add(new ProbeResult.Check("tables", true, String.join(", ", c.strings("tables"))));
            } catch (IllegalArgumentException e) {
                checks.add(new ProbeResult.Check("tables", false, e.getMessage()));
            }
        } catch (Exception e) {
            checks.add(new ProbeResult.Check("connection", false, e.getMessage()));
        }
        return new ProbeResult(checks);
    }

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
        String slot = c.sub("slot").string("name");
        List<String> tables = c.strings("tables");
        Properties dbz = new Properties();
        dbz.setProperty("publication.name", c.string("publication", "arus_" + slot));
        dbz.setProperty("publication.autocreate.mode", "filtered");   // only the listed tables; no superuser needed
        dbz.setProperty("decimal.handling.mode", "precise");
        return PostgresIncrementalSource.<ArusRecord>builder()
                .hostname(c.string("hostname"))
                .port(c.integer("port", 5432))
                .database(c.string("database"))
                .schemaList(tables.stream().map(t -> t.substring(0, t.indexOf('.'))).distinct().toArray(String[]::new))
                .tableList(tables.toArray(String[]::new))
                .username(c.string("username"))
                .password(c.string("password", ""))
                .slotName(slot)
                .decodingPluginName("pgoutput")
                .splitSize(c.integer("chunk_size", 8096))
                .skipSnapshotBackfill(true)
                .startupOptions(ops.contains("snapshot") ? StartupOptions.initial() : StartupOptions.latest())
                .debeziumProperties(dbz)
                .deserializer(new RecordConverter(ctx.schema(), listen, ID))
                .build();
    }
}
