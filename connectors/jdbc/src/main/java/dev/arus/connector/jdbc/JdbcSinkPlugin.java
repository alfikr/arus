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
 * {@code arus.jdbc}: idempotent upsert into PostgreSQL or MySQL tables (spec §5.8).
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
 *   schema_change: fail
 *   batch_size: 500
 * </pre>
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
        if (!c.string("schema_change", "fail").equals("fail"))
            p.add(Problem.error(path + ".schema_change", "only fail is supported yet (evolve and ignore: M1.4)"));
        if (c.integer("batch_size", 500) < 1) p.add(Problem.error(path + ".batch_size", "must be at least 1"));
        String pw = c.reference("password");
        if (pw != null && !pw.isEmpty() && !Secrets.isReference(pw))
            p.add(Problem.warning(path + ".password", "written in the pipeline; use a reference such as ${env:DB_PASSWORD} "
                    + "so the password stays out of the definition and the job graph"));
        return p;
    }

    @Override
    public ProbeResult probe(Config c) {
        List<ProbeResult.Check> checks = new ArrayList<>();
        try (Connection conn = TargetCatalog.connect(c)) {
            checks.add(new ProbeResult.Check("connection", true, conn.getMetaData().getDatabaseProductName() + " "
                    + conn.getMetaData().getDatabaseProductVersion()));
        } catch (SQLException e) {
            checks.add(new ProbeResult.Check("connection", false, e.getMessage()));
        }
        return new ProbeResult(checks);
    }

    static String target(Config c, String source) { return c.stringMap("table_mapping").getOrDefault(source, source); }

    @Override
    public List<Problem> acceptsSchema(Config c, Schema schema) {
        List<Problem> p = new ArrayList<>();
        String path = c.path();
        Dialect d = Dialect.of(c.string("url"));
        Set<String> mapped = new HashSet<>(c.stringMap("table_mapping").keySet());
        try (Connection conn = TargetCatalog.connect(c)) {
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
        try (Connection conn = TargetCatalog.connect(c)) {
            for (Schema.Table s : ctx.schema().tables()) {
                String tname = target(c, s.name());
                TargetCatalog.Table t = TargetCatalog.read(conn, d, tname);
                if (t == null) throw new IllegalStateException("target table " + tname + " does not exist");
                List<String> cols = s.fields().stream().map(Schema.Field::name).toList();
                List<String> ph = cols.stream().map(n -> d.placeholder(t.columns().get(n).dbType())).toList();
                String where = s.primaryKey().stream().map(k -> d.quote(k) + " = " + d.placeholder(t.columns().get(k).dbType()))
                        .collect(Collectors.joining(" AND "));
                String table = d.table(tname);
                plans.add(new TablePlan(s.name(), tname,
                        d.upsert(table, cols, ph, s.primaryKey()),
                        onDelete.equals("delete") ? "DELETE FROM " + table + " WHERE " + where : null,
                        onDelete.equals("soft_delete")
                                ? "UPDATE " + table + " SET " + d.quote(c.string("soft_delete_column")) + " = ? WHERE " + where : null,
                        s.fields().stream().map(Schema.Field::type).toArray(LogicalType[]::new),
                        s.primaryKey().stream().mapToInt(s::indexOf).toArray()));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("cannot read the target catalog: " + e.getMessage(), e);
        }
        // The job graph gets the reference; the committer resolves it on the task.
        Map<String, Object> conn = new java.util.HashMap<>();
        conn.put("url", c.reference("url"));
        conn.put("username", c.reference("username"));
        conn.put("password", c.reference("password") == null ? "" : c.reference("password"));
        return new JdbcSink(conn, plans, c.integer("batch_size", 500), ctx.wireSchema(), ctx.decryptor());
    }
}
