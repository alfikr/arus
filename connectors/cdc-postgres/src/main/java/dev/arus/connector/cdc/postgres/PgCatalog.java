package dev.arus.connector.cdc.postgres;

import dev.arus.spi.Config;
import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.Schema;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Reads table schemas from the PostgreSQL catalog and maps them to Arus logical types (spec §5.8). */
final class PgCatalog {
    private PgCatalog() {}

    static Connection connect(Config c) throws SQLException {
        Properties p = new Properties();
        p.setProperty("user", c.string("username"));
        p.setProperty("password", c.string("password", ""));
        p.setProperty("connectTimeout", "10");
        String url = "jdbc:postgresql://" + c.string("hostname") + ":" + c.integer("port", 5432) + "/" + c.string("database");
        Connection conn = DRIVER.connect(url, p);
        if (conn == null) throw new SQLException("the PostgreSQL driver does not accept " + url, "08001");
        return conn;
    }

    /**
     * This plugin's own driver, used directly: DriverManager could hand the URL to another plugin's relocated
     * PostgreSQL driver (spec §5.7, one classloader per job). Debezium does go through DriverManager; it finds this
     * driver because loading the class registers it, and the JDBC sink takes its own drivers out again.
     */
    private static final java.sql.Driver DRIVER = new org.postgresql.Driver();

    static Schema read(Config c) {
        List<String> tables = c.strings("tables");
        try (Connection conn = connect(c)) {
            Map<String, List<Schema.Field>> fields = new LinkedHashMap<>();
            Map<String, List<String>> pks = new LinkedHashMap<>();
            List<String> unsupported = new ArrayList<>();
            for (String t : tables) {
                fields.put(t, new ArrayList<>());
                pks.put(t, new ArrayList<>());
            }
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT table_schema || '.' || table_name, column_name, udt_name, is_nullable, numeric_precision, "
                            + "numeric_scale, datetime_precision, character_maximum_length FROM information_schema.columns "
                            + "WHERE table_schema || '.' || table_name = ANY(?) ORDER BY ordinal_position")) {
                ps.setArray(1, conn.createArrayOf("text", tables.toArray()));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String table = rs.getString(1), col = rs.getString(2), udt = rs.getString(3);
                        LogicalType type = map(udt, (Integer) rs.getObject(5), (Integer) rs.getObject(6), (Integer) rs.getObject(7),
                                (Integer) rs.getObject(8));
                        if (type == null) {
                            unsupported.add(table + "." + col + " (" + udt + ")");
                            continue;
                        }
                        fields.get(table).add(new Schema.Field(col, type, "YES".equals(rs.getString(4))));
                    }
                }
            }
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT n.nspname || '.' || t.relname, a.attname FROM pg_index i "
                            + "JOIN pg_class t ON t.oid = i.indrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
                            + "JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true "
                            + "JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum "
                            + "WHERE i.indisprimary AND n.nspname || '.' || t.relname = ANY(?) ORDER BY k.ord")) {
                ps.setArray(1, conn.createArrayOf("text", tables.toArray()));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) pks.get(rs.getString(1)).add(rs.getString(2));
                }
            }
            List<String> missing = tables.stream().filter(t -> fields.get(t).isEmpty()).toList();
            if (!missing.isEmpty()) throw new IllegalArgumentException("tables not found or not readable: " + missing);
            if (!unsupported.isEmpty())
                throw new IllegalArgumentException("column types not supported yet: " + unsupported
                        + " (numeric needs a declared precision, e.g. numeric(12,2))");
            List<Schema.Table> out = new ArrayList<>();
            for (String t : tables) out.add(new Schema.Table(t, fields.get(t), pks.get(t)));
            return new Schema(out);
        } catch (SQLException e) {
            throw new IllegalArgumentException("cannot read the catalog: " + e.getMessage(), e);
        }
    }

    /** null = not supported (yet); lossy mappings are never made silently. */
    static LogicalType map(String udt, Integer precision, Integer scale, Integer dtPrecision, Integer length) {
        return switch (udt) {
            case "bool" -> LogicalType.of(Kind.BOOLEAN);
            case "int2", "int4" -> LogicalType.of(Kind.INT);
            case "int8" -> LogicalType.of(Kind.BIGINT);
            case "float4" -> LogicalType.of(Kind.FLOAT);
            case "float8" -> LogicalType.of(Kind.DOUBLE);
            case "numeric" -> precision == null ? null : LogicalType.decimal(precision, scale == null ? 0 : scale);
            case "varchar", "bpchar" -> LogicalType.string(length == null ? -1 : length);   // varchar(n): at most n characters
            case "uuid" -> LogicalType.string(36);
            case "name" -> LogicalType.string(63);
            case "text", "citext" -> LogicalType.of(Kind.STRING);
            case "json", "jsonb" -> LogicalType.of(Kind.JSON);
            case "bytea" -> LogicalType.of(Kind.BYTES);
            case "date" -> LogicalType.of(Kind.DATE);
            case "time" -> LogicalType.temporal(Kind.TIME, dt(dtPrecision));
            case "timestamp" -> LogicalType.temporal(Kind.TIMESTAMP, dt(dtPrecision));
            case "timestamptz" -> LogicalType.temporal(Kind.TIMESTAMP_LTZ, dt(dtPrecision));
            default -> null;
        };
    }

    private static int dt(Integer p) { return p == null ? 6 : p; }
}
