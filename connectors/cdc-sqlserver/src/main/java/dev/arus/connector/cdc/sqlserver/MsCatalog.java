package dev.arus.connector.cdc.sqlserver;

import dev.arus.spi.Config;
import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.Schema;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Reads table schemas from the SQL Server catalog and maps them to Arus logical types (spec §5.8). */
final class MsCatalog {
    private MsCatalog() {}

    /**
     * This plugin's own driver, used directly: DriverManager could hand the URL to another plugin's relocated SQL
     * Server driver (spec §5.7, one classloader per job). Debezium does go through DriverManager
     * ({@link JobRelease#ensureDriver}).
     */
    private static final java.sql.Driver DRIVER = new com.microsoft.sqlserver.jdbc.SQLServerDriver();

    static Connection connect(Config c) throws SQLException {
        Properties p = new Properties();
        p.setProperty("user", c.string("username"));
        p.setProperty("password", c.string("password", ""));
        p.setProperty("databaseName", c.string("database"));
        p.setProperty("encrypt", String.valueOf(c.bool("encrypt", true)));
        p.setProperty("trustServerCertificate", String.valueOf(c.bool("trust_server_certificate", false)));
        p.setProperty("loginTimeout", "10");
        p.setProperty("applicationName", "arus");
        String url = "jdbc:sqlserver://" + c.string("hostname") + ":" + c.integer("port", 1433);
        Connection conn = DRIVER.connect(url, p);
        if (conn == null) throw new SQLException("the SQL Server driver does not accept " + url, "08001");
        return conn;
    }

    static Schema read(Config c) {
        List<String> tables = c.strings("tables");
        try (Connection conn = connect(c)) {
            Map<String, List<Schema.Field>> fields = new LinkedHashMap<>();
            Map<String, List<String>> pks = new LinkedHashMap<>();
            List<String> unsupported = new ArrayList<>();
            try (PreparedStatement cols = conn.prepareStatement("SELECT column_name, data_type, is_nullable, numeric_precision, "
                    + "numeric_scale, datetime_precision, character_maximum_length FROM information_schema.columns "
                    + "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position");
                 PreparedStatement key = conn.prepareStatement("SELECT k.column_name FROM information_schema.table_constraints c "
                         + "JOIN information_schema.key_column_usage k ON k.constraint_schema = c.constraint_schema "
                         + "AND k.constraint_name = c.constraint_name WHERE c.constraint_type = 'PRIMARY KEY' "
                         + "AND c.table_schema = ? AND c.table_name = ? ORDER BY k.ordinal_position")) {
                for (String t : tables) {
                    String schema = t.substring(0, t.indexOf('.')), name = t.substring(t.indexOf('.') + 1);
                    List<Schema.Field> fs = new ArrayList<>();
                    cols.setString(1, schema);
                    cols.setString(2, name);
                    try (ResultSet rs = cols.executeQuery()) {
                        while (rs.next()) {
                            String col = rs.getString(1), type = rs.getString(2).toLowerCase();
                            LogicalType lt = map(type, intOrNull(rs, 4), intOrNull(rs, 5), intOrNull(rs, 6), intOrNull(rs, 7));
                            if (lt == null) unsupported.add(t + "." + col + " (" + type + ")");
                            else fs.add(new Schema.Field(col, lt, "YES".equals(rs.getString(3))));
                        }
                    }
                    List<String> pk = new ArrayList<>();
                    key.setString(1, schema);
                    key.setString(2, name);
                    try (ResultSet rs = key.executeQuery()) {
                        while (rs.next()) pk.add(rs.getString(1));
                    }
                    fields.put(t, fs);
                    pks.put(t, pk);
                }
            }
            List<String> missing = tables.stream().filter(t -> fields.get(t).isEmpty()).toList();
            if (!missing.isEmpty()) throw new IllegalArgumentException("tables not found or not readable: " + missing);
            if (!unsupported.isEmpty()) throw new IllegalArgumentException("column types not supported yet: " + unsupported);
            List<Schema.Table> out = new ArrayList<>();
            for (String t : tables) out.add(new Schema.Table(t, fields.get(t), pks.get(t)));
            return new Schema(out);
        } catch (SQLException e) {
            throw new IllegalArgumentException("cannot read the catalog: " + e.getMessage(), e);
        }
    }

    /**
     * null = not supported (yet); lossy mappings are never made silently. Text lengths are upper bounds in
     * characters: (n)varchar(n) holds at most n characters whatever the encoding; max (-1) is unbounded.
     */
    static LogicalType map(String type, Integer precision, Integer scale, Integer dtPrecision, Integer length) {
        return switch (type) {
            case "bit" -> LogicalType.of(Kind.BOOLEAN);
            case "tinyint", "smallint", "int" -> LogicalType.of(Kind.INT);
            case "bigint" -> LogicalType.of(Kind.BIGINT);
            case "real" -> LogicalType.of(Kind.FLOAT);
            case "float" -> precision != null && precision <= 24 ? LogicalType.of(Kind.FLOAT) : LogicalType.of(Kind.DOUBLE);
            case "decimal", "numeric" -> LogicalType.decimal(precision, scale == null ? 0 : scale);
            case "money" -> LogicalType.decimal(19, 4);
            case "smallmoney" -> LogicalType.decimal(10, 4);
            case "char", "varchar", "nchar", "nvarchar" -> LogicalType.string(length == null ? -1 : length);
            case "text", "ntext" -> LogicalType.of(Kind.STRING);
            case "uniqueidentifier" -> LogicalType.string(36);
            case "binary", "varbinary", "image" -> LogicalType.of(Kind.BYTES);
            case "date" -> LogicalType.of(Kind.DATE);
            case "time" -> LogicalType.temporal(Kind.TIME, dt(dtPrecision));
            case "datetime2" -> LogicalType.temporal(Kind.TIMESTAMP, dt(dtPrecision));
            case "datetime" -> LogicalType.temporal(Kind.TIMESTAMP, 3);
            case "smalldatetime" -> LogicalType.temporal(Kind.TIMESTAMP, 0);
            case "datetimeoffset" -> LogicalType.temporal(Kind.TIMESTAMP_LTZ, dt(dtPrecision));
            default -> null;
        };
    }

    /**
     * Rows per table from {@code sys.partitions} (heap or clustered index): kept by SQL Server, no statistics
     * needed. -1 when it cannot be read; the snapshot percentage then counts only the chunks split so far.
     */
    static Map<String, Long> rowEstimates(Config c) {
        Map<String, Long> m = new LinkedHashMap<>();
        try (Connection conn = connect(c);
             PreparedStatement ps = conn.prepareStatement("SELECT SUM(rows) FROM sys.partitions "
                     + "WHERE object_id = OBJECT_ID(?) AND index_id IN (0, 1)")) {
            for (String t : c.strings("tables")) {
                ps.setString(1, quoted(t));
                try (ResultSet rs = ps.executeQuery()) {
                    long n = rs.next() ? rs.getLong(1) : -1;
                    m.put(t, rs.wasNull() ? -1L : n);
                }
            }
        } catch (SQLException e) {
            for (String t : c.strings("tables")) m.putIfAbsent(t, -1L);
        }
        return m;
    }

    /** The highest LSN the capture job has recorded, as 20 hex digits; null when none or unreadable. */
    static String maxLsn(Config c) {
        try (Connection conn = connect(c); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT sys.fn_cdc_get_max_lsn()")) {
            return rs.next() ? hex(rs.getBytes(1)) : null;
        } catch (SQLException e) {
            return null;
        }
    }

    /** {@code [schema].[table]} for OBJECT_ID and HAS_PERMS_BY_NAME. */
    static String quoted(String schemaDotTable) {
        int i = schemaDotTable.indexOf('.');
        return "[" + schemaDotTable.substring(0, i).replace("]", "]]") + "].[" + schemaDotTable.substring(i + 1).replace("]", "]]") + "]";
    }

    /** null for null or all zeros (no LSN). */
    static String hex(byte[] b) {
        if (b == null) return null;
        boolean zero = true;
        for (byte x : b) zero &= x == 0;
        return zero ? null : java.util.HexFormat.of().withUpperCase().formatHex(b);
    }

    private static Integer intOrNull(ResultSet rs, int i) throws SQLException {
        Object o = rs.getObject(i);
        return o == null ? null : ((Number) o).intValue();
    }

    private static int dt(Integer p) { return p == null ? 7 : p; }
}
