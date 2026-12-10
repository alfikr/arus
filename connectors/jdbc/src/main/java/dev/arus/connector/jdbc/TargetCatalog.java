package dev.arus.connector.jdbc;

import dev.arus.spi.Config;
import dev.arus.spi.LogicalType;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Columns and primary key of target tables, read from the target database's catalog. */
final class TargetCatalog {
    record Column(String name, LogicalType type, String dbType, boolean nullable) {}

    record Table(String name, Map<String, Column> columns, List<String> primaryKey, List<String> unsupported) {}

    private TargetCatalog() {}

    static Connection connect(Config c) throws SQLException {
        return Dialect.connect(c.string("url"), c.string("username"), c.string("password", ""));
    }

    /** Null when the table does not exist. */
    static Table read(Connection conn, Dialect d, String schemaDotTable) throws SQLException {
        int dot = schemaDotTable.indexOf('.');
        String schema = dot < 0 ? (d == Dialect.MYSQL ? conn.getCatalog() : "public") : schemaDotTable.substring(0, dot);
        String table = dot < 0 ? schemaDotTable : schemaDotTable.substring(dot + 1);
        Map<String, Column> cols = new LinkedHashMap<>();
        List<String> unsupported = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(d.columnsQuery())) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1), type = rs.getString(2).toLowerCase();
                    LogicalType lt = d.map(type, intOrNull(rs, 4), intOrNull(rs, 5), intOrNull(rs, 6), rs.getString(7).toLowerCase(),
                            intOrNull(rs, 8));
                    if (lt == null) unsupported.add(name + " (" + type + ")");
                    cols.put(name, new Column(name, lt, type, "YES".equals(rs.getString(3))));
                }
            }
        }
        if (cols.isEmpty()) return null;
        List<String> pk = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(d.keyQuery())) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) pk.add(rs.getString(1));
            }
        }
        return new Table(schemaDotTable, cols, pk, unsupported);
    }

    private static Integer intOrNull(ResultSet rs, int i) throws SQLException {
        Object o = rs.getObject(i);
        return o == null ? null : ((Number) o).intValue();
    }
}
