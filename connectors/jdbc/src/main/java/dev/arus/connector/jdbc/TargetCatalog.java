package dev.arus.connector.jdbc;

import dev.arus.spi.Config;
import dev.arus.spi.LogicalType;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Columns, primary key and constraints across rows of target tables, read from the target database's catalog. */
final class TargetCatalog {
    record Column(String name, LogicalType type, String dbType, boolean nullable) {}

    record Table(String name, Map<String, Column> columns, List<String> primaryKey, List<String> unsupported) {}

    /** A unique constraint or index besides the primary key; {@code deferred}: checked only at commit. */
    record Unique(String name, List<String> columns, boolean deferred) {}

    /** A foreign key of the table to {@code parent} ({@code schema.table}). */
    record ForeignKey(String name, List<String> columns, String parent, boolean deferred) {}

    /** A foreign key of {@code child} to the table; {@code yields}: deleting a parent row cascades or sets NULL/default. */
    record Referrer(String name, String child, boolean yields) {}

    record Constraints(List<Unique> uniques, List<ForeignKey> foreignKeys, List<Referrer> referrers) {
        boolean none() { return uniques.isEmpty() && foreignKeys.isEmpty() && referrers.isEmpty(); }
    }

    private TargetCatalog() {}

    /**
     * {@code schema.table}, with the connection's default schema (PostgreSQL: public, MySQL: the database, SQL Server:
     * the user's default schema, usually dbo) if none.
     */
    static String qualified(Connection conn, Dialect d, String schemaDotTable) throws SQLException {
        if (schemaDotTable.indexOf('.') >= 0) return schemaDotTable;
        return d.defaultSchema(conn) + "." + schemaDotTable;
    }

    /**
     * Unique constraints and indexes other than the primary key, foreign keys of the table, and foreign keys of other
     * tables to it. Read through {@link DatabaseMetaData}; whether a PostgreSQL unique constraint is deferred comes
     * from {@code pg_constraint} (MySQL checks every constraint at once).
     */
    static Constraints constraints(Connection conn, Dialect d, String schemaDotTable, List<String> primaryKey)
            throws SQLException {
        String q = qualified(conn, d, schemaDotTable);
        int dot = q.indexOf('.');
        String schema = q.substring(0, dot), table = q.substring(dot + 1);
        String cat = d.schemaIsCatalog() ? schema : null, sch = d.schemaIsCatalog() ? null : schema;
        DatabaseMetaData md = conn.getMetaData();

        Set<String> deferredUniques = new HashSet<>();
        if (d == Dialect.POSTGRES) {
            try (PreparedStatement ps = conn.prepareStatement("SELECT c.conname FROM pg_constraint c "
                    + "JOIN pg_class t ON t.oid = c.conrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
                    + "WHERE c.contype = 'u' AND c.condeferred AND n.nspname = ? AND t.relname = ?")) {
                ps.setString(1, schema);
                ps.setString(2, table);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) deferredUniques.add(rs.getString(1));
                }
            }
        }
        Map<String, TreeMap<Integer, String>> idx = new TreeMap<>();
        try (ResultSet rs = md.getIndexInfo(cat, sch, table, true, true)) {
            while (rs.next()) {
                String name = rs.getString("INDEX_NAME");
                if (name == null || rs.getShort("TYPE") == DatabaseMetaData.tableIndexStatistic || rs.getBoolean("NON_UNIQUE"))
                    continue;
                String col = rs.getString("COLUMN_NAME");
                idx.computeIfAbsent(name, k -> new TreeMap<>()).put((int) rs.getShort("ORDINAL_POSITION"),
                        col == null ? "(expression)" : col);
            }
        }
        List<Unique> uniques = new ArrayList<>();
        for (var e : idx.entrySet()) {
            List<String> cols = new ArrayList<>(e.getValue().values());
            if (new HashSet<>(cols).equals(new HashSet<>(primaryKey))) continue;
            uniques.add(new Unique(e.getKey(), cols, deferredUniques.contains(e.getKey())));
        }

        Map<String, ForeignKey> fks = new TreeMap<>();
        Map<String, TreeMap<Integer, String>> fkCols = new HashMap<>();
        try (ResultSet rs = md.getImportedKeys(cat, sch, table)) {
            while (rs.next()) {
                String name = rs.getString("FK_NAME");
                String parent = (d.schemaIsCatalog() ? rs.getString("PKTABLE_CAT") : rs.getString("PKTABLE_SCHEM")) + "."
                        + rs.getString("PKTABLE_NAME");
                boolean deferred = rs.getShort("DEFERRABILITY") == DatabaseMetaData.importedKeyInitiallyDeferred;
                fks.putIfAbsent(name, new ForeignKey(name, List.of(), parent, deferred));
                fkCols.computeIfAbsent(name, k -> new TreeMap<>()).put((int) rs.getShort("KEY_SEQ"), rs.getString("FKCOLUMN_NAME"));
            }
        }
        List<ForeignKey> foreignKeys = new ArrayList<>();
        for (ForeignKey f : fks.values())
            foreignKeys.add(new ForeignKey(f.name(), List.copyOf(fkCols.get(f.name()).values()), f.parent(), f.deferred()));

        Map<String, Referrer> refs = new TreeMap<>();
        try (ResultSet rs = md.getExportedKeys(cat, sch, table)) {
            while (rs.next()) {
                String child = (d.schemaIsCatalog() ? rs.getString("FKTABLE_CAT") : rs.getString("FKTABLE_SCHEM")) + "."
                        + rs.getString("FKTABLE_NAME");
                short rule = rs.getShort("DELETE_RULE");
                boolean yields = rule == DatabaseMetaData.importedKeyCascade || rule == DatabaseMetaData.importedKeySetNull
                        || rule == DatabaseMetaData.importedKeySetDefault;
                refs.putIfAbsent(rs.getString("FK_NAME") + "@" + child, new Referrer(rs.getString("FK_NAME"), child, yields));
            }
        }
        return new Constraints(uniques, foreignKeys, new ArrayList<>(refs.values()));
    }

    static Connection connect(Config c) throws SQLException {
        return Dialect.connect(c.string("url"), c.string("username"), c.string("password", ""));
    }

    /** Null when the table does not exist. */
    static Table read(Connection conn, Dialect d, String schemaDotTable) throws SQLException {
        int dot = schemaDotTable.indexOf('.');
        String schema = dot < 0 ? d.defaultSchema(conn) : schemaDotTable.substring(0, dot);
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
