package dev.arus.testkit.plugins;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * The databases of docker-compose.yml for the conformance tests of the bundled plugins. The tests connect as a role
 * of their own whose password is distinctive, so the kit's check that no secret reaches a log or a metric means
 * something; the kit's admin user {@code arus} only creates that role and the databases.
 */
final class Db {
    private Db() {}

    static final String PG = "jdbc:postgresql://127.0.0.1:55510/";
    static final String MY = "jdbc:mysql://127.0.0.1:55511/";
    static final String ROLE = "arus_conformance";
    /** Long and unlike anything else in a log. */
    static final String PASSWORD = "Conf-7f3a9c-Secret";
    static final String PASSWORD_ENV = "ARUS_CONFORMANCE_PASSWORD";

    static Connection pgAdmin(String db) throws SQLException { return DriverManager.getConnection(PG + db, "arus", "arus"); }

    static Connection pg(String db) throws SQLException { return DriverManager.getConnection(PG + db, ROLE, PASSWORD); }

    static Connection myRoot() throws SQLException { return DriverManager.getConnection(MY + "replica", "root", "arus"); }

    static Connection my() throws SQLException { return DriverManager.getConnection(MY + "replica", ROLE, PASSWORD); }

    static void exec(Connection c, String... statements) throws SQLException {
        try (c; Statement st = c.createStatement()) {
            for (String s : statements) st.execute(s);
        }
    }

    /** A fresh database owned by the conformance role, which has REPLICATION; slots of the role are dropped first. */
    static void freshPgDatabase(String db, String slotPrefix) throws SQLException {
        exec(pgAdmin("arus"),
                "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '" + ROLE + "') THEN "
                        + "CREATE ROLE " + ROLE + " LOGIN REPLICATION PASSWORD '" + PASSWORD + "'; END IF; END $$",
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE '" + slotPrefix
                        + "%' AND NOT active",
                "DROP DATABASE IF EXISTS " + db + " WITH (FORCE)",
                "CREATE DATABASE " + db + " OWNER " + ROLE);
    }

    static void dropPgSlots(String slotPrefix) throws SQLException {
        exec(pgAdmin("arus"), "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE '"
                + slotPrefix + "%' AND NOT active");
    }

    /** A value as the conformance kit compares it: numbers plain, temporals ISO-8601, timestamptz as an instant. */
    static String text(Object v) {
        if (v == null) return null;
        if (v instanceof BigDecimal d) return d.toPlainString();
        if (v instanceof OffsetDateTime t) return t.toInstant().toString();
        if (v instanceof java.sql.Date d) return d.toLocalDate().toString();
        if (v instanceof LocalDate d) return d.toString();
        return v.toString();
    }

    static Object value(ResultSet rs, int i, ResultSetMetaData md) throws SQLException {
        return switch (md.getColumnTypeName(i)) {
            case "timestamptz" -> rs.getObject(i, OffsetDateTime.class);
            case "date" -> rs.getObject(i, LocalDate.class);
            default -> rs.getObject(i);
        };
    }

    /** Rows of a query whose first {@code keyColumns} columns are the key: key values → column → value as text. */
    static Map<List<String>, Map<String, String>> rows(Connection c, String query, int keyColumns) throws SQLException {
        Map<List<String>, Map<String, String>> out = new LinkedHashMap<>();
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(query)) {
            ResultSetMetaData md = rs.getMetaData();
            while (rs.next()) {
                List<String> key = new ArrayList<>();
                Map<String, String> row = new LinkedHashMap<>();
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    String v = text(value(rs, i, md));
                    if (i <= keyColumns) key.add(v);
                    row.put(md.getColumnName(i), v);
                }
                out.put(key, row);
            }
        }
        return out;
    }

    /** The plugin JAR of a bundled connector, as {@code mvn install} builds it. */
    static Path pluginJar(String module) {
        for (Path d = Path.of("").toAbsolutePath(); d != null; d = d.getParent()) {
            Path t = d.resolve("connectors/" + module + "/target");
            if (Files.isDirectory(t)) {
                try (Stream<Path> s = Files.list(t)) {
                    var jar = s.filter(f -> f.getFileName().toString().endsWith("-plugin.jar")).findFirst();
                    if (jar.isPresent()) return jar.get();
                } catch (java.io.IOException ignored) {
                    // try the parent
                }
            }
        }
        throw new IllegalStateException("no plugin JAR of connectors/" + module + ": run mvn install first");
    }
}
