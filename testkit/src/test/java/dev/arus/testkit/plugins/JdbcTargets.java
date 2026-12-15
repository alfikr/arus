package dev.arus.testkit.plugins;

import dev.arus.testkit.conformance.SinkFixture;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Targets of {@code arus.jdbc} for the sink conformance tests: a PostgreSQL and a MySQL table for gen.items. */
final class JdbcTargets {
    private JdbcTargets() {}

    abstract static class Target implements SinkFixture {
        static final String COLUMNS = "id, v, s, amount, note";

        @Override public Path pluginJar() { return Db.pluginJar("jdbc"); }

        @Override public Map<String, String> env() { return Map.of(Db.PASSWORD_ENV, Db.PASSWORD); }

        abstract String url();

        abstract String table();

        abstract Connection connect() throws SQLException;

        String node(String table) {
            return """
                    type: jdbc
                    connector: arus.jdbc@0.1.0
                    url: %s
                    username: %s
                    password: ${env:%s}
                    on_delete: delete
                    batch_size: 200
                    table_mapping: { gen.items: %s }""".formatted(url(), Db.ROLE, Db.PASSWORD_ENV, table);
        }

        @Override public String sink() { return node(table()); }

        @Override
        public Map<Long, Map<String, String>> readTarget() throws Exception {
            Map<Long, Map<String, String>> out = new LinkedHashMap<>();
            try (Connection c = connect()) {
                Db.rows(c, "SELECT " + COLUMNS + " FROM " + table(), 1).forEach((k, row) -> out.put(Long.parseLong(k.get(0)), row));
            }
            return out;
        }

        /** validate reads the target's catalog, so the target exists first. */
        @Override
        public List<Wrong> wrongConfigs() throws RuntimeException {
            try {
                prepareTarget();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            String ok = sink();
            return List.of(
                    new Wrong(ok.replace("on_delete: delete", "on_delete: sometimes"), "must be delete, soft_delete or ignore"),
                    new Wrong(ok.replace("batch_size: 200", "batch_size: 0"), "must be at least 1"),
                    new Wrong(node(table() + "_nope"), "target table " + table() + "_nope does not exist"),
                    new Wrong(ok.replace("username: " + Db.ROLE + "\n", ""), ".username: is required"));
        }
    }

    static final class PostgresTarget extends Target {
        static final String DB = "conf_dst";

        @Override String url() { return Db.PG + DB; }

        @Override String table() { return "public.items"; }

        @Override Connection connect() throws SQLException { return Db.pg(DB); }

        @Override
        public void prepareTarget() throws Exception {
            Db.freshPgDatabase(DB, "arus_conf_dst");
            Db.exec(Db.pg(DB), "CREATE TABLE public.items (id bigint PRIMARY KEY, v bigint, s varchar(40), "
                    + "amount numeric(12,2), note text)");
        }

        /** A table the sink's user may read but not write. */
        @Override
        public Wrong unmetPrerequisite() throws Exception {
            prepareTarget();
            Db.exec(Db.pgAdmin(DB), "CREATE TABLE public.locked (id bigint PRIMARY KEY, v bigint, s varchar(40), "
                    + "amount numeric(12,2), note text)", "GRANT SELECT ON public.locked TO " + Db.ROLE);
            return new Wrong(node("public.locked"), "missing [INSERT, UPDATE, DELETE]");
        }
    }

    static final class MysqlTarget extends Target {
        @Override String url() { return Db.MY + "replica"; }

        @Override String table() { return "replica.conf_items"; }

        @Override Connection connect() throws SQLException { return Db.my(); }

        @Override
        public void prepareTarget() throws Exception {
            Db.exec(Db.myRoot(),
                    "CREATE USER IF NOT EXISTS '" + Db.ROLE + "'@'%' IDENTIFIED BY '" + Db.PASSWORD + "'",
                    "GRANT ALL ON replica.* TO '" + Db.ROLE + "'@'%'",
                    "DROP TABLE IF EXISTS replica.conf_items",
                    "CREATE TABLE replica.conf_items (id bigint PRIMARY KEY, v bigint, s varchar(40), amount decimal(12,2), "
                            + "note longtext) CHARACTER SET utf8mb4");
        }

        /** probe on MySQL checks that the target table exists. */
        @Override
        public Wrong unmetPrerequisite() throws Exception {
            prepareTarget();
            return new Wrong(node("replica.conf_missing"), "does not exist");
        }
    }
}
