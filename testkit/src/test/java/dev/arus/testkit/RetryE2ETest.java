package dev.arus.testkit;

import static dev.arus.testkit.ReplicationE2ETest.JAR;
import static dev.arus.testkit.ReplicationE2ETest.arus;
import static dev.arus.testkit.ReplicationE2ETest.hasCheckpoint;
import static dev.arus.testkit.ReplicationE2ETest.pg;
import static dev.arus.testkit.ReplicationE2ETest.rows;
import static dev.arus.testkit.ReplicationE2ETest.waitFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Failures and what is tried again: the source connection lost again and again (Flink restarts the job, and its
 * restarts start over once it runs long enough), the sink's connection lost (tried again in the committer, no
 * restart), and a change the target refuses (REJECTED, exit code 6; a restore writes it once the target is fixed).
 * Uses its own databases {@code rt_src} and {@code rt_dst}.
 */
class RetryE2ETest {
    static Path work;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        work = Files.createTempDirectory("arus-rt");
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_rt%'");
            st.execute("DROP DATABASE IF EXISTS rt_src WITH (FORCE)");
            st.execute("DROP DATABASE IF EXISTS rt_dst WITH (FORCE)");
            st.execute("CREATE DATABASE rt_src");
            st.execute("CREATE DATABASE rt_dst");
        }
    }

    @AfterAll
    static void dropSlots() throws Exception {
        if (work == null) return;
        sql("arus", "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_rt%' AND NOT active");
    }

    static void sql(String db, String... statements) throws SQLException {
        try (Connection c = pg(db); Statement st = c.createStatement()) {
            for (String s : statements) st.execute(s);
        }
    }

    static long one(String db, String query) throws SQLException {
        try (Connection c = pg(db); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(query)) {
            return rs.next() ? rs.getLong(1) : 0;
        }
    }

    static Path pipeline(String name, String table) throws IOException {
        String yaml = """
                pipeline: %s@1
                runtime: { parallelism: 1, checkpoint_interval: 1s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: rt_src
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [public.%s]
                  snapshot: { mode: initial }
                  slot: { name: arus_rt_%s }
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: jdbc:postgresql://127.0.0.1:55510/rt_dst
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                """.formatted(name, table, table);
        Path f = work.resolve(name + ".yaml");
        Files.writeString(f, yaml);
        return f;
    }

    static void table(String table, String dstColumns) throws SQLException {
        sql("rt_src", "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, v text NOT NULL)");
        sql("rt_dst", "CREATE TABLE public." + table + " (" + dstColumns + ")");
    }

    static String query(String table) { return "SELECT id, v FROM public." + table + " ORDER BY id"; }

    static boolean same(String table) throws SQLException {
        try (Connection s = pg("rt_src"); Connection d = pg("rt_dst")) {
            return rows(s, query(table)).equals(rows(d, query(table)));
        }
    }

    static long events(Path file, String type) throws IOException {
        if (!Files.exists(file)) return 0;
        return Files.readAllLines(file).stream().filter(l -> l.contains("\"" + type + "\"")).count();
    }

    /**
     * The source's replication connection is ended five times, each after the job ran 15 s without failing. With at
     * most two restarts in a row allowed, a count that never starts over (the fixed-delay strategy before) would have
     * ended the job at the third; it keeps running, each restart is reported as an event, and the target converges.
     */
    @Test
    void sourceOutagesFarApartDoNotEndThePipeline() throws Exception {
        String t = "src_out";
        table(t, "id bigint PRIMARY KEY, v text NOT NULL");
        sql("rt_src", "INSERT INTO " + t + " SELECT g, 'v' || g FROM generate_series(1, 100) g");
        Path log = work.resolve(t + ".log"), ev = work.resolve(t + ".events");
        Process p = arus(log, "run", pipeline("rt-src", t).toString(), "--checkpoints", work.resolve("chk-src").toString(),
                "--events", ev.toString(), "--restart-attempts", "2", "--restart-max-backoff", "2",
                "--restart-reset-after", "10");
        try {
            waitFor(() -> same(t), Duration.ofSeconds(120), "snapshot of " + t, log);
            for (int i = 1; i <= 5; i++) {
                String slot = "arus_rt_" + t;
                waitFor(() -> one("arus", "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '" + slot + "' AND active") == 1,
                        Duration.ofSeconds(60), "the slot in use", log);
                Thread.sleep(15_000);
                assertTrue(p.isAlive(), "the pipeline ended before outage " + i + "\n" + Files.readString(log));
                assertEquals(1, one("arus", "SELECT count(pg_terminate_backend(active_pid)) FROM pg_replication_slots "
                        + "WHERE slot_name = '" + slot + "' AND active"));
                sql("rt_src", "INSERT INTO " + t + " VALUES (" + (1000 + i) + ", 'after outage " + i + "')",
                        "UPDATE " + t + " SET v = v || '+' WHERE id = " + i);
                int n = i;
                waitFor(() -> events(ev, "arus.job.restarted") >= n, Duration.ofSeconds(60), "restart " + n + " reported", log);
            }
            waitFor(() -> same(t), Duration.ofSeconds(120), "target of " + t + " after the outages", log);
            assertTrue(p.isAlive(), Files.readString(log));
        } finally {
            p.destroy();
            p.waitFor(30, TimeUnit.SECONDS);
            p.destroyForcibly().waitFor();
        }
    }

    /**
     * The sink's connection is ended five times while changes flow: the committer opens a new one and writes the
     * committable again, so the job never restarts.
     */
    @Test
    void sinkConnectionLossIsTriedAgainWithoutARestart() throws Exception {
        String t = "sink_out";
        table(t, "id bigint PRIMARY KEY, v text NOT NULL");
        sql("rt_src", "INSERT INTO " + t + " SELECT g, 'v' || g FROM generate_series(1, 100) g");
        Path log = work.resolve(t + ".log"), ev = work.resolve(t + ".events");
        Process p = arus(log, "run", pipeline("rt-sink", t).toString(), "--checkpoints", work.resolve("chk-sink").toString(),
                "--events", ev.toString(), "--restart-attempts", "1");
        try {
            waitFor(() -> same(t), Duration.ofSeconds(120), "snapshot of " + t, log);
            for (int i = 1; i <= 5; i++) {
                long ended = one("arus", "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = 'rt_dst' "
                        + "AND pid <> pg_backend_pid()");
                assertTrue(ended >= 1, "no sink connection to end");
                sql("rt_src", "INSERT INTO " + t + " VALUES (" + (1000 + i) + ", 'after outage " + i + "')");
                int n = i;
                waitFor(() -> Files.readString(log).split("trying again", -1).length - 1 >= n,
                        Duration.ofSeconds(60), "try " + n + " in the committer", log);
                waitFor(() -> same(t), Duration.ofSeconds(60), "target after outage " + i, log);
            }
            assertTrue(p.isAlive(), Files.readString(log));
            assertEquals(0, events(ev, "arus.job.restarted"), Files.readString(log));
        } finally {
            p.destroy();
            p.waitFor(30, TimeUnit.SECONDS);
            p.destroyForcibly().waitFor();
        }
    }

    /**
     * A change that a CHECK constraint only the target has refuses: after six tries (31 s) the pipeline stops with
     * REJECTED (exit code 6) instead of restarting; the message names the constraint, not the value. Once the
     * constraint is dropped, {@code run --restore latest} writes the change from the checkpoint.
     */
    @Test
    void refusedChangeStopsWithRejectedAndARestoreWritesIt() throws Exception {
        String t = "refused";
        table(t, "id bigint PRIMARY KEY, v text NOT NULL CONSTRAINT short_v CHECK (length(v) < 10)");
        sql("rt_src", "INSERT INTO " + t + " SELECT g, 'v' || g FROM generate_series(1, 100) g");
        Path log = work.resolve(t + ".log");
        Path chk = work.resolve("chk-refused");
        Path f = pipeline("rt-ref", t);
        Process p = arus(log, "run", f.toString(), "--checkpoints", chk.toString());
        try {
            waitFor(() -> same(t), Duration.ofSeconds(120), "snapshot of " + t, log);
            sql("rt_src", "INSERT INTO " + t + " VALUES (101, 'secret-long-value')", "INSERT INTO " + t + " VALUES (102, 'ok')");
            assertTrue(p.waitFor(120, TimeUnit.SECONDS), "the pipeline did not stop\n" + Files.readString(log));
            String out = Files.readString(log);
            assertEquals(6, p.exitValue(), out);
            assertTrue(java.util.regex.Pattern.compile("arus: pipeline stopped: REJECTED: writing \\d+ changes failed: "
                    + "SQLState 23514 \\(check_violation\\), table public\\.refused, constraint short_v \\(6 tries\\)")
                    .matcher(out).find(), out);
            assertFalse(out.contains("secret-long-value"), "the refused value is in the log");
            assertFalse(out.contains("to RESTARTING"), "the job restarted\n" + out);
        } finally {
            p.destroyForcibly().waitFor();
        }
        assertTrue(hasCheckpoint(chk));
        assertEquals(0, one("rt_dst", "SELECT count(*) FROM public." + t + " WHERE id > 100"));

        sql("rt_dst", "ALTER TABLE public." + t + " DROP CONSTRAINT short_v");
        Path log2 = work.resolve(t + "-restored.log");
        Process q = arus(log2, "run", f.toString(), "--checkpoints", chk.toString(), "--restore", "latest");
        try {
            waitFor(() -> same(t), Duration.ofSeconds(120), "target of " + t + " after the restore", log2);
        } finally {
            q.destroy();
            q.waitFor(30, TimeUnit.SECONDS);
            q.destroyForcibly().waitFor();
        }
    }
}
