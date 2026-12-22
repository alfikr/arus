package dev.arus.testkit;

import static dev.arus.testkit.ReplicationE2ETest.JAR;
import static dev.arus.testkit.ReplicationE2ETest.arus;
import static dev.arus.testkit.ReplicationE2ETest.compare;
import static dev.arus.testkit.ReplicationE2ETest.pg;
import static dev.arus.testkit.ReplicationE2ETest.rows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Constraints of the target beyond its primary key: a UNIQUE column, and a foreign key between two replicated tables.
 *
 * The JDBC sink upserts row by row: changes of one checkpoint and one sink subtask go in one transaction, in no
 * particular order across rows, and changes of rows that hash to different subtasks go in different transactions.
 * A source transaction that is consistent as a whole can therefore pass through states the target's constraints
 * refuse (two rows swapping a unique value; a child row before its parent). A refused commit fails the job over,
 * and the restored job commits the same changes again. These tests show whether the replication still converges.
 *
 * Result (roadmap, M1.5 finding 8): a unique swap, a unique value moved across subtasks, and parent and child rows
 * across subtasks are refused every time; the job fails over five times with the same changes and ends. Validate now
 * names such constraints: a foreign key between replicated tables with more than one sink subtask is an error, so
 * that pipeline does not start; the unique cases are warnings and still stop the pipeline, so they run with
 * {@code -De2e.knownDefects=true}. A unique constraint {@code DEFERRABLE INITIALLY DEFERRED} with one sink subtask
 * converges.
 *
 * Uses its own databases {@code tc_src} and {@code tc_dst}.
 */
class TargetConstraintsE2ETest {
    static Path work;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        work = Files.createTempDirectory("arus-tc");
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_tc%'");
            st.execute("DROP DATABASE IF EXISTS tc_src WITH (FORCE)");
            st.execute("DROP DATABASE IF EXISTS tc_dst WITH (FORCE)");
            st.execute("CREATE DATABASE tc_src");
            st.execute("CREATE DATABASE tc_dst");
        }
    }

    @AfterAll
    static void dropSlots() throws Exception {
        if (work == null) return;
        sql("arus", "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                + "WHERE slot_name LIKE 'arus_tc%' AND NOT active");
    }

    static void sql(String db, String... statements) throws SQLException {
        try (Connection c = pg(db); Statement st = c.createStatement()) {
            for (String s : statements) st.execute(s);
        }
    }

    /** Statements in one transaction. */
    static void tx(String db, String... statements) throws SQLException {
        try (Connection c = pg(db); Statement st = c.createStatement()) {
            c.setAutoCommit(false);
            for (String s : statements) st.execute(s);
            c.commit();
        }
    }

    static Path pipeline(String name, String tables, String slot, int sinkParallelism, String mapping) throws IOException {
        return pipeline(name, tables, slot, sinkParallelism, "jdbc:postgresql://127.0.0.1:55510/tc_dst", mapping);
    }

    static Path pipeline(String name, String tables, String slot, int sinkParallelism, String url, String mapping)
            throws IOException {
        return pipeline(name, tables, slot, sinkParallelism, url, mapping, "2s", "");
    }

    /** {@code sinkExtra}: more lines of the sink, each starting with two spaces and ending with a newline. */
    static Path pipeline(String name, String tables, String slot, int sinkParallelism, String url, String mapping,
                         String interval, String sinkExtra) throws IOException {
        String yaml = """
                pipeline: %s@1
                runtime: { parallelism: 1, checkpoint_interval: %s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: tc_src
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [%s]
                  snapshot: { mode: initial }
                  slot: { name: %s }
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  parallelism: %d
                  url: %s
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  table_mapping: { %s }
                """.formatted(name, interval, tables, slot, sinkParallelism, url, mapping) + sinkExtra;
        Path f = work.resolve(name + ".yaml");
        Files.writeString(f, yaml);
        return f;
    }

    /** Waits until every query gives the same rows in source and target; the differences if it does not. */
    static List<String> converge(Process p, Duration timeout, String... queries) throws Exception {
        long end = System.nanoTime() + timeout.toNanos();
        List<String> diff = List.of("not compared");
        while (System.nanoTime() < end) {
            diff = new java.util.ArrayList<>();
            for (String q : queries) {
                try (Connection s = pg("tc_src"); Connection d = pg("tc_dst")) {
                    diff.addAll(compare(q, rows(s, q), rows(d, q)));
                }
            }
            if (diff.isEmpty()) return diff;
            if (!p.isAlive()) break;
            Thread.sleep(1000);
        }
        return diff;
    }

    /** What the job did meanwhile: alive or its exit code, and the sink's refusals as the log names them. */
    static String outcome(Process p, Path log) throws IOException {
        String text = Files.exists(log) ? Files.readString(log) : "";
        StringBuilder b = new StringBuilder(p.isAlive() ? "job running" : "job ended with exit code " + p.exitValue());
        for (String reason : List.of("unique_violation", "foreign_key_violation"))
            b.append(", ").append(reason).append(" x").append(text.split(reason, -1).length - 1);
        b.append(", restarts x").append(text.split("to RESTARTING", -1).length - 1);
        List<String> lines = text.lines().filter(l -> l.contains("failed") || l.contains("violation")).toList();
        b.append("\n--- ").append(log.getFileName()).append(" (failures, last 10)\n")
                .append(String.join("\n", lines.subList(Math.max(0, lines.size() - 10), lines.size())));
        return b.toString();
    }

    static void check(Process p, Path log, String what, String... queries) throws Exception {
        List<String> diff = converge(p, Duration.ofSeconds(90), queries);
        assertTrue(diff.isEmpty() && p.isAlive(), what + ": " + diff + "\n" + outcome(p, log));
    }

    static final String USERS = "SELECT id, email FROM public.users ORDER BY id";

    // ------------------------------------------------------------------ UNIQUE

    /** Two rows swap their unique values in one source transaction; one sink subtask, so one target transaction. */
    @Test
    void uniqueValuesSwappedInOneTransaction() throws Exception {
        uniqueScenario("swap", 1);
    }

    /** A row frees a unique value and another row takes it, in one source transaction, across two sink subtasks. */
    @Test
    void uniqueValueMovedAcrossSubtasks() throws Exception {
        uniqueScenario("move", 2);
    }

    static void knownDefect() {
        assumeTrue(Boolean.getBoolean("e2e.knownDefects"), "known defect (roadmap M1.5 no. 8); run with -De2e.knownDefects=true");
    }

    private void uniqueScenario(String kind, int sinkParallelism) throws Exception {
        knownDefect();
        String table = "users_" + kind;
        sql("tc_src", "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, email text NOT NULL)",
                "INSERT INTO " + table + " SELECT g, 'u' || g FROM generate_series(1, 100) g");
        sql("tc_dst", "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, email text NOT NULL UNIQUE)");
        String query = USERS.replace("users", table);
        Path f = pipeline("tc-" + kind, "public." + table, "arus_tc_" + kind, sinkParallelism,
                "public." + table + ": public." + table);
        Path log = work.resolve("tc-" + kind + ".log");
        Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-" + kind).toString());
        try {
            check(p, log, "snapshot", query);
            if (kind.equals("swap")) {
                tx("tc_src", "UPDATE " + table + " SET email = CASE id WHEN 1 THEN 'u2' ELSE 'u1' END WHERE id IN (1, 2)");
            } else {
                // each transaction: row a moves to a fresh value, row b takes a's old value; 20 times over different keys
                for (int i = 0; i < 20; i++) {
                    int a = 3 + 2 * i, b = a + 1;
                    tx("tc_src", "UPDATE " + table + " SET email = 'fresh" + a + "' WHERE id = " + a,
                            "UPDATE " + table + " SET email = 'u" + a + "' WHERE id = " + b);
                }
            }
            sql("tc_src", "INSERT INTO " + table + " VALUES (1000, 'marker')");
            check(p, log, kind + " of unique values", query);
        } finally {
            p.destroyForcibly().waitFor();
        }
    }

    // ------------------------------------------------------------------ write_mode: ordered

    static final String ORDERED = "  write_mode: ordered\n";

    /**
     * write_mode ordered: the source enforces the same unique constraint, and its transactions swap values through a
     * temporary one and move values between rows. Applied in source order, every statement is valid in the target too.
     */
    @Test
    void orderedModeAppliesUniqueSwapsAndMoves() throws Exception {
        String table = "users_ordered";
        for (String db : List.of("tc_src", "tc_dst"))
            sql(db, "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, email text NOT NULL UNIQUE)");
        sql("tc_src", "INSERT INTO " + table + " SELECT g, 'u' || g FROM generate_series(1, 100) g");
        String query = USERS.replace("users", table);
        Path f = pipeline("tc-ordered", "public." + table, "arus_tc_ordered", 1, "jdbc:postgresql://127.0.0.1:55510/tc_dst",
                "public." + table + ": public." + table, "2s", ORDERED);
        Path vlog = work.resolve("tc-ordered-validate.log");
        assertEquals(0, arus(vlog, "validate", f.toString()).waitFor(), Files.readString(vlog));
        assertTrue(Files.readString(vlog).contains("write_mode ordered applies changes in source order"), Files.readString(vlog));
        Path log = work.resolve("tc-ordered.log");
        Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-ordered").toString());
        try {
            check(p, log, "snapshot", query);
            tx("tc_src", "UPDATE " + table + " SET email = 'tmp' WHERE id = 1",
                    "UPDATE " + table + " SET email = 'u1' WHERE id = 2",
                    "UPDATE " + table + " SET email = 'u2' WHERE id = 1");
            for (int i = 0; i < 20; i++) {
                int a = 3 + 2 * i, b = a + 1;
                tx("tc_src", "UPDATE " + table + " SET email = 'fresh" + a + "' WHERE id = " + a,
                        "UPDATE " + table + " SET email = 'u" + a + "' WHERE id = " + b);
            }
            sql("tc_src", "INSERT INTO " + table + " VALUES (1000, 'marker')");
            check(p, log, "swap and moves of unique values in source order", query);
        } finally {
            p.destroyForcibly().waitFor();
        }
        try (Connection c = pg("tc_dst"); Statement st = c.createStatement();
             var rs = st.executeQuery("SELECT count(*) FROM arus_commits")) {
            assertTrue(rs.next() && rs.getLong(1) > 0, "applied checkpoints are recorded in arus_commits");
        }
    }

    /**
     * A committable committed again after a restore is skipped, not replayed. Replaying "insert a = x, a becomes z,
     * insert b = x" onto its own result would insert a = x while b holds x. The checkpoint interval is long, so the job
     * is killed after the commit and before the next checkpoint, and the restored job commits the same committable.
     */
    @Test
    void orderedModeSkipsACommittableAppliedBeforeTheRestore() throws Exception {
        String table = "users_replay";
        for (String db : List.of("tc_src", "tc_dst"))
            sql(db, "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, email text NOT NULL UNIQUE)");
        sql("tc_src", "INSERT INTO " + table + " SELECT g, 'u' || g FROM generate_series(1, 10) g");
        String query = USERS.replace("users", table);
        Path f = pipeline("tc-replay", "public." + table, "arus_tc_replay", 1, "jdbc:postgresql://127.0.0.1:55510/tc_dst",
                "public." + table + ": public." + table, "30s", ORDERED);
        Path chk = work.resolve("chk-replay"), log = work.resolve("tc-replay.log");
        Process p = arus(log, "run", f.toString(), "--checkpoints", chk.toString());
        try {
            check(p, log, "snapshot", query);
            tx("tc_src", "INSERT INTO " + table + " VALUES (2001, 'x')",
                    "UPDATE " + table + " SET email = 'z' WHERE id = 2001",
                    "INSERT INTO " + table + " VALUES (2002, 'x')");
            long end = System.nanoTime() + Duration.ofSeconds(90).toNanos();
            while (System.nanoTime() < end) {
                try (Connection s = pg("tc_src"); Connection d = pg("tc_dst")) {
                    if (compare(query, rows(s, query), rows(d, query)).isEmpty()) break;
                }
                Thread.sleep(100);
            }
        } finally {
            p.destroyForcibly().waitFor();
        }
        Path log2 = work.resolve("tc-replay-restored.log");
        Process q = arus(log2, "run", f.toString(), "--checkpoints", chk.toString(), "--restore", "latest");
        try {
            sql("tc_src", "INSERT INTO " + table + " VALUES (3000, 'marker')");
            check(q, log2, "after the restore", query);
            String text = Files.readString(log2);
            assertTrue(text.contains("was applied before the restore; skipped"), outcome(q, log2));
            assertFalse(text.contains("unique_violation"), outcome(q, log2));
        } finally {
            q.destroyForcibly().waitFor();
        }
    }

    /** write_mode ordered with more than one sink subtask is refused. */
    @Test
    void orderedModeNeedsOneSinkSubtask() throws Exception {
        sql("tc_src", "CREATE TABLE public.o_two (id bigint PRIMARY KEY)");
        sql("tc_dst", "CREATE TABLE public.o_two (id bigint PRIMARY KEY)");
        Path f = pipeline("tc-o2", "public.o_two", "arus_tc_o2", 2, "jdbc:postgresql://127.0.0.1:55510/tc_dst",
                "public.o_two: public.o_two", "2s", ORDERED);
        Path vlog = work.resolve("tc-o2.log");
        assertEquals(1, arus(vlog, "validate", f.toString()).waitFor());
        assertTrue(Files.readString(vlog).contains("ordered needs sink parallelism 1, it is 2"), Files.readString(vlog));
    }

    // ------------------------------------------------------------------ TRUNCATE

    /** on_truncate: fail (the default): a truncate at the source stops the pipeline with TRUNCATED, exit code 5. */
    @Test
    void truncateStopsThePipelineByDefault() throws Exception {
        String table = "tr_fail";
        for (String db : List.of("tc_src", "tc_dst")) sql(db, "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, v text)");
        sql("tc_src", "INSERT INTO " + table + " SELECT g, 'v' || g FROM generate_series(1, 50) g");
        String query = "SELECT id, v FROM public." + table + " ORDER BY id";
        Path f = pipeline("tc-trf", "public." + table, "arus_tc_trf", 2, "public." + table + ": public." + table);
        Path log = work.resolve("tc-trf.log");
        Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-trf").toString());
        try {
            check(p, log, "snapshot", query);
            sql("tc_src", "TRUNCATE " + table);
            assertTrue(p.waitFor(90, java.util.concurrent.TimeUnit.SECONDS), outcome(p, log));
            String out = Files.readString(log);
            assertEquals(5, p.exitValue(), out);
            assertTrue(out.contains("TRUNCATED public." + table), out);
        } finally {
            p.destroyForcibly().waitFor();
        }
    }

    /**
     * on_truncate: delete, one sink subtask: rows before the truncate are removed, rows after it stay, also when the
     * truncate and new rows are in one source transaction and in one checkpoint. In both write modes.
     */
    @Test
    void truncateDeletesTheTargetsRows() throws Exception {
        for (String mode : List.of("upsert", "ordered")) {
            String table = "tr_" + mode;
            for (String db : List.of("tc_src", "tc_dst")) sql(db, "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, v text)");
            sql("tc_src", "INSERT INTO " + table + " SELECT g, 'v' || g FROM generate_series(1, 50) g");
            String query = "SELECT id, v FROM public." + table + " ORDER BY id";
            Path f = pipeline("tc-tr-" + mode, "public." + table, "arus_tc_tr_" + mode, 1, "jdbc:postgresql://127.0.0.1:55510/tc_dst",
                    "public." + table + ": public." + table, "2s", "  on_truncate: delete\n  write_mode: " + mode + "\n");
            Path log = work.resolve("tc-tr-" + mode + ".log");
            Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-tr-" + mode).toString());
            try {
                check(p, log, mode + ": snapshot", query);
                sql("tc_src", "UPDATE " + table + " SET v = 'changed' WHERE id <= 10");
                tx("tc_src", "UPDATE " + table + " SET v = 'again' WHERE id <= 5", "TRUNCATE " + table,
                        "INSERT INTO " + table + " VALUES (3, 'after'), (100, 'after')");
                sql("tc_src", "INSERT INTO " + table + " VALUES (101, 'later')");
                check(p, log, mode + ": truncate and rows after it", query);
                try (Connection c = pg("tc_dst"); Statement st = c.createStatement();
                     var rs = st.executeQuery("SELECT count(*) FROM " + table)) {
                    assertTrue(rs.next() && rs.getLong(1) == 3, mode + ": three rows after the truncate");
                }
            } finally {
                p.destroyForcibly().waitFor();
            }
        }
    }

    /** on_truncate: delete with more than one sink subtask is refused. */
    @Test
    void truncateDeleteNeedsOneSinkSubtask() throws Exception {
        sql("tc_src", "CREATE TABLE public.tr_two (id bigint PRIMARY KEY)");
        sql("tc_dst", "CREATE TABLE public.tr_two (id bigint PRIMARY KEY)");
        Path f = pipeline("tc-tr2", "public.tr_two", "arus_tc_tr2", 2, "jdbc:postgresql://127.0.0.1:55510/tc_dst",
                "public.tr_two: public.tr_two", "2s", "  on_truncate: delete\n");
        Path vlog = work.resolve("tc-tr2.log");
        assertEquals(1, arus(vlog, "validate", f.toString()).waitFor());
        assertTrue(Files.readString(vlog).contains("on_truncate: delete needs sink parallelism 1, it is 2")
                || Files.readString(vlog).contains("delete needs sink parallelism 1, it is 2"), Files.readString(vlog));
    }

    // ------------------------------------------------------------------ FOREIGN KEY

    static final String ACCOUNTS = "SELECT id, name FROM public.%s ORDER BY id";
    static final String LEDGER = "SELECT account || '/' || n, amount FROM public.%s ORDER BY account, n";

    /** Parent and child rows inserted and deleted together, one sink subtask. */
    @Test
    void foreignKeyOneSubtask() throws Exception {
        foreignKeyScenario("fk1", 1, false);
    }

    /**
     * Parent and child tables with a foreign key in the target and two sink subtasks: refused before the job starts.
     * Before validate checked it, the snapshot already failed on every attempt and the job ended with an empty target.
     */
    @Test
    void foreignKeyAcrossSubtasksIsRefused() throws Exception {
        String acc = "acc_fk2", led = "led_fk2";
        for (String db : List.of("tc_src", "tc_dst"))
            sql(db, "CREATE TABLE public." + acc + " (id bigint PRIMARY KEY, name text NOT NULL)",
                    "CREATE TABLE public." + led + " (account bigint NOT NULL REFERENCES public." + acc + " (id), "
                            + "n int NOT NULL, amount int NOT NULL, PRIMARY KEY (account, n))");
        Path f = pipeline("tc-fk2", "public." + acc + ", public." + led, "arus_tc_fk2", 2,
                "public." + acc + ": public." + acc + ", public." + led + ": public." + led);
        Path log = work.resolve("tc-fk2.log");
        Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-fk2").toString());
        assertTrue(p.waitFor(120, java.util.concurrent.TimeUnit.SECONDS));
        String out = Files.readString(log);
        assertEquals(1, p.exitValue(), out);
        assertTrue(out.contains("foreign key led_fk2_account_fkey [account] of public.led_fk2 to public.acc_fk2: both "
                + "tables are replicated, and with sink parallelism 2"), out);
    }

    /** The advice of validate for a unique constraint: DEFERRABLE INITIALLY DEFERRED and one sink subtask. */
    @Test
    void deferredUniqueSwapInOneSubtaskConverges() throws Exception {
        String table = "users_deferred";
        sql("tc_src", "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, email text NOT NULL)",
                "INSERT INTO " + table + " SELECT g, 'u' || g FROM generate_series(1, 100) g");
        sql("tc_dst", "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, email text NOT NULL, "
                + "CONSTRAINT users_deferred_email UNIQUE (email) DEFERRABLE INITIALLY DEFERRED)");
        String query = USERS.replace("users", table);
        Path f = pipeline("tc-deferred", "public." + table, "arus_tc_deferred", 1, "public." + table + ": public." + table);
        Path log = work.resolve("tc-deferred.log");
        Process v = arus(work.resolve("tc-deferred-validate.log"), "validate", f.toString());
        String vo = Files.readString(work.resolve("tc-deferred-validate.log"));
        assertEquals(0, v.waitFor(), vo);
        assertFalse(vo.contains("users_deferred_email"), "deferred and one subtask needs no warning:\n" + vo);
        Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-deferred").toString());
        try {
            check(p, log, "snapshot", query);
            tx("tc_src", "UPDATE " + table + " SET email = CASE id WHEN 1 THEN 'u2' ELSE 'u1' END WHERE id IN (1, 2)");
            for (int i = 0; i < 20; i++) {
                int a = 3 + 2 * i, b = a + 1;
                tx("tc_src", "UPDATE " + table + " SET email = 'fresh" + a + "' WHERE id = " + a,
                        "UPDATE " + table + " SET email = 'u" + a + "' WHERE id = " + b);
            }
            sql("tc_src", "INSERT INTO " + table + " VALUES (1000, 'marker')");
            check(p, log, "swap and moves of deferred unique values", query);
        } finally {
            p.destroyForcibly().waitFor();
        }
    }

    /**
     * foreign_keys: ignore: the sink's session does not check foreign keys, so parent and child rows across two sink
     * subtasks converge, snapshot included. The test user is a superuser, which session_replication_role needs.
     */
    @Test
    void foreignKeysIgnoredAcrossSubtasksConverge() throws Exception {
        String acc = "acc_fki", led = "led_fki";
        for (String db : List.of("tc_src", "tc_dst"))
            sql(db, "CREATE TABLE public." + acc + " (id bigint PRIMARY KEY, name text NOT NULL)",
                    "CREATE TABLE public." + led + " (account bigint NOT NULL REFERENCES public." + acc + " (id), "
                            + "n int NOT NULL, amount int NOT NULL, PRIMARY KEY (account, n))");
        sql("tc_src", "INSERT INTO " + acc + " SELECT g, 'acc-' || g FROM generate_series(1, 300) g",
                "INSERT INTO " + led + " SELECT a, n, a * n FROM generate_series(1, 300) a, generate_series(1, 3) n");
        String[] queries = {ACCOUNTS.formatted(acc), LEDGER.formatted(led)};
        Path f = pipeline("tc-fki", "public." + led + ", public." + acc, "arus_tc_fki", 2,
                "jdbc:postgresql://127.0.0.1:55510/tc_dst",
                "public." + acc + ": public." + acc + ", public." + led + ": public." + led, "2s", "  foreign_keys: ignore\n");
        Path vlog = work.resolve("tc-fki-validate.log");
        assertEquals(0, arus(vlog, "validate", f.toString()).waitFor(), Files.readString(vlog));
        String vo = Files.readString(vlog);
        assertFalse(vo.contains("led_fki_account_fkey"), vo);
        assertTrue(vo.contains("session_replication_role replica"), vo);
        Path log = work.resolve("tc-fki.log");
        Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-fki").toString());
        try {
            check(p, log, "snapshot of parent and child tables", queries);
            for (int i = 0; i < 30; i++) {
                int id = 1000 + i;
                tx("tc_src", "INSERT INTO " + acc + " VALUES (" + id + ", 'new-" + id + "')",
                        "INSERT INTO " + led + " VALUES (" + id + ", 1, 1), (" + id + ", 2, 2)");
                int old = 1 + i;
                tx("tc_src", "DELETE FROM " + led + " WHERE account = " + old, "DELETE FROM " + acc + " WHERE id = " + old);
            }
            check(p, log, "parents and children across subtasks", queries);
            assertFalse(Files.readString(log).contains("foreign_key_violation"), outcome(p, log));
        } finally {
            p.destroyForcibly().waitFor();
        }
    }

    /** Parent and child, one subtask, the child table listed first: whether the snapshot order matters. */
    @Test
    void foreignKeyOneSubtaskChildListedFirst() throws Exception {
        foreignKeyScenario("fk1c", 1, true);
    }

    // ------------------------------------------------------------------ validate and probe

    /** Validate and probe name unique and foreign key constraints, on PostgreSQL and MySQL. */
    @Test
    void validateAndProbeNameTheConstraints() throws Exception {
        sql("tc_src", "CREATE TABLE public.v_acc (id bigint PRIMARY KEY, email text NOT NULL)",
                "CREATE TABLE public.v_led (account bigint NOT NULL REFERENCES public.v_acc (id), n int NOT NULL, "
                        + "PRIMARY KEY (account, n))");
        sql("tc_dst", "CREATE TABLE public.v_cur (code text PRIMARY KEY)",
                "CREATE TABLE public.v_acc (id bigint PRIMARY KEY, email text NOT NULL UNIQUE)",
                "CREATE TABLE public.v_led (account bigint NOT NULL REFERENCES public.v_acc (id), n int NOT NULL, "
                        + "cur text REFERENCES public.v_cur (code), PRIMARY KEY (account, n))",
                "CREATE TABLE public.v_audit (id bigint PRIMARY KEY, acc bigint REFERENCES public.v_acc (id))");
        String mapping = "public.v_acc: public.v_acc, public.v_led: public.v_led";

        Path one = pipeline("tc-v1", "public.v_acc, public.v_led", "arus_tc_v1", 1, mapping);
        Process v = arus(work.resolve("tc-v1.log"), "validate", one.toString());
        String out = Files.readString(work.resolve("tc-v1.log"));
        assertEquals(0, v.waitFor(), out);
        out = Files.readString(work.resolve("tc-v1.log"));
        for (String m : List.of("unique v_acc_email_key [email] on public.v_acc: it is checked row by row",
                "foreign key v_led_account_fkey [account] of public.v_led to public.v_acc: both tables are replicated; the snapshot",
                "foreign key v_led_cur_fkey [cur] of public.v_led to public.v_cur: public.v_cur is not written by this pipeline",
                "foreign key v_audit_acc_fkey of public.v_audit refers to public.v_acc"))
            assertTrue(out.contains(m), m + " in\n" + out);

        Path two = pipeline("tc-v2", "public.v_acc, public.v_led", "arus_tc_v2", 2, mapping);
        v = arus(work.resolve("tc-v2.log"), "validate", two.toString());
        assertEquals(1, v.waitFor());
        out = Files.readString(work.resolve("tc-v2.log"));
        assertTrue(out.contains("of public.v_led to public.v_acc: both tables are replicated, and with sink parallelism 2"), out);

        Process pr = arus(work.resolve("tc-v1-probe.log"), "probe", one.toString());
        assertTrue(pr.waitFor(120, java.util.concurrent.TimeUnit.SECONDS));
        String probe = Files.readString(work.resolve("tc-v1-probe.log"));
        assertTrue(probe.contains("WARN  sink table public.v_acc constraints: unique v_acc_email_key [email]"), probe);
        assertTrue(probe.contains("WARN  sink table public.v_led constraints: foreign key v_led_account_fkey"), probe);

        // MySQL: the same constraints, read from its catalog
        try (Connection c = ReplicationE2ETest.my(); Statement st = c.createStatement()) {
            st.execute("DROP TABLE IF EXISTS v_led");
            st.execute("DROP TABLE IF EXISTS v_acc");
            st.execute("CREATE TABLE v_acc (id bigint PRIMARY KEY, email varchar(200) NOT NULL UNIQUE)");
            st.execute("CREATE TABLE v_led (account bigint NOT NULL, n int NOT NULL, PRIMARY KEY (account, n), "
                    + "CONSTRAINT v_led_acc FOREIGN KEY (account) REFERENCES v_acc (id))");
        }
        Path my = pipeline("tc-vmy", "public.v_acc, public.v_led", "arus_tc_vmy", 2, ReplicationE2ETest.MY,
                "public.v_acc: replica.v_acc, public.v_led: replica.v_led");
        v = arus(work.resolve("tc-vmy.log"), "validate", my.toString());
        assertEquals(1, v.waitFor());
        out = Files.readString(work.resolve("tc-vmy.log"));
        assertTrue(out.contains("unique email [email] on replica.v_acc: it is checked row by row") && out.contains("drop it on the replica"), out);
        assertTrue(out.contains("foreign key v_led_acc [account] of replica.v_led to replica.v_acc: both tables are replicated, "
                + "and with sink parallelism 2"), out);
    }

    private void foreignKeyScenario(String name, int sinkParallelism, boolean childFirst) throws Exception {
        String acc = "acc_" + name, led = "led_" + name;
        for (String db : List.of("tc_src", "tc_dst"))
            sql(db, "CREATE TABLE public." + acc + " (id bigint PRIMARY KEY, name text NOT NULL)",
                    "CREATE TABLE public." + led + " (account bigint NOT NULL REFERENCES public." + acc + " (id), "
                            + "n int NOT NULL, amount int NOT NULL, PRIMARY KEY (account, n))");
        sql("tc_src", "INSERT INTO " + acc + " SELECT g, 'acc-' || g FROM generate_series(1, 300) g",
                "INSERT INTO " + led + " SELECT a, n, a * n FROM generate_series(1, 300) a, generate_series(1, 3) n");
        String[] queries = {ACCOUNTS.formatted(acc), LEDGER.formatted(led)};
        Path f = pipeline("tc-" + name, childFirst ? "public." + led + ", public." + acc : "public." + acc + ", public." + led,
                "arus_tc_" + name, sinkParallelism,
                "public." + acc + ": public." + acc + ", public." + led + ": public." + led);
        Path log = work.resolve("tc-" + name + ".log");
        Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-" + name).toString());
        try {
            check(p, log, "snapshot of parent and child tables", queries);
            for (int i = 0; i < 30; i++) {
                int id = 1000 + i;
                tx("tc_src", "INSERT INTO " + acc + " VALUES (" + id + ", 'new-" + id + "')",
                        "INSERT INTO " + led + " VALUES (" + id + ", 1, 1), (" + id + ", 2, 2)");
                int old = 1 + i;
                tx("tc_src", "DELETE FROM " + led + " WHERE account = " + old, "DELETE FROM " + acc + " WHERE id = " + old);
            }
            check(p, log, "parents and children inserted and deleted together", queries);
        } finally {
            p.destroyForcibly().waitFor();
        }
    }
}
