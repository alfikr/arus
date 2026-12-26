package dev.arus.testkit;

import static dev.arus.testkit.ReplicationE2ETest.JAR;
import static dev.arus.testkit.ReplicationE2ETest.arus;
import static dev.arus.testkit.ReplicationE2ETest.compare;
import static dev.arus.testkit.ReplicationE2ETest.count;
import static dev.arus.testkit.ReplicationE2ETest.pg;
import static dev.arus.testkit.ReplicationE2ETest.rows;
import static dev.arus.testkit.ReplicationE2ETest.waitFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * M1.4, operating a replication (spec §5.6–§5.8): {@code probe}, the slot monitor outside the job, schema changes at
 * the source under {@code fail}, {@code evolve} and {@code ignore}, {@code on_delete}, and the replication metrics as
 * a Prometheus scrape sees them. Uses its own databases {@code ops_src} and {@code ops_dst}.
 */
class OperationsE2ETest {
    static Path work;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        work = Files.createTempDirectory("arus-ops");
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_ops%'");
            st.execute("DROP DATABASE IF EXISTS ops_src WITH (FORCE)");
            st.execute("DROP DATABASE IF EXISTS ops_dst WITH (FORCE)");
            st.execute("CREATE DATABASE ops_src");
            st.execute("CREATE DATABASE ops_dst");
        }
    }

    /** Slots hold WAL in the shared test database; the next run would also find fewer free ones. */
    @AfterAll
    static void dropSlots() throws Exception {
        if (work == null) return;
        sql("arus", "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                + "WHERE slot_name LIKE 'arus_ops%' AND NOT active");
    }

    static Path pipeline(String name, String table, String slot, String sourceExtra, String nodes, String sinkExtra)
            throws IOException {
        String yaml = """
                pipeline: %s@1
                runtime: { parallelism: 1, checkpoint_interval: 2s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: ops_src
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [%s]
                  snapshot: { mode: initial }
                  slot: { name: %s }
                %s
                %s
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: jdbc:postgresql://127.0.0.1:55510/ops_dst
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                %s
                """.formatted(name, table, slot, sourceExtra.stripTrailing(), nodes.stripTrailing(), sinkExtra.stripTrailing());
        Path f = work.resolve(name + ".yaml");
        Files.writeString(f, yaml);
        return f;
    }

    static void sql(String db, String... statements) throws SQLException {
        try (Connection c = pg(db); Statement st = c.createStatement()) {
            for (String s : statements) st.execute(s);
        }
    }

    static String run(Path log, String... args) throws Exception {
        Process p = arus(log, args);
        assertTrue(p.waitFor(120, TimeUnit.SECONDS), "arus " + args[0] + " did not end");
        return p.exitValue() + "\n" + Files.readString(log);
    }

    // ------------------------------------------------------------------ probe and slot monitor

    /**
     * A slot made before its publication cannot decode a change committed in between (pgoutput looks the publication
     * up as of each change), and every restart would fail the same way: probe says so before the pipeline starts.
     */
    @Test
    void probeFailsForASlotMadeBeforeItsPublication() throws Exception {
        String slot = "arus_ops_early", pub = "arus_" + slot;
        sql("ops_src", "CREATE TABLE public.early (id bigint PRIMARY KEY, v text)");
        sql("ops_dst", "CREATE TABLE public.early (id bigint PRIMARY KEY, v text)");
        Path f = pipeline("early", "public.early", slot, "", "", "  table_mapping: { public.early: public.early }");
        try {
            sql("ops_src", "SELECT pg_create_logical_replication_slot('" + slot + "', 'pgoutput')",
                    "INSERT INTO early VALUES (1, 'a')", "CREATE PUBLICATION " + pub + " FOR TABLE public.early",
                    "INSERT INTO early VALUES (2, 'b')");
            String probe = run(work.resolve("probe-early.log"), "probe", f.toString());
            assertTrue(probe.startsWith("1\n") && probe.contains("FAIL  source slot_decoding: " + slot + " cannot decode its "
                    + "changes: it was created before publication " + pub + " existed"), probe);
            assertTrue(probe.contains("OK    source slot: " + slot + " exists"), probe);

            // made again after the publication: the same changes decode
            sql("ops_src", "SELECT pg_drop_replication_slot('" + slot + "')",
                    "SELECT pg_create_logical_replication_slot('" + slot + "', 'pgoutput')", "INSERT INTO early VALUES (3, 'c')");
            String ok = run(work.resolve("probe-early-ok.log"), "probe", f.toString());
            assertTrue(ok.startsWith("0\n") && ok.contains("OK    source slot_decoding: " + slot + " decodes with publication "
                    + pub), ok);
        } finally {
            sql("ops_src", "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '" + slot + "'",
                    "DROP PUBLICATION IF EXISTS " + pub);
        }
    }

    /**
     * The same while the pipeline runs: the publication dropped and created again with a change in between. pgoutput
     * cannot decode that change, and a restart would fail at it again: the pipeline stops with SOURCE_LOST (exit
     * code 4) and the job is not restarted.
     */
    @Test
    void aPublicationMadeAgainWhileRunningStopsWithSourceLost() throws Exception {
        String slot = "arus_ops_repub", pub = "arus_" + slot;
        sql("ops_src", "CREATE TABLE public.repub (id bigint PRIMARY KEY, v text)", "INSERT INTO repub VALUES (1, 'a')");
        sql("ops_dst", "CREATE TABLE public.repub (id bigint PRIMARY KEY, v text)");
        Path f = pipeline("repub", "public.repub", slot, "", "", "  table_mapping: { public.repub: public.repub }");
        Path log = work.resolve("repub.log");
        Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-repub").toString());
        try {
            sql("ops_src", "INSERT INTO repub VALUES (2, 'b')");
            waitFor(() -> { try (Connection c = pg("ops_dst")) { return count(c, "public.repub") == 2; } }, Duration.ofSeconds(90), "snapshot and a change", log);
            sql("ops_src", "DROP PUBLICATION " + pub, "INSERT INTO repub VALUES (3, 'c')",
                    "CREATE PUBLICATION " + pub + " FOR TABLE public.repub", "INSERT INTO repub VALUES (4, 'd')");
            assertTrue(p.waitFor(120, TimeUnit.SECONDS), "the pipeline did not stop\n" + Files.readString(log));
            String out = Files.readString(log);
            assertEquals(4, p.exitValue(), out);
            assertTrue(out.contains("pipeline stopped: SOURCE_LOST: slot " + slot + " cannot decode its changes: publication "
                    + pub + " did not exist"), out);
            assertFalse(out.contains("to RESTARTING"), "the job restarted\n" + out);
        } finally {
            p.destroyForcibly().waitFor();
            sql("ops_src", "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '" + slot
                    + "' AND NOT active");
        }
    }

    @Test
    void probeAndSlotMonitor() throws Exception {
        sql("ops_src", "CREATE TABLE public.accounts (id bigint PRIMARY KEY, owner varchar(40) NOT NULL)",
                "INSERT INTO accounts SELECT g, 'owner-' || g FROM generate_series(1, 500) g",
                "CREATE TABLE public.filler (id bigserial PRIMARY KEY, pad text)");
        sql("ops_dst", "CREATE TABLE public.accounts (id bigint PRIMARY KEY, owner varchar(40) NOT NULL)");
        Path f = pipeline("probe", "public.accounts", "arus_ops_probe", "", "",
                "  table_mapping: { public.accounts: public.accounts }");
        // the slot's thresholds: 1 MB of held WAL is a warning
        Files.writeString(f, Files.readString(f).replace("slot: { name: arus_ops_probe }",
                "slot: { name: arus_ops_probe, warn_lag_mb: 1, critical_lag_mb: 64 }"));

        String probe = run(work.resolve("probe.log"), "probe", f.toString());
        assertTrue(probe.startsWith("0\n"), probe);
        for (String line : List.of("OK    source wal_level", "OK    source replication_privilege", "OK    source tables",
                "OK    source publication: arus_arus_ops_probe is created on first start",
                "OK    source slot: arus_ops_probe is created on first start", "WARN  source max_slot_wal_keep_size",
                "OK    sink connection", "OK    sink table public.accounts: writable"))
            assertTrue(probe.contains(line), line + " in\n" + probe);

        Path bad = pipeline("probe-bad", "public.accounts", "arus_ops_probe", "", "",
                "  table_mapping: { public.accounts: public.nowhere }");
        String badProbe = run(work.resolve("probe-bad.log"), "probe", bad.toString());
        assertTrue(badProbe.startsWith("1\n") && badProbe.contains("FAIL  sink table public.nowhere: does not exist"), badProbe);

        String absent = run(work.resolve("monitor0.log"), "monitor", f.toString());
        assertTrue(absent.startsWith("0\n") && absent.contains("ABSENT slot_lag"), absent);

        // run until the snapshot is in the target, then stop the pipeline: the slot stays and holds WAL from now on
        Path log = work.resolve("probe-run.log"), chk = work.resolve("chk-probe");
        Process p = arus(log, "run", f.toString(), "--checkpoints", chk.toString(), "--monitor-interval", "1");
        try {
            waitFor(() -> count(pg("ops_dst"), "public.accounts") == 500, Duration.ofSeconds(120), "snapshot", log);
        } finally {
            p.destroyForcibly().waitFor();
        }
        sql("ops_src", "INSERT INTO filler (pad) SELECT repeat('x', 1000) FROM generate_series(1, 4000)");
        String warn = run(work.resolve("monitor1.log"), "monitor", f.toString());
        assertTrue(warn.startsWith("10\n") && warn.contains("WARN slot_lag: slot arus_ops_probe: lag"), warn);

        // the slot is invalidated once it holds more than max_slot_wal_keep_size: SOURCE_LOST, no restart
        try {
            sql("arus", "ALTER SYSTEM SET max_slot_wal_keep_size = '32MB'", "SELECT pg_reload_conf()");
            waitFor(() -> {
                sql("ops_src", "INSERT INTO filler (pad) SELECT repeat(md5(g::text), 32) FROM generate_series(1, 20000) g",
                        "SELECT pg_switch_wal()", "CHECKPOINT");
                try (Connection c = pg("arus"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                        "SELECT wal_status FROM pg_replication_slots WHERE slot_name = 'arus_ops_probe'")) {
                    return rs.next() && "lost".equals(rs.getString(1));
                }
            }, Duration.ofSeconds(120), "slot invalidated");
        } finally {
            sql("arus", "ALTER SYSTEM RESET max_slot_wal_keep_size", "SELECT pg_reload_conf()");
        }
        String lost = run(work.resolve("monitor2.log"), "monitor", f.toString());
        assertTrue(lost.startsWith("4\n") && lost.contains("LOST slot_lag") && lost.contains("wal_status lost"), lost);
        String restore = run(work.resolve("restore-lost.log"), "run", f.toString(), "--checkpoints", chk.toString(),
                "--restore", "latest");
        assertTrue(restore.startsWith("4\n") && restore.contains("pipeline stopped: SOURCE_LOST"), restore);
        assertFalse(restore.contains("running as job"), "no job starts on a lost source:\n" + restore);
        String lostProbe = run(work.resolve("probe-lost.log"), "probe", f.toString());
        assertTrue(lostProbe.startsWith("1\n") && lostProbe.contains("FAIL  source slot: arus_ops_probe was invalidated"), lostProbe);
        sql("arus", "SELECT pg_drop_replication_slot('arus_ops_probe')");
    }

    // ------------------------------------------------------------------ schema changes, on_delete, metrics

    static final String PEOPLE_SRC = "SELECT id, name, coalesce(nickname, '-') FROM public.people ORDER BY id";
    static final String PEOPLE_SRC_NO_NICK = "SELECT id, name, '-' FROM public.people";

    @Test
    void schemaChangesAtTheSource() throws Exception {
        sql("ops_src", "CREATE TABLE public.people (id bigint PRIMARY KEY, name varchar(40) NOT NULL)",
                "INSERT INTO people SELECT g, 'person-' || g FROM generate_series(1, 1000) g");
        for (String t : List.of("people_fail", "people_evolve", "people_ignore"))
            sql("ops_dst", "CREATE TABLE public." + t + " (id bigint PRIMARY KEY, name varchar(40) NOT NULL)");
        Path fail = pipeline("people-fail", "public.people", "arus_ops_fail", "", "",
                "  table_mapping: { public.people: public.people_fail }\n  schema_change: fail");
        Path evolve = pipeline("people-evolve", "public.people", "arus_ops_evolve", "", "",
                "  table_mapping: { public.people: public.people_evolve }\n  schema_change: evolve");
        // ignore: also does not listen to delete (counted at the source, cdc_skipped_total)
        Path ignore = pipeline("people-ignore", "public.people", "arus_ops_ignore",
                "  operations: [snapshot, insert, update]", "",
                "  table_mapping: { public.people: public.people_ignore }\n  schema_change: ignore\n  on_delete: ignore");
        Path logF = work.resolve("people-fail.log"), logE = work.resolve("people-evolve.log"), logI = work.resolve("people-ignore.log");
        Process pf = arus(logF, "run", fail.toString(), "--checkpoints", work.resolve("chk-fail").toString());
        Process pe = arus(logE, "run", evolve.toString(), "--checkpoints", work.resolve("chk-evolve").toString());
        Process pi = arus(logI, "run", ignore.toString(), "--checkpoints", work.resolve("chk-ignore").toString(),
                "--metrics-port", "19251");
        try {
            waitFor(() -> count(pg("ops_dst"), "public.people_fail") == 1000 && count(pg("ops_dst"), "public.people_evolve") == 1000
                    && count(pg("ops_dst"), "public.people_ignore") == 1000, Duration.ofSeconds(120), "snapshots", logF, logE, logI);
            sql("ops_src", "DELETE FROM people WHERE id = 1000",
                    "UPDATE people SET name = 'before-' || id WHERE id <= 5",
                    "ALTER TABLE people ADD COLUMN nickname text",
                    "UPDATE people SET nickname = 'nick-' || id WHERE id BETWEEN 3 AND 10",
                    "INSERT INTO people VALUES (2001, 'late', 'newbie')");

            // fail: the job stops with SCHEMA_CHANGED and is not restarted
            assertTrue(pf.waitFor(120, TimeUnit.SECONDS), "fail pipeline did not stop");
            String outF = Files.readString(logF);
            assertEquals(3, pf.exitValue(), outF);
            assertTrue(outF.contains("pipeline stopped: SCHEMA_CHANGED public.people: new column(s) [nickname] (schema_change: fail)"), outF);
            assertFalse(outF.contains("nick-"), "values in the log:\n" + outF);

            // evolve: the column is added to the target and the pipeline continues
            waitFor(() -> peopleDiff("people_evolve", true).isEmpty(), Duration.ofSeconds(120), "evolved target", logE);
            assertTrue(Files.readString(logE).contains("schema evolved: public.people [nickname]; added to the target: [nickname]"),
                    Files.readString(logE));
            assertTrue(pe.isAlive(), Files.readString(logE));

            // ignore: the new column is dropped and counted; the deleted row stays
            waitFor(() -> peopleDiff("people_ignore", false).isEmpty(), Duration.ofSeconds(60), "ignoring target", logI);
            Map<String, Double> m = scrape(19251);
            assertEquals(1.0, metric(m, "schema_dropped_columns_total", ""), m.toString());
            assertEquals(1.0, metric(m, "cdc_skipped_total", "op=\"delete\""), m.toString());
            assertEquals(1000.0, metric(m, "cdc_records_total", "op=\"snapshot\""), m.toString());
            // ids 1–10 changed; several changes of one row in one checkpoint interval are written once
            assertTrue(metric(m, "arus_sink_rows_total", "op=\"update\"") >= 10, m.toString());
            assertTrue(metric(m, "arus_replication_lag_ms", "") >= 0, m.toString());

            // a new pipeline version for the fail pipeline: the target gets the column, the job restores from the last
            // checkpoint; events from before the column was added are read with NULL for it
            sql("ops_dst", "ALTER TABLE people_fail ADD COLUMN nickname text");
            pf = arus(logF, "run", fail.toString(), "--checkpoints", work.resolve("chk-fail").toString(), "--restore", "latest");
            waitFor(() -> peopleDiff("people_fail", true).isEmpty(), Duration.ofSeconds(120), "restored fail target", logF);

            // dropping a column the pipeline reads stops it under any policy; the ignore pipeline never read nickname
            sql("ops_src", "ALTER TABLE people DROP COLUMN nickname", "UPDATE people SET name = 'after' WHERE id = 1");
            waitFor(() -> peopleDiff("people_ignore", false).isEmpty(), Duration.ofSeconds(60), "ignore goes on", logI);
            assertTrue(pi.isAlive(), Files.readString(logI));
            for (var e : List.of(Map.entry(pe, logE), Map.entry(pf, logF))) {
                assertTrue(e.getKey().waitFor(120, TimeUnit.SECONDS), "pipeline did not stop: " + e.getValue());
                String out = Files.readString(e.getValue());
                assertEquals(3, e.getKey().exitValue(), out);
                assertTrue(out.contains("SCHEMA_CHANGED public.people: column(s) [nickname] are no longer in the source table"), out);
            }
        } finally {
            for (Process p : List.of(pf, pe, pi)) p.destroyForcibly().waitFor();
        }
    }

    /** Target equal to the source; without {@code nickname} the deleted row 1000 is still expected (ignore pipeline). */
    static List<String> peopleDiff(String target, boolean withNickname) throws SQLException {
        try (Connection src = pg("ops_src"); Connection dst = pg("ops_dst")) {
            Map<String, String> want = rows(src, withNickname ? PEOPLE_SRC : PEOPLE_SRC_NO_NICK
                    + " UNION ALL SELECT 1000, 'person-1000', '-' ORDER BY 1");
            Map<String, String> got = rows(dst, "SELECT id, name, " + (withNickname ? "coalesce(nickname, '-')" : "'-'")
                    + " FROM public." + target + " ORDER BY id");
            return compare(target, want, got);
        }
    }

    @Test
    void onDeleteAndExpressionMetrics() throws Exception {
        sql("ops_src", "CREATE TABLE public.tickets (id bigint PRIMARY KEY, title text NOT NULL)",
                "INSERT INTO tickets SELECT g, 'ticket-' || g FROM generate_series(1, 200) g");
        sql("ops_dst", "CREATE TABLE public.tickets_soft (id bigint PRIMARY KEY, title text NOT NULL, deleted_at timestamptz)",
                "CREATE TABLE public.tickets_keep (id bigint PRIMARY KEY, title text NOT NULL, score bigint)");
        Path soft = pipeline("tickets-soft", "public.tickets", "arus_ops_soft", "", "",
                "  table_mapping: { public.tickets: public.tickets_soft }\n  on_delete: soft_delete\n  soft_delete_column: deleted_at");
        Path keep = pipeline("tickets-keep", "public.tickets", "arus_ops_keep", "",
                "nodes:\n  - { id: score, type: map, set: { score: \"100 / MOD(id, 2)\" } }",
                "  table_mapping: { public.tickets: public.tickets_keep }\n  on_delete: ignore");
        Path logS = work.resolve("tickets-soft.log"), logK = work.resolve("tickets-keep.log");
        Process ps = arus(logS, "run", soft.toString(), "--checkpoints", work.resolve("chk-soft").toString(), "--metrics-port", "19252");
        Process pk = arus(logK, "run", keep.toString(), "--checkpoints", work.resolve("chk-keep").toString(), "--metrics-port", "19253");
        try {
            waitFor(() -> count(pg("ops_dst"), "public.tickets_soft") == 200 && count(pg("ops_dst"), "public.tickets_keep") == 200,
                    Duration.ofSeconds(120), "snapshots", logS, logK);
            sql("ops_src", "DELETE FROM tickets WHERE id <= 5", "INSERT INTO tickets VALUES (3, 'reopened')");
            waitFor(() -> {
                try (Connection c = pg("ops_dst"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                        "SELECT count(*) FILTER (WHERE deleted_at IS NOT NULL), "
                                + "(SELECT title FROM tickets_soft WHERE id = 3 AND deleted_at IS NULL) FROM tickets_soft")) {
                    rs.next();
                    return rs.getInt(1) == 4 && "reopened".equals(rs.getString(2));
                }
            }, Duration.ofSeconds(60), "soft deletes, and the reinserted row alive again", logS);
            waitFor(() -> {
                try (Connection c = pg("ops_dst"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                        "SELECT count(*), (SELECT title FROM tickets_keep WHERE id = 3) FROM tickets_keep")) {
                    rs.next();
                    return rs.getInt(1) == 200 && "reopened".equals(rs.getString(2));
                }
            }, Duration.ofSeconds(60), "deletes ignored", logK);
            try (Connection c = pg("ops_dst"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                    "SELECT count(*) FILTER (WHERE score IS NULL), count(*) FILTER (WHERE score = 100) FROM tickets_keep")) {
                rs.next();
                assertEquals(100, rs.getInt(1), "even ids: division by zero gives NULL");
                assertEquals(100, rs.getInt(2));
            }

            Map<String, Double> s = scrape(19252);
            // delete and insert of id 3 may fall into one checkpoint interval, where the insert wins
            assertTrue(metric(s, "arus_sink_rows_total", "op=\"delete\"") >= 4, s.toString());
            assertEquals(200.0, metric(s, "cdc_records_total", "op=\"snapshot\""), s.toString());
            assertEquals(5.0, metric(s, "cdc_records_total", "op=\"delete\""), s.toString());
            Map<String, Double> k = scrape(19253);
            // 100 even ids in the snapshot, and id 3 again (odd: no error)
            assertEquals(100.0, metric(k, "expression_errors_total", "error=\"DIVISION_BY_ZERO\",node_id=\"score\""), k.toString());
            assertEquals(0.0, metric(k, "arus_sink_rows_total", "op=\"delete\""), "on_delete ignore writes nothing for deletes");
        } finally {
            ps.destroyForcibly().waitFor();
            pk.destroyForcibly().waitFor();
        }
    }

    // ------------------------------------------------------------------ open risk of M1.1: long transactions

    /**
     * A transaction that changes a row before the snapshot reads that row's chunk, and commits after: the snapshot
     * reads the old value (the change is not visible yet), and the change event's position is the LSN of the change,
     * which lies before the chunk's watermark. If the stream filter compared that position with the chunk, it would
     * drop the event and the target would keep the old value.
     *
     * Flink CDC 3.4 does exactly that (defect M1.4 no. 1, docs/roadmap.md); the source bypasses that filter since M1.5
     * ({@code ReplayingDialect}).
     */
    @Test
    void longTransactionAcrossAChunkRead() throws Exception {
        int n = 60_000;
        sql("ops_src", "CREATE TABLE public.ledger (id bigint PRIMARY KEY, amount int NOT NULL)",
                "INSERT INTO ledger SELECT g, 1 FROM generate_series(1, " + n + ") g");
        sql("ops_dst", "CREATE TABLE public.ledger (id bigint PRIMARY KEY, amount int NOT NULL)");
        Path f = pipeline("ledger", "public.ledger", "arus_ops_ledger", "  chunk_size: 500", "",
                "  table_mapping: { public.ledger: public.ledger }");
        Path log = work.resolve("ledger.log");
        Process p = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-ledger").toString());
        try (Connection tx = pg("ops_src")) {
            // the slot exists before the transaction begins (creating a slot waits for running transactions)
            waitFor(() -> {
                try (Connection c = pg("arus"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                        "SELECT 1 FROM pg_replication_slots WHERE slot_name = 'arus_ops_ledger'")) {
                    return rs.next();
                }
            }, Duration.ofSeconds(60), "slot", log);
            tx.setAutoCommit(false);
            try (Statement st = tx.createStatement()) {
                st.execute("UPDATE ledger SET amount = 42 WHERE id = " + n);   // the last chunk: read late
            }
            // commit only after the last chunk has been read and written to the target, with the old value
            waitFor(() -> {
                try (Connection c = pg("ops_dst"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                        "SELECT amount FROM ledger WHERE id = " + n)) {
                    return rs.next();
                }
            }, Duration.ofSeconds(180), "last chunk in the target", log);
            tx.commit();
            sql("ops_src", "UPDATE ledger SET amount = 7 WHERE id = 1");   // a later change, as a marker
            waitFor(() -> {
                try (Connection c = pg("ops_dst"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                        "SELECT amount FROM ledger WHERE id = 1")) {
                    return rs.next() && rs.getInt(1) == 7;
                }
            }, Duration.ofSeconds(60), "marker change", log);
            Thread.sleep(5_000);
            Integer amount;
            try (Connection c = pg("ops_dst"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                    "SELECT amount FROM ledger WHERE id = " + n)) {
                rs.next();
                amount = rs.getInt(1);
            }
            System.out.printf("long transaction across a chunk read: target amount %d (source 42)%n", amount);
            assertEquals(42, amount, "the change of a transaction that committed after its chunk was read is lost");
            assertEquals(n, count(pg("ops_dst"), "public.ledger"));
        } finally {
            p.destroyForcibly().waitFor();
        }
    }

    // ------------------------------------------------------------------ Prometheus

    static Map<String, Double> scrape(int port) throws Exception {
        HttpResponse<String> r = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).build(),
                HttpResponse.BodyHandlers.ofString());
        Map<String, Double> m = new java.util.TreeMap<>();
        for (String line : r.body().lines().toList()) {
            if (line.startsWith("#") || !line.contains("arus_") && !line.contains("cdc_") && !line.contains("schema_")
                    && !line.contains("expression_")) continue;
            int sp = line.lastIndexOf(' ');
            m.put(line.substring(0, sp), Double.parseDouble(line.substring(sp + 1)));
        }
        return m;
    }

    static final Pattern SERIES = Pattern.compile("flink_\\w*?_(\\w+)\\{(.*)}");

    /** Sum of the series of one metric whose labels contain {@code labels}, e.g. {@code op="delete"}. */
    static double metric(Map<String, Double> scraped, String name, String labels) {
        double sum = 0;
        boolean found = false;
        for (var e : scraped.entrySet()) {
            Matcher x = SERIES.matcher(e.getKey());
            if (!x.matches() || !x.group(1).endsWith(name) || !x.group(1).endsWith("_" + name) && !x.group(1).equals(name)) continue;
            boolean all = true;
            for (String l : labels.isEmpty() ? new String[0] : labels.split(",(?=\\w+=)")) all &= x.group(2).contains(l);
            if (all) {
                sum += e.getValue();
                found = true;
            }
        }
        if (!found) return name.endsWith("_total") ? 0 : Double.NaN;
        return sum;
    }
}
