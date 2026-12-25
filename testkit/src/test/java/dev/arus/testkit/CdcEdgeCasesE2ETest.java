package dev.arus.testkit;

import static dev.arus.testkit.ReplicationE2ETest.JAR;
import static dev.arus.testkit.ReplicationE2ETest.arus;
import static dev.arus.testkit.ReplicationE2ETest.compare;
import static dev.arus.testkit.ReplicationE2ETest.pg;
import static dev.arus.testkit.ReplicationE2ETest.rows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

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
 * Transactions that span the start of a pipeline (roadmap M1.5 finding 2, the case it left untested): the first change
 * is written before the stream's start position, the commit comes after the snapshot has read the row.
 *
 * PostgreSQL decodes a transaction at its commit, with every change in it, but the changes carry LSNs below the
 * position the stream starts from. Whether Debezium still emits them is what these tests show.
 *
 * Uses its own databases {@code ec_src} and {@code ec_dst}.
 */
class CdcEdgeCasesE2ETest {
    static Path work;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        work = Files.createTempDirectory("arus-ec");
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_ec%'");
            st.execute("DROP DATABASE IF EXISTS ec_src WITH (FORCE)");
            st.execute("DROP DATABASE IF EXISTS ec_dst WITH (FORCE)");
            st.execute("CREATE DATABASE ec_src");
            st.execute("CREATE DATABASE ec_dst");
        }
    }

    @AfterAll
    static void dropSlots() throws Exception {
        if (work == null) return;
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_ec%' "
                    + "AND NOT active");
        }
    }

    static void sql(String db, String... statements) throws SQLException {
        try (Connection c = pg(db); Statement st = c.createStatement()) {
            for (String s : statements) st.execute(s);
        }
    }

    static Path pipeline(String name, String table) throws Exception {
        Path f = work.resolve(name + ".yaml");
        Files.writeString(f, """
                pipeline: %s@1
                runtime: { parallelism: 1, checkpoint_interval: 2s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: ec_src
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [public.%s]
                  snapshot: { mode: initial }
                  slot: { name: arus_%s }
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: jdbc:postgresql://127.0.0.1:55510/ec_dst
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  table_mapping: { public.%s: public.%s }
                """.formatted(name, table, name.replace('-', '_'), table, table));
        return f;
    }

    static List<String> converge(Process p, String query, Duration timeout) throws Exception {
        long end = System.nanoTime() + timeout.toNanos();
        List<String> diff = List.of("not compared");
        while (System.nanoTime() < end) {
            try (Connection s = pg("ec_src"); Connection d = pg("ec_dst")) {
                diff = compare(query, rows(s, query), rows(d, query));
            }
            if (diff.isEmpty() || !p.isAlive()) return diff;
            Thread.sleep(500);
        }
        return diff;
    }

    static void table(String table) throws SQLException {
        for (String db : List.of("ec_src", "ec_dst")) sql(db, "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, v int NOT NULL)");
        sql("ec_src", "INSERT INTO " + table + " SELECT g, 0 FROM generate_series(1, 200) g");
    }

    /**
     * Slot and publication exist before the transaction starts (a pipeline started again without a checkpoint, say).
     * The transaction changes rows, the pipeline starts and snapshots the old values, then the transaction commits.
     */
    @Test
    void transactionOpenBeforeTheStartWithAnExistingSlot() throws Exception {
        String table = "ec_slot";
        table(table);
        // the names the pipeline uses: slot arus_<name>, publication arus_<slot>; the publication first, since pgoutput
        // looks it up in the catalog as of each change, and a slot older than its publication cannot decode at all
        sql("ec_src", "CREATE PUBLICATION arus_arus_ec_slot FOR TABLE public." + table);
        sql("ec_src", "SELECT pg_create_logical_replication_slot('arus_ec_slot', 'pgoutput')");
        String query = "SELECT id, v FROM public." + table + " ORDER BY id";
        Path log = work.resolve("ec-slot.log");
        try (Connection open = pg("ec_src"); Statement st = open.createStatement()) {
            open.setAutoCommit(false);
            st.execute("UPDATE " + table + " SET v = 1 WHERE id <= 20");
            st.execute("INSERT INTO " + table + " VALUES (1000, 1)");
            Process p = arus(log, "run", pipeline("ec-slot", table).toString(), "--checkpoints", work.resolve("chk-slot").toString());
            try {
                // the snapshot reads the committed values: v = 0, no row 1000
                long end = System.nanoTime() + Duration.ofSeconds(90).toNanos();
                while (System.nanoTime() < end && countIn("ec_dst", table) < 200) Thread.sleep(500);
                assertTrue(countIn("ec_dst", table) == 200, "snapshot\n" + Files.readString(log));
                open.commit();
                st.execute("UPDATE " + table + " SET v = 2 WHERE id = 200");
                open.commit();
                List<String> diff = converge(p, query, Duration.ofSeconds(90));
                assertTrue(diff.isEmpty() && p.isAlive(), diff + "\n" + Files.readString(log));
            } finally {
                p.destroyForcibly().waitFor();
            }
        }
    }

    /**
     * No slot yet: creating it waits for transactions that are running, so the pipeline starts only after the commit,
     * and the snapshot reads the committed values.
     */
    @Test
    void transactionOpenBeforeTheStartWithANewSlot() throws Exception {
        String table = "ec_new";
        table(table);
        String query = "SELECT id, v FROM public." + table + " ORDER BY id";
        Path log = work.resolve("ec-new.log");
        try (Connection open = pg("ec_src"); Statement st = open.createStatement()) {
            open.setAutoCommit(false);
            st.execute("UPDATE " + table + " SET v = 1 WHERE id <= 20");
            Process p = arus(log, "run", pipeline("ec-new", table).toString(), "--checkpoints", work.resolve("chk-new").toString());
            try {
                Thread.sleep(10_000);
                st.execute("INSERT INTO " + table + " VALUES (1000, 1)");
                open.commit();
                List<String> diff = converge(p, query, Duration.ofSeconds(120));
                assertTrue(diff.isEmpty() && p.isAlive(), diff + "\n" + Files.readString(log));
            } finally {
                p.destroyForcibly().waitFor();
            }
        }
    }

    /**
     * Rolled back at the source: a whole transaction (also a large one, open across checkpoints), and a savepoint
     * inside a transaction that commits. PostgreSQL decodes a transaction only at its commit, so nothing of the rolled
     * back work may reach the target, and the committed rest of the savepoint transaction must.
     */
    @Test
    void rolledBackWorkNeverReachesTheTarget() throws Exception {
        String table = "ec_rollback";
        table(table);
        String query = "SELECT id, v FROM public." + table + " ORDER BY id";
        Path log = work.resolve("ec-rollback.log");
        Process p = arus(log, "run", pipeline("ec-rollback", table).toString(), "--checkpoints", work.resolve("chk-rb").toString());
        try {
            List<String> diff = converge(p, query, Duration.ofSeconds(90));
            assertTrue(diff.isEmpty(), "snapshot " + diff + "\n" + Files.readString(log));
            try (Connection c = pg("ec_src"); Statement st = c.createStatement()) {
                c.setAutoCommit(false);
                // a large transaction, open over several checkpoints, then rolled back
                st.execute("UPDATE " + table + " SET v = 9");
                st.execute("INSERT INTO " + table + " SELECT g, 9 FROM generate_series(10000, 30000) g");
                st.execute("DELETE FROM " + table + " WHERE id <= 50");
                Thread.sleep(6000);
                c.rollback();
                // a savepoint rolled back inside a transaction that commits
                st.execute("UPDATE " + table + " SET v = 1 WHERE id = 1");
                st.execute("SAVEPOINT s");
                st.execute("UPDATE " + table + " SET v = 9 WHERE id = 2");
                st.execute("INSERT INTO " + table + " VALUES (5000, 9)");
                st.execute("DELETE FROM " + table + " WHERE id = 3");
                st.execute("ROLLBACK TO SAVEPOINT s");
                st.execute("UPDATE " + table + " SET v = 4 WHERE id = 4");
                c.commit();
            }
            sql("ec_src", "INSERT INTO " + table + " VALUES (7000, 7)");
            diff = converge(p, query, Duration.ofSeconds(90));
            assertTrue(diff.isEmpty() && p.isAlive(), diff + "\n" + Files.readString(log));
            try (Connection d = pg("ec_dst"); Statement st = d.createStatement();
                 var rs = st.executeQuery("SELECT count(*) FILTER (WHERE v = 9), count(*) FROM " + table)) {
                rs.next();
                assertTrue(rs.getLong(1) == 0 && rs.getLong(2) == 201, "no rolled back value, 200 rows + 7000");
            }
        } finally {
            p.destroyForcibly().waitFor();
        }
    }

    /**
     * A checkpoint in the middle of a snapshot chunk (roadmap M1.5 finding 22). The chunk is large and the sink spills
     * every 500 rows, so its rows reach the sink over seconds and a checkpoint falls among them. The pipeline is killed
     * as soon as a checkpoint has committed rows, rows the target holds are deleted at the source, and the pipeline is
     * restored. Flink CDC reads an unfinished chunk again, with new watermarks, and the stream starts at the oldest
     * chunk's: the deletes are below it. Rows of the chunk committed before the kill must not survive.
     */
    @Test
    void deleteAfterACheckpointInTheMiddleOfAChunk() throws Exception {
        String table = "ec_half";
        int n = 150_000;
        for (String db : List.of("ec_src", "ec_dst"))
            sql(db, "CREATE TABLE public." + table + " (id bigint PRIMARY KEY, v int NOT NULL, pad text NOT NULL)");
        sql("ec_src", "INSERT INTO " + table + " SELECT g, 0, repeat('x', 40) FROM generate_series(1, " + n + ") g", "ANALYZE " + table);
        Path f = work.resolve("ec-half.yaml");
        Files.writeString(f, """
                pipeline: ec-half@1
                runtime: { parallelism: 1, checkpoint_interval: 1s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: ec_src
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [public.ec_half]
                  snapshot: { mode: initial }
                  slot: { name: arus_ec_half }
                  chunk_size: 200000
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: jdbc:postgresql://127.0.0.1:55510/ec_dst
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  max_buffered_rows: 500
                """);
        Path log = work.resolve("ec-half.log"), chk = work.resolve("chk-half");
        Process p = arus(log, "run", f.toString(), "--checkpoints", chk.toString());
        long committed;
        try {
            long end = System.nanoTime() + Duration.ofSeconds(180).toNanos();
            while (System.nanoTime() < end && !(ReplicationE2ETest.hasCheckpoint(chk) && countIn("ec_dst", table) > 0)) Thread.sleep(50);
        } finally {
            p.destroyForcibly().waitFor();
        }
        committed = countIn("ec_dst", table);
        assertTrue(committed > 0, "no committed rows\n" + Files.readString(log));
        System.out.printf("killed -9 with %d of %d rows of the chunk committed%n", committed, n);
        assertEquals(n, committed, "a checkpoint committed part of a chunk");   // the chunk's rows go out together
        // delete rows the target holds: the first ones and some spread over what is there
        sql("ec_src", "DELETE FROM " + table + " WHERE id IN (SELECT id FROM generate_series(1, " + n + ") id WHERE id % 97 = 1 "
                + "AND id <= " + committed + ")");
        sql("ec_src", "UPDATE " + table + " SET v = 1 WHERE id % 89 = 0");
        Process q = arus(log, "run", f.toString(), "--checkpoints", chk.toString(), "--restore", "latest");
        try {
            String query = "SELECT id, v FROM public." + table + " ORDER BY id";
            List<String> diff = converge(q, query, Duration.ofSeconds(180));
            assertTrue(diff.isEmpty() && q.isAlive(), diff + "\n" + Files.readString(log));
        } finally {
            q.destroyForcibly().waitFor();
        }
    }

    static long countIn(String db, String table) throws SQLException {
        try (Connection c = pg(db); Statement st = c.createStatement(); var rs = st.executeQuery("SELECT count(*) FROM " + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
