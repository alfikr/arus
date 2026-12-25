package dev.arus.testkit;

import static dev.arus.testkit.ReplicationE2ETest.JAR;
import static dev.arus.testkit.ReplicationE2ETest.arus;
import static dev.arus.testkit.ReplicationE2ETest.compare;
import static dev.arus.testkit.ReplicationE2ETest.hasCheckpoint;
import static dev.arus.testkit.ReplicationE2ETest.pg;
import static dev.arus.testkit.ReplicationE2ETest.rows;
import static dev.arus.testkit.ReplicationE2ETest.waitFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * SQL Server end to end, against the test kit's SQL Server 2022 (profile sqlserver, port 55513):
 * <ul>
 *   <li>SQL Server → PostgreSQL through arus.cdc-sqlserver, killed with SIGKILL in the middle of the snapshot and
 *       restored while a workload changes the source;</li>
 *   <li>PostgreSQL → SQL Server through arus.jdbc (MERGE), with write_mode ordered and a spill table;</li>
 *   <li>a restore after the CDC cleanup job deleted changes the pipeline had not read: SOURCE_LOST.</li>
 * </ul>
 * The tests create login arus/arus (CHECK_POLICY OFF) and the databases they use, as sa.
 */
class SqlServerE2ETest {
    static final String MS = "jdbc:sqlserver://127.0.0.1:55513;encrypt=false";
    static final String SA_PASSWORD = "Arus_sa_2026!";
    static final int ORDERS = 20_000;
    static final int HALF = 150_000;
    static Path work;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        try (Connection c = DriverManager.getConnection(MS, "sa", SA_PASSWORD)) {
            c.isValid(2);
        } catch (SQLException e) {
            assumeTrue(false, "SQL Server of the test kit is not running (docker compose --profile sqlserver up -d): " + e);
        }
        work = Files.createTempDirectory("arus-e2e-mssql");
        try (Connection c = sa("master"); Statement st = c.createStatement()) {
            st.execute("IF SUSER_ID('arus') IS NULL CREATE LOGIN arus WITH PASSWORD = 'arus', CHECK_POLICY = OFF");
            for (String db : List.of("shop", "replica", "lost", "half")) {
                st.execute("IF DB_ID('" + db + "') IS NOT NULL BEGIN ALTER DATABASE [" + db + "] SET SINGLE_USER WITH ROLLBACK "
                        + "IMMEDIATE; DROP DATABASE [" + db + "] END");
                st.execute("CREATE DATABASE [" + db + "]");
            }
        }
        for (String db : List.of("shop", "replica", "lost", "half"))
            try (Connection c = sa(db); Statement st = c.createStatement()) {
                st.execute("CREATE USER arus FOR LOGIN arus");
                st.execute("ALTER ROLE db_owner ADD MEMBER arus");
            }
        try (Connection c = sa("shop"); Statement st = c.createStatement()) {
            st.execute("EXEC sys.sp_cdc_enable_db");
            st.execute("CREATE TABLE dbo.orders (id bigint PRIMARY KEY, customer nvarchar(100) NOT NULL, amount decimal(12,2), "
                    + "status nvarchar(20), paid bit, day date, created_at datetimeoffset(6) NOT NULL, note nvarchar(max), "
                    + "updated datetime2(3))");
            st.execute("CREATE TABLE dbo.order_items (order_id bigint, line int, sku varchar(50), qty int NOT NULL, "
                    + "PRIMARY KEY (order_id, line))");
            st.execute("WITH n AS (SELECT TOP (" + ORDERS + ") ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) g "
                    + "FROM sys.all_columns a CROSS JOIN sys.all_columns b) "
                    + "INSERT INTO dbo.orders SELECT g, CONCAT(N'pelanggan-ñ-☕-', g % 997), (g % 10000) / 100.0, N'new', "
                    + "CASE WHEN g % 3 = 0 THEN 1 ELSE 0 END, DATEADD(day, g % 300, '2026-01-01'), "
                    + "DATEADD(microsecond, g % 1000000, TODATETIMEOFFSET(DATEADD(second, g, CAST('2026-01-01' AS datetime2(6))), '+07:00')), "
                    + "CASE WHEN g % 5 = 0 THEN NULL ELSE REPLICATE(N'x', g % 50) END, "
                    + "DATEADD(millisecond, g, CAST('2026-02-01' AS datetime2(3))) FROM n");
            st.execute("INSERT INTO dbo.order_items SELECT id, l.line, CONCAT('SKU-', (id * l.line) % 500), l.line "
                    + "FROM dbo.orders CROSS JOIN (VALUES (1), (2)) l(line)");
            st.execute("EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'orders', @role_name = NULL");
            st.execute("EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'order_items', @role_name = NULL");
        }
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_e2e_ms%'");
            for (String db : List.of("ms_replica", "ms_shop")) {
                st.execute("DROP DATABASE IF EXISTS " + db + " WITH (FORCE)");
                st.execute("CREATE DATABASE " + db);
            }
        }
        try (Connection c = pg("ms_replica"); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE public.orders (id bigint PRIMARY KEY, customer varchar(100) NOT NULL, amount numeric(12,2), "
                    + "status varchar(20), paid boolean, day date, created_at timestamptz(6) NOT NULL, note text, updated timestamp(3))");
            st.execute("CREATE TABLE public.order_items (order_id bigint, line int, sku varchar(50), qty int NOT NULL, "
                    + "PRIMARY KEY (order_id, line))");
            st.execute("CREATE TABLE public.l (id int PRIMARY KEY, v varchar(20))");
        }
        try (Connection c = pg("ms_shop"); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE public.orders (id bigint PRIMARY KEY, customer text NOT NULL, amount numeric(12,2), "
                    + "status varchar(20), paid boolean, day date, created_at timestamptz(6) NOT NULL, attrs jsonb, note text)");
            st.execute("INSERT INTO orders SELECT g, 'pelanggan-ñ-☕-' || (g % 997), (g % 10000) / 100.0, 'new', g % 3 = 0, "
                    + "date '2026-01-01' + (g % 300), timestamptz '2026-01-01 00:00:00+00' + g * interval '1.000001 second', "
                    + "jsonb_build_object('src', CASE WHEN g % 2 = 0 THEN 'web' ELSE 'app' END), "
                    + "CASE WHEN g % 5 = 0 THEN NULL ELSE repeat('y', g % 40) END FROM generate_series(1, 5000) g");
        }
        try (Connection c = sa("replica"); Statement st = c.createStatement()) {
            // a status of varchar(20) needs nvarchar(40): nvarchar(n) holds n UTF-16 code units, n/2 characters for sure
            st.execute("CREATE TABLE dbo.orders (id bigint PRIMARY KEY, customer nvarchar(max) NOT NULL, amount decimal(12,2), "
                    + "status nvarchar(40), paid bit, day date, created_at datetimeoffset(6) NOT NULL, attrs nvarchar(max), "
                    + "note nvarchar(max))");
            st.execute("CREATE TABLE dbo.lossy (id bigint PRIMARY KEY, customer nvarchar(max) NOT NULL, amount decimal(12,1), "
                    + "status nvarchar(20), paid bit, day date, created_at datetime2(6) NOT NULL, attrs nvarchar(max), note varchar(max))");
        }
        try (Connection c = sa("half"); Statement st = c.createStatement()) {
            st.execute("EXEC sys.sp_cdc_enable_db");
            st.execute("CREATE TABLE dbo.half (id bigint PRIMARY KEY, v int NOT NULL, pad nvarchar(40) NOT NULL)");
            st.execute("WITH n AS (SELECT TOP (" + HALF + ") ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) g "
                    + "FROM sys.all_columns a CROSS JOIN sys.all_columns b) INSERT INTO dbo.half SELECT g, 0, REPLICATE(N'x', 40) FROM n");
            st.execute("EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'half', @role_name = NULL");
        }
        try (Connection c = pg("ms_replica"); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE public.half (id bigint PRIMARY KEY, v int NOT NULL, pad varchar(40) NOT NULL)");
        }
        try (Connection c = sa("lost"); Statement st = c.createStatement()) {
            st.execute("EXEC sys.sp_cdc_enable_db");
            st.execute("CREATE TABLE dbo.l (id int PRIMARY KEY, v nvarchar(20))");
            st.execute("INSERT INTO dbo.l VALUES (1, N'a'), (2, N'b')");
            st.execute("EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'l', @role_name = NULL");
        }
    }

    @AfterAll
    static void dropSlots() throws Exception {
        if (work == null) return;
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                    + "WHERE slot_name LIKE 'arus_e2e_ms%' AND NOT active");
        }
    }

    static Connection sa(String db) throws SQLException { return DriverManager.getConnection(MS + ";databaseName=" + db, "sa", SA_PASSWORD); }

    static Connection ms(String db) throws SQLException { return DriverManager.getConnection(MS + ";databaseName=" + db, "arus", "arus"); }

    static Path pipeline(String name, String source, String sink) throws Exception {
        Path f = work.resolve(name + ".yaml");
        Files.writeString(f, "pipeline: " + name + "@1\nruntime: { parallelism: 1, checkpoint_interval: 2s }\n" + source + sink);
        return f;
    }

    static String msSource(String db, String tables) {
        return """
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-sqlserver@0.1.0
                  hostname: 127.0.0.1
                  port: 55513
                  database: %s
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  encrypt: false
                  tables: [%s]
                  chunk_size: %d
                """.formatted(db, tables, db.equals("half") ? 200_000 : 1000);
    }

    static final String PG_SINK = """
            sink:
              id: sink
              type: jdbc
              connector: arus.jdbc@0.1.0
              url: jdbc:postgresql://127.0.0.1:55510/ms_replica
              username: arus
              password: ${env:E2E_DB_PASSWORD}
              table_mapping: { dbo.orders: public.orders, dbo.order_items: public.order_items, dbo.l: public.l, dbo.half: public.half }
            """;

    // canonical rows: the same text from either database
    static final String MS_ORDERS = "SELECT id, customer, CAST(amount AS varchar(20)), status, CAST(paid AS int), "
            + "CONVERT(varchar(10), day, 23), DATEDIFF_BIG(microsecond, '1970-01-01', CAST(SWITCHOFFSET(created_at, '+00:00') "
            + "AS datetime2(6))), note, DATEDIFF_BIG(millisecond, '1970-01-01', updated) FROM dbo.orders ORDER BY id";
    static final String PG_ORDERS = "SELECT id, customer, amount::text, status, paid::int, day::text, "
            + "(extract(epoch FROM created_at) * 1000000)::bigint, note, (extract(epoch FROM updated) * 1000)::bigint "
            + "FROM public.orders ORDER BY id";
    static final String ITEMS = "SELECT order_id, line, sku, qty FROM %s ORDER BY order_id, line";

    static List<String> msToPgDiff() throws SQLException {
        try (Connection s = ms("shop"); Connection t = pg("ms_replica")) {
            List<String> out = new ArrayList<>(compare("orders", rows(s, MS_ORDERS), rows(t, PG_ORDERS)));
            out.addAll(compare("items", rows(s, ITEMS.formatted("dbo.order_items")), rows(t, ITEMS.formatted("public.order_items"))));
            return out;
        }
    }

    /** Inserts, updates (some several times in one transaction) and deletes at the SQL Server source. */
    static final class Workload implements Runnable {
        final AtomicBoolean stop = new AtomicBoolean();
        final AtomicLong changes = new AtomicLong();
        volatile Exception failed;

        @Override
        public void run() {
            Random r = new Random(7);
            long next = ORDERS + 1;
            try (Connection c = ms("shop")) {
                c.setAutoCommit(false);
                try (PreparedStatement ins = c.prepareStatement("INSERT INTO dbo.orders VALUES (?, ?, ?, N'new', 1, '2026-06-01', "
                        + "SYSDATETIMEOFFSET(), N'baru', SYSDATETIME())");
                     PreparedStatement item = c.prepareStatement("INSERT INTO dbo.order_items VALUES (?, 1, 'SKU-W', 1)");
                     PreparedStatement upd = c.prepareStatement("UPDATE dbo.orders SET status = ?, amount = amount + 1, "
                             + "updated = SYSDATETIME() WHERE id = ?");
                     PreparedStatement del = c.prepareStatement("DELETE FROM dbo.orders WHERE id = ?");
                     PreparedStatement delItems = c.prepareStatement("DELETE FROM dbo.order_items WHERE order_id = ?")) {
                    while (!stop.get()) {
                        long id = next++;
                        ins.setLong(1, id);
                        ins.setString(2, "w-" + id);
                        ins.setBigDecimal(3, java.math.BigDecimal.valueOf(r.nextInt(10000), 2));
                        ins.executeUpdate();
                        item.setLong(1, id);
                        item.executeUpdate();
                        long u = 1 + r.nextInt(ORDERS);
                        for (String s : List.of("paid", "shipped")) {   // two updates of one row in one transaction
                            upd.setString(1, s);
                            upd.setLong(2, u);
                            upd.executeUpdate();
                        }
                        if (r.nextInt(4) == 0) {
                            long d = 1 + r.nextInt(ORDERS);
                            delItems.setLong(1, d);
                            delItems.executeUpdate();
                            del.setLong(1, d);
                            del.executeUpdate();
                        }
                        c.commit();
                        changes.incrementAndGet();
                        Thread.sleep(20);
                    }
                }
            } catch (Exception e) {
                failed = e;
            }
        }
    }

    @Test
    void sqlServerToPostgresThroughKillAndRestore() throws Exception {
        Path f = pipeline("ms-to-pg", msSource("shop", "dbo.orders, dbo.order_items"), PG_SINK);
        Path log = work.resolve("ms-to-pg.log"), chk = work.resolve("chk-ms-to-pg");
        Process v = arus(log, "validate", f.toString());
        assertEquals(0, v.waitFor(), Files.readString(log));
        Process probe = arus(log, "probe", f.toString());
        assertEquals(0, probe.waitFor(), Files.readString(log));
        String probed = Files.readString(log);
        assertTrue(probed.contains("capture_instances") && probed.contains("retention"), probed);

        Workload w = new Workload();
        Thread wt = new Thread(w, "workload");
        Process a = arus(log, "run", f.toString(), "--checkpoints", chk.toString());
        wt.start();
        waitFor(() -> hasCheckpoint(chk), Duration.ofSeconds(180), "first checkpoint", log);
        a.destroyForcibly().waitFor();
        long copied = ReplicationE2ETest.count(pg("ms_replica"), "public.orders");
        System.out.printf("killed -9 after the first checkpoint: %d of %d snapshot rows in the target%n", copied, ORDERS);
        Thread.sleep(5_000);   // the workload goes on while the pipeline is down
        a = arus(log, "run", f.toString(), "--checkpoints", chk.toString(), "--restore", "latest");
        Thread.sleep(20_000);
        w.stop.set(true);
        wt.join();
        if (w.failed != null) throw w.failed;
        try {
            waitFor(() -> msToPgDiff().isEmpty(), Duration.ofSeconds(240), "target equal to the source", log);
        } finally {
            Process m = arus(work.resolve("monitor.log"), "monitor", f.toString());
            int code = m.waitFor();
            String out = Files.readString(work.resolve("monitor.log"));
            System.out.println(out);
            a.destroy();
            a.waitFor(30, TimeUnit.SECONDS);
            assertEquals(0, code, out);
            assertTrue(out.contains("capture lag"), out);
        }
        assertTrue(Files.readString(log).contains("restored from"), Files.readString(log));
        assertEquals(List.of(), msToPgDiff());
        System.out.printf("equal after %d workload transactions: %d orders%n", w.changes.get(),
                ReplicationE2ETest.count(ms("shop"), "dbo.orders"));
    }

    static final String PG_SOURCE = """
            source:
              id: source
              type: cdc
              connector: arus.cdc-postgres@0.1.0
              hostname: 127.0.0.1
              port: 55510
              database: ms_shop
              username: arus
              password: ${env:E2E_DB_PASSWORD}
              tables: [public.orders]
              operations: [snapshot, insert, update, delete]
              slot: { name: %s }
              chunk_size: 1000
            """;

    static String msSink(String table, String extra) {
        return """
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: jdbc:sqlserver://127.0.0.1:55513;databaseName=replica;encrypt=false
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  table_mapping: { public.orders: %s }
                %s""".formatted(table, extra);
    }

    static final String SRC_ORDERS = "SELECT id, customer, amount::text, status, paid::int, day::text, "
            + "(extract(epoch FROM created_at) * 1000000)::bigint, attrs->>'src', note FROM public.orders ORDER BY id";
    static final String MS_TARGET = "SELECT id, customer, CAST(amount AS varchar(20)), status, CAST(paid AS int), "
            + "CONVERT(varchar(10), day, 23), DATEDIFF_BIG(microsecond, '1970-01-01', CAST(SWITCHOFFSET(created_at, '+00:00') "
            + "AS datetime2(6))), JSON_VALUE(attrs, '$.src'), note FROM dbo.orders ORDER BY id";

    static List<String> pgToMsDiff() throws SQLException {
        try (Connection s = pg("ms_shop"); Connection t = ms("replica")) {
            return compare("orders", rows(s, SRC_ORDERS), rows(t, MS_TARGET));
        }
    }

    @Test
    void postgresToSqlServerOrderedWithSpill() throws Exception {
        Path fk = pipeline("pg-to-ms-fk", PG_SOURCE.formatted("arus_e2e_ms_fk"), msSink("dbo.orders", "  foreign_keys: ignore\n"));
        Path fklog = work.resolve("pg-to-ms-fk.log");
        assertEquals(1, arus(fklog, "validate", fk.toString()).waitFor(), Files.readString(fklog));
        assertTrue(Files.readString(fklog).contains("ignore is not supported on SQL Server"), Files.readString(fklog));

        Path lossy = pipeline("pg-to-ms-lossy", PG_SOURCE.formatted("arus_e2e_ms_lossy"), msSink("dbo.lossy", ""));
        Path llog = work.resolve("pg-to-ms-lossy.log");
        assertEquals(1, arus(llog, "validate", lossy.toString()).waitFor(), Files.readString(llog));
        String out = Files.readString(llog);
        assertTrue(out.contains("amount: DECIMAL(12, 2) does not fit decimal"), out);
        assertTrue(out.contains("status: STRING(20) does not fit nvarchar (STRING(10))"), out);
        assertTrue(out.contains("created_at: TIMESTAMP_LTZ(6) does not fit datetime2"), out);
        assertTrue(out.contains("column dbo.lossy.note has type varchar"), out);

        Path f = pipeline("pg-to-ms", PG_SOURCE.formatted("arus_e2e_ms_pg"),
                msSink("dbo.orders", "  write_mode: ordered\n  max_buffered_rows: 300\n"));
        Path log = work.resolve("pg-to-ms.log"), chk = work.resolve("chk-pg-to-ms");
        assertEquals(0, arus(log, "validate", f.toString()).waitFor(), Files.readString(log));
        assertEquals(0, arus(log, "probe", f.toString()).waitFor(), Files.readString(log));
        Process a = arus(log, "run", f.toString(), "--checkpoints", chk.toString());
        try {
            waitFor(() -> ReplicationE2ETest.count(ms("replica"), "dbo.orders") == 5000, Duration.ofSeconds(180), "snapshot", log);
            try (Connection c = pg("ms_shop"); Statement st = c.createStatement()) {
                c.setAutoCommit(false);
                st.execute("UPDATE orders SET status = 'paid', note = 'lunas' WHERE id % 7 = 0");
                st.execute("DELETE FROM orders WHERE id % 11 = 0");
                st.execute("INSERT INTO orders VALUES (90001, 'baru-日本', 1.50, 'new', true, '2026-07-01', now(), '{\"src\":\"web\"}', NULL)");
                c.commit();
                // a key deleted and inserted again in one transaction, and a value moved twice
                st.execute("DELETE FROM orders WHERE id = 1");
                st.execute("INSERT INTO orders VALUES (1, 'lagi', 2.00, 'new', false, '2026-07-02', now(), NULL, 'kembali')");
                st.execute("UPDATE orders SET amount = amount + 1 WHERE id = 2");
                st.execute("UPDATE orders SET amount = amount + 1 WHERE id = 2");
                c.commit();
            }
            waitFor(() -> pgToMsDiff().isEmpty(), Duration.ofSeconds(120), "SQL Server target equal to the source", log);
        } finally {
            a.destroy();
            a.waitFor(30, TimeUnit.SECONDS);
        }
        assertEquals(List.of(), pgToMsDiff());
        try (Connection c = ms("replica"); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT OBJECT_ID('dbo.arus_commits'), OBJECT_ID('dbo.arus_spill')")) {
            rs.next();
            assertTrue(rs.getObject(1) != null && rs.getObject(2) != null, "commit table and spill table created");
        }
    }

    @Test
    void restoreAfterCleanupStopsWithSourceLost() throws Exception {
        Path f = pipeline("ms-lost", msSource("lost", "dbo.l"), PG_SINK);
        Path log = work.resolve("ms-lost.log"), chk = work.resolve("chk-ms-lost");
        Process a = arus(log, "run", f.toString(), "--checkpoints", chk.toString());
        try {
            waitFor(() -> ReplicationE2ETest.count(pg("ms_replica"), "public.l") == 2, Duration.ofSeconds(120), "snapshot", log);
            try (Connection c = ms("lost"); Statement st = c.createStatement()) {
                st.execute("INSERT INTO dbo.l VALUES (3, N'c')");
            }
            waitFor(() -> ReplicationE2ETest.count(pg("ms_replica"), "public.l") == 3, Duration.ofSeconds(60), "change", log);
            Thread.sleep(6_000);   // a checkpoint after the change
        } finally {
            a.destroyForcibly().waitFor();
        }
        // while the pipeline is down: changes, and the cleanup job with a retention of one minute deletes them. The
        // cleanup keeps the newest transaction older than the retention (its low watermark), so 6 stays and 4 goes.
        try (Connection c = sa("lost"); Statement st = c.createStatement()) {
            st.execute("INSERT INTO dbo.l VALUES (4, N'd')");
            Thread.sleep(1_000);
            st.execute("INSERT INTO dbo.l VALUES (6, N'f')");
            st.execute("EXEC sys.sp_cdc_change_job @job_type = 'cleanup', @retention = 1");
            Thread.sleep(70_000);
            st.execute("INSERT INTO dbo.l VALUES (5, N'e')");
            Thread.sleep(8_000);   // captured
            st.execute("EXEC msdb.dbo.sp_start_job N'cdc.lost_cleanup'");
        }
        waitFor(() -> {
            try (Connection c = sa("lost"); Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM cdc.dbo_l_CT WHERE id IN (3, 4)")) {
                rs.next();
                return rs.getInt(1) == 0;
            }
        }, Duration.ofSeconds(60), "cleanup", log);
        Process b = arus(log, "run", f.toString(), "--checkpoints", chk.toString(), "--restore", "latest");
        assertTrue(b.waitFor(180, TimeUnit.SECONDS), "the restored pipeline did not stop");
        String out = Files.readString(log);
        assertEquals(4, b.exitValue(), out);
        assertTrue(out.contains("SOURCE_LOST") && out.contains("cleanup job"), out);
    }
    /**
     * A checkpoint in the middle of a snapshot chunk (roadmap M1.5 finding 22): the chunk's rows reach the target
     * together or not at all, and rows deleted at the source while the pipeline is down do not survive the restore.
     */
    @Test
    void deleteAfterACheckpointInTheMiddleOfAChunk() throws Exception {
        Path f = pipeline("ms-half", msSource("half", "dbo.half"), PG_SINK + "  max_buffered_rows: 500\n");
        Files.writeString(f, Files.readString(f).replace("checkpoint_interval: 2s", "checkpoint_interval: 1s"));
        Path log = work.resolve("ms-half.log"), chk = work.resolve("chk-ms-half");
        Process a = arus(log, "run", f.toString(), "--checkpoints", chk.toString());
        try {
            waitFor(() -> hasCheckpoint(chk) && ReplicationE2ETest.count(pg("ms_replica"), "public.half") > 0,
                    Duration.ofSeconds(180), "committed rows", log);
        } finally {
            a.destroyForcibly().waitFor();
        }
        long committed = ReplicationE2ETest.count(pg("ms_replica"), "public.half");
        System.out.printf("killed -9 with %d of %d rows of the chunk committed%n", committed, HALF);
        assertEquals(HALF, committed, "a checkpoint committed part of a chunk");
        try (Connection c = ms("half"); Statement st = c.createStatement()) {
            st.execute("DELETE FROM dbo.half WHERE id % 97 = 1");
            st.execute("UPDATE dbo.half SET v = 1 WHERE id % 89 = 0");
        }
        long updated = java.util.stream.LongStream.rangeClosed(1, HALF).filter(i -> i % 89 == 0 && i % 97 != 1).count();
        // captured before the restore, so the chunk read again has watermarks above the deletes
        waitFor(() -> {
            try (Connection c = sa("half"); Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM cdc.dbo_half_CT WHERE __$operation = 4")) {
                rs.next();
                return rs.getInt(1) == updated;
            }
        }, Duration.ofSeconds(60), "deletes and updates captured", log);
        Process b = arus(log, "run", f.toString(), "--checkpoints", chk.toString(), "--restore", "latest");
        String q = "SELECT id, v FROM %s ORDER BY id";
        try {
            waitFor(() -> {
                try (Connection s = ms("half"); Connection t = pg("ms_replica")) {
                    return compare("half", rows(s, q.formatted("dbo.half")), rows(t, q.formatted("public.half"))).isEmpty();
                }
            }, Duration.ofSeconds(180), "target equal to the source", log);
        } finally {
            b.destroy();
            b.waitFor(30, TimeUnit.SECONDS);
        }
    }
}
