package dev.arus.testkit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Replication end to end (spec §5.8, test kit §5.7): PostgreSQL → PostgreSQL and PostgreSQL → MySQL through the
 * {@code arus} CLI running as its own process, while a workload inserts, updates and deletes at the source.
 *
 * The pipelines are killed with SIGKILL in the middle of the snapshot, right after their first checkpoint,
 * and restarted from the latest checkpoint with the sink rescaled from 1 to 3. The targets must end up equal
 * to the source, row for row.
 */
class ReplicationE2ETest {
    static final String PG = "jdbc:postgresql://127.0.0.1:55510/";
    static final String MY = "jdbc:mysql://127.0.0.1:55511/replica";
    static final String USER = "arus", PASSWORD = "arus";
    static final int ORDERS = 20_000;
    static final Path ROOT = Path.of(System.getProperty("user.dir")).getParent();
    static final Path JAR = ROOT.resolve("arus-cli/target/arus.jar");
    static Path work;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        work = Files.createTempDirectory("arus-e2e");
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_e2e%'");
            st.execute("DROP DATABASE IF EXISTS shop WITH (FORCE)");
            st.execute("DROP DATABASE IF EXISTS replica WITH (FORCE)");
            st.execute("CREATE DATABASE shop");
            st.execute("CREATE DATABASE replica");
        }
        String orders = "CREATE TABLE public.orders (id bigint PRIMARY KEY, customer text NOT NULL, amount numeric(12,2), "
                + "status text, paid boolean, day date, created_at timestamptz(6) NOT NULL, attrs jsonb)";
        String items = "CREATE TABLE public.order_items (order_id bigint, line int, sku text, qty int NOT NULL, "
                + "PRIMARY KEY (order_id, line))";
        for (String db : List.of("shop", "replica"))
            try (Connection c = pg(db); Statement st = c.createStatement()) {
                st.execute(orders);
                st.execute(items);
            }
        try (Connection c = pg("replica"); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE public.lossy (id bigint PRIMARY KEY, customer text NOT NULL, amount numeric(12,1), "
                    + "status text, paid boolean, day date, created_at timestamptz(6) NOT NULL, attrs jsonb)");
        }
        try (Connection c = my(); Statement st = c.createStatement()) {
            st.execute("DROP TABLE IF EXISTS orders, order_items");
            st.execute("CREATE TABLE orders (id bigint PRIMARY KEY, customer varchar(200) NOT NULL, amount decimal(12,2), "
                    + "status varchar(50), paid tinyint(1), day date, created_at timestamp(6) NOT NULL, attrs json)");
            st.execute("CREATE TABLE order_items (order_id bigint, line int, sku varchar(100), qty int NOT NULL, "
                    + "PRIMARY KEY (order_id, line))");
        }
        try (Connection c = pg("shop"); Statement st = c.createStatement()) {
            st.execute("INSERT INTO orders SELECT g, 'customer-' || (g % 997), (g % 10000) / 100.0, 'new', g % 3 = 0, "
                    + "date '2026-01-01' + (g % 300), timestamptz '2026-01-01 00:00:00+00' + g * interval '1.000001 second', "
                    + "jsonb_build_object('src', CASE WHEN g % 2 = 0 THEN 'web' ELSE 'app' END) "
                    + "FROM generate_series(1, " + ORDERS + ") g");
            st.execute("INSERT INTO order_items SELECT g, l, 'SKU-' || ((g * l) % 500), l FROM generate_series(1, "
                    + ORDERS + ") g, generate_series(1, 2) l");
        }
    }

    static Connection pg(String db) throws SQLException { return DriverManager.getConnection(PG + db, USER, PASSWORD); }

    static Connection my() throws SQLException { return DriverManager.getConnection(MY, USER, PASSWORD); }

    static Path pipeline(String name, String slot, String sinkUrl, String mapping, String extra) throws IOException {
        String yaml = """
                pipeline: %s@1
                runtime: { parallelism: 1, checkpoint_interval: 2s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: shop
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [public.orders, public.order_items]
                  operations: [snapshot, insert, update, delete]
                  snapshot: { mode: initial }
                  slot: { name: %s }
                  chunk_size: 1000
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: %s
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  on_delete: delete
                  batch_size: 500
                %s%s""".formatted(name, slot, sinkUrl, mapping, extra);
        Path f = work.resolve(name + ".yaml");
        Files.writeString(f, yaml);
        return f;
    }

    static Process arus(Path log, String... args) throws IOException {
        List<String> cmd = new ArrayList<>(List.of("java", "-Xmx1g", "-jar", JAR.toString()));
        cmd.addAll(List.of(args));
        ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(
                ProcessBuilder.Redirect.appendTo(log.toFile()));
        pb.environment().put("E2E_DB_PASSWORD", PASSWORD);
        return pb.start();
    }

    @Test
    void validateRejectsLossyTargetAndMissingSecret() throws Exception {
        Path f = pipeline("lossy", "arus_e2e_lossy", PG + "replica", "  table_mapping: { public.orders: public.lossy }\n", "");
        Path log = work.resolve("lossy.log");
        Process p = arus(log, "validate", f.toString());
        assertEquals(1, p.waitFor(), Files.readString(log));
        String out = Files.readString(log);
        assertTrue(out.contains("amount: DECIMAL(12, 2) does not fit numeric"), out);

        ProcessBuilder pb = new ProcessBuilder("java", "-jar", JAR.toString(), "validate", f.toString())
                .redirectErrorStream(true);
        pb.environment().remove("E2E_DB_PASSWORD");
        Process q = pb.start();
        String o = new String(q.getInputStream().readAllBytes());
        assertEquals(1, q.waitFor(), o);
        assertTrue(o.contains("${env:E2E_DB_PASSWORD} is not set"), o);
        assertTrue(!o.contains(PASSWORD + "@") && !o.toLowerCase().contains("password=" + PASSWORD), "secret in output: " + o);
    }

    @Test
    void replicatesThroughKillRestoreAndRescale() throws Exception {
        Path toPg = pipeline("e2e-pg", "arus_e2e_pg", PG + "replica", "", "");
        Path toMy = pipeline("e2e-my", "arus_e2e_my", MY,
                "  table_mapping: { public.orders: replica.orders, public.order_items: replica.order_items }\n", "");
        for (Path f : List.of(toPg, toMy)) {
            Process v = arus(work.resolve("validate.log"), "validate", f.toString());
            assertEquals(0, v.waitFor(), Files.readString(work.resolve("validate.log")));
        }
        Path chkPg = work.resolve("chk-pg"), chkMy = work.resolve("chk-my");
        Path logPg = work.resolve("e2e-pg.log"), logMy = work.resolve("e2e-my.log");

        Workload w = new Workload();
        Thread wt = new Thread(w, "workload");
        Process a = arus(logPg, "run", toPg.toString(), "--checkpoints", chkPg.toString());
        Process b = arus(logMy, "run", toMy.toString(), "--checkpoints", chkMy.toString());
        wt.start();

        // Kill in the middle of the snapshot, as soon as both pipelines have a completed checkpoint.
        waitFor(() -> hasCheckpoint(chkPg) && hasCheckpoint(chkMy), Duration.ofSeconds(120), "first checkpoints",
                logPg, logMy);
        long copiedPg = count(pg("replica"), "public.orders"), copiedMy = count(my(), "orders");
        boolean kill = !"false".equals(System.getProperty("e2e.kill"));
        if (kill) {
            a.destroyForcibly().waitFor();
            b.destroyForcibly().waitFor();
            System.out.printf("killed -9 after first checkpoint: target orders pg=%d mysql=%d of %d snapshot rows%n",
                    copiedPg, copiedMy, ORDERS);
            Thread.sleep(5_000);   // the workload keeps changing the source while the pipelines are down
            a = arus(logPg, "run", toPg.toString(), "--checkpoints", chkPg.toString(), "--restore", "latest", "--parallelism", "3");
            b = arus(logMy, "run", toMy.toString(), "--checkpoints", chkMy.toString(), "--restore", "latest", "--parallelism", "3");
        }
        Thread.sleep(20_000);
        w.stop.set(true);
        wt.join();
        System.out.printf("workload: %d inserts, %d updates (%d repeated in one transaction), %d deletes, %d item updates%n",
                w.inserts.get(), w.updates.get(), w.repeated.get(), w.deletes.get(), w.itemUpdates.get());

        try {
            waitFor(() -> diff("pg", pg("replica"), false).isEmpty() && diff("mysql", my(), true).isEmpty(),
                    Duration.ofSeconds(180), "targets equal to the source", logPg, logMy);
        } finally {
            a.destroy();
            b.destroy();
            a.waitFor(30, TimeUnit.SECONDS);
            b.waitFor(30, TimeUnit.SECONDS);
        }
        String restored = Files.readString(logPg);
        if (kill) assertTrue(restored.contains("restored from") && restored.contains("parallelism 3"), restored);
        assertEquals(List.of(), diff("pg", pg("replica"), false));
        assertEquals(List.of(), diff("mysql", my(), true));
        System.out.printf("equal: %d orders, %d items in source, PostgreSQL target and MySQL target%n",
                count(pg("shop"), "public.orders"), count(pg("shop"), "public.order_items"));
    }

    // ------------------------------------------------------------------ workload

    static final class Workload implements Runnable {
        final AtomicBoolean stop = new AtomicBoolean();
        final AtomicLong inserts = new AtomicLong(), updates = new AtomicLong(), repeated = new AtomicLong(),
                deletes = new AtomicLong(), itemUpdates = new AtomicLong();

        @Override
        public void run() {
            Random r = new Random(42);
            long next = ORDERS + 1;
            try (Connection c = pg("shop"); Statement st = c.createStatement()) {
                while (!stop.get()) {
                    int op = r.nextInt(100);
                    long id = 1 + r.nextInt((int) next - 1);
                    if (op < 35) {
                        long n = next++;
                        st.execute("INSERT INTO orders VALUES (" + n + ", 'new-" + n + "', " + (n % 5000) / 10.0
                                + ", 'new', false, current_date, clock_timestamp(), '{\"src\": \"api\"}')");
                        st.execute("INSERT INTO order_items VALUES (" + n + ", 1, 'SKU-N', 1), (" + n + ", 2, 'SKU-M', 2)");
                        inserts.incrementAndGet();
                    } else if (op < 60) {
                        st.execute("UPDATE orders SET amount = amount + 1.25, status = 'paid', paid = true WHERE id = " + id);
                        updates.incrementAndGet();
                    } else if (op < 70) {
                        // several changes of one row in one transaction: only the last may survive in the target
                        c.setAutoCommit(false);
                        for (int k = 1; k <= 4; k++) st.execute("UPDATE orders SET status = 'step-" + k + "' WHERE id = " + id);
                        c.commit();
                        c.setAutoCommit(true);
                        repeated.incrementAndGet();
                    } else if (op < 85) {
                        st.execute("DELETE FROM order_items WHERE order_id = " + id);
                        st.execute("DELETE FROM orders WHERE id = " + id);
                        deletes.incrementAndGet();
                    } else {
                        st.execute("UPDATE order_items SET qty = qty + 1 WHERE order_id = " + id + " AND line = 1");
                        itemUpdates.incrementAndGet();
                    }
                    Thread.sleep(3);
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    // ------------------------------------------------------------------ comparison

    static final String SRC_ORDERS = "SELECT id, customer, amount::text, status, paid, day::text, "
            + "(extract(epoch FROM created_at) * 1000000)::bigint, attrs->>'src' FROM public.orders ORDER BY id";
    static final String SRC_ITEMS = "SELECT order_id, line, sku, qty FROM public.order_items ORDER BY order_id, line";
    static final String MY_ORDERS = "SELECT id, customer, CAST(amount AS CHAR), status, paid, CAST(day AS CHAR), "
            + "CAST(UNIX_TIMESTAMP(created_at) * 1000000 AS SIGNED), JSON_UNQUOTE(JSON_EXTRACT(attrs, '$.src')) "
            + "FROM orders ORDER BY id";
    static final String MY_ITEMS = "SELECT order_id, line, sku, qty FROM order_items ORDER BY order_id, line";

    /** Differences between source and target, as human-readable lines; empty when equal. */
    static List<String> diff(String name, Connection target, boolean mysql) throws SQLException {
        try (Connection src = pg("shop"); target) {
            List<String> out = new ArrayList<>();
            out.addAll(compare(name + " orders", rows(src, SRC_ORDERS), rows(target, mysql ? MY_ORDERS : SRC_ORDERS)));
            out.addAll(compare(name + " items", rows(src, SRC_ITEMS), rows(target, mysql ? MY_ITEMS : SRC_ITEMS)));
            return out;
        }
    }

    static List<String> compare(String what, Map<String, String> src, Map<String, String> dst) {
        int missing = 0, extra = 0, different = 0;
        String example = null;
        for (var e : src.entrySet()) {
            String d = dst.get(e.getKey());
            if (d == null) missing++;
            else if (!d.equals(e.getValue())) {
                different++;
                if (example == null) example = e.getValue() + " != " + d;
            }
        }
        for (String k : dst.keySet()) if (!src.containsKey(k)) extra++;
        if (missing + extra + different == 0) return List.of();
        return List.of(what + ": " + missing + " missing, " + extra + " extra, " + different + " different"
                + (example == null ? "" : " (e.g. " + example + ")"));
    }

    /** key (first column, or first two for items) → canonical row text. */
    static Map<String, String> rows(Connection c, String sql) throws SQLException {
        Map<String, String> m = new HashMap<>();
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            int n = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                StringBuilder b = new StringBuilder();
                for (int i = 1; i <= n; i++) {
                    Object o = rs.getObject(i);
                    b.append(o instanceof Boolean x ? (x ? "1" : "0") : String.valueOf(o)).append('|');
                }
                String key = rs.getString(1) + (sql.contains("order_items") ? "/" + rs.getString(2) : "");
                m.put(key, b.toString());
            }
        }
        return m;
    }

    static long count(Connection c, String table) throws SQLException {
        try (c; Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT count(*) FROM " + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    static boolean hasCheckpoint(Path dir) {
        if (!Files.isDirectory(dir)) return false;
        try (Stream<Path> s = Files.walk(dir, 3)) {
            return s.anyMatch(p -> p.getFileName().toString().equals("_metadata"));
        } catch (IOException e) {
            return false;
        }
    }

    interface Check { boolean ok() throws Exception; }

    static void waitFor(Check check, Duration timeout, String what, Path... logs) throws Exception {
        long end = System.nanoTime() + timeout.toNanos();
        Exception last = null;
        while (System.nanoTime() < end) {
            try {
                if (check.ok()) return;
                last = null;
            } catch (Exception e) {
                last = e;
            }
            Thread.sleep(1000);
        }
        StringBuilder b = new StringBuilder("timed out waiting for " + what);
        if (last != null) b.append(": ").append(last);
        if (what.startsWith("targets")) {
            b.append("\n").append(diff("pg", pg("replica"), false)).append("\n").append(diff("mysql", my(), true));
        }
        for (Path l : logs) {
            List<String> lines = Files.exists(l) ? Files.readAllLines(l) : List.of();
            b.append("\n--- ").append(l.getFileName()).append(" (tail)\n")
                    .append(String.join("\n", lines.subList(Math.max(0, lines.size() - 40), lines.size())));
        }
        throw new AssertionError(b.toString());
    }
}
