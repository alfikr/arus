package dev.arus.testkit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import org.junit.jupiter.api.AfterAll;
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
    static final int CUSTOMERS = 2_000;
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
                    + "status varchar(10), paid boolean, day date, created_at timestamptz(6) NOT NULL, attrs jsonb)");
        }
        try (Connection c = my(); Statement st = c.createStatement()) {
            st.execute("DROP TABLE IF EXISTS orders, order_items");
            // the source columns are text: unbounded, so only (medium|long)text holds every value (varchar(n) is lossy)
            st.execute("CREATE TABLE orders (id bigint PRIMARY KEY, customer mediumtext NOT NULL, amount decimal(12,2), "
                    + "status mediumtext, paid tinyint(1), day date, created_at timestamp(6) NOT NULL, attrs json)");
            st.execute("CREATE TABLE order_items (order_id bigint, line int, sku mediumtext, qty int NOT NULL, "
                    + "PRIMARY KEY (order_id, line))");
        }
        try (Connection c = pg("shop"); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE public.customers (id bigint PRIMARY KEY, nik text NOT NULL, card text, email text, "
                    + "phone text, password text, complaint text)");
            st.execute("INSERT INTO customers SELECT g, '3201' || lpad((g % 500)::text, 12, '0'), "
                    + "CASE WHEN g % 2 = 0 THEN '4111111111111111' ELSE '5500000000000004' END, 'user' || g || '@contoh.co.id', "
                    + "'0812' || lpad(g::text, 8, '0'), 'secret-' || g, "
                    + "'Kartu saya 4111 1111 1111 1111 diblokir, hubungi 0812' || lpad(g::text, 8, '0') "
                    + "FROM generate_series(1, " + CUSTOMERS + ") g");
            // primary key is a protected column: rows are matched by its deterministic ciphertext
            st.execute("CREATE TABLE public.members (nik text PRIMARY KEY, name text NOT NULL)");
            st.execute("INSERT INTO members SELECT '3301' || lpad(g::text, 12, '0'), 'member-' || g FROM generate_series(1, 300) g");
        }
        try (Connection c = pg("replica"); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE public.customers (id bigint PRIMARY KEY, nik bytea NOT NULL, card text, email bytea, "
                    + "phone bytea, complaint text, card_bin text)");
            st.execute("CREATE TABLE public.members (nik bytea PRIMARY KEY, name text NOT NULL)");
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

    /** Slots hold WAL in the shared test database and count against max_replication_slots. */
    @AfterAll
    static void dropSlots() throws Exception {
        if (work == null) return;
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                    + "WHERE slot_name LIKE 'arus_e2e%' AND NOT active");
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

    static Process arus(Path log, String... args) throws IOException { return arusWithHeap(log, "1g", args); }

    static Process arusWithHeap(Path log, String heap, String... args) throws IOException {
        return arusWithJvm(log, heap, List.of(), args);
    }

    /** With more JVM options, e.g. a flight recording. */
    static Process arusWithJvm(Path log, String heap, List<String> jvm, String... args) throws IOException {
        List<String> cmd = new ArrayList<>(List.of("java", "-Xmx" + heap, "-XX:+ExitOnOutOfMemoryError"));
        cmd.addAll(jvm);
        cmd.addAll(List.of("-jar", JAR.toString()));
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
        assertTrue(out.contains("status: STRING does not fit varchar (STRING(10))"), out);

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

    static final String PROTECT = """
              protect:
                key: ${file:%s}
                fields:
                  nik: deterministic
                  card: randomized
                  email: randomized
                  phone: token
                  password: drop
                  complaint: redact
                derive:
                  card_bin: "SUBSTRING(card FROM 1 FOR 6)"
            """;

    static Path protectedPipeline(String name, String slot, String sinkExtra) throws Exception {
        Path key = work.resolve("pii-key.json");
        if (!Files.exists(key)) {
            Process k = new ProcessBuilder("java", "-jar", JAR.toString(), "keygen").redirectOutput(key.toFile()).start();
            assertEquals(0, k.waitFor());
        }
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
                  tables: [public.customers, public.members]
                  operations: [snapshot, insert, update, delete]
                  snapshot: { mode: initial }
                  slot: { name: %s }
                %s
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: %s
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                %s""".formatted(name, slot, PROTECT.formatted(key).stripTrailing(), PG + "replica", sinkExtra);
        Path f = work.resolve(name + ".yaml");
        Files.writeString(f, yaml);
        return f;
    }

    @Test
    void protectsFieldsFromSourceToSink() throws Exception {
        // decrypt of a token and loosening a catalog mark are refused before any job exists
        Path bad = protectedPipeline("protect-bad", "arus_e2e_bad", "  decrypt: [card, phone]\n");
        Path catalog = work.resolve("catalog.yaml");
        Files.writeString(catalog, "public.customers:\n  nik: token\n");   // the pipeline says deterministic: looser
        Process v = arus(work.resolve("protect-bad.log"), "validate", bad.toString());
        assertEquals(1, v.waitFor());
        String out = Files.readString(work.resolve("protect-bad.log"));
        assertTrue(out.contains("public.customers.phone is token, which cannot be decrypted"), out);
        Process v2 = arus(work.resolve("protect-loose.log"), "validate", bad.toString(), "--catalog", catalog.toString());
        assertEquals(1, v2.waitFor());
        out = Files.readString(work.resolve("protect-loose.log"));
        assertTrue(out.contains("the catalog marks public.customers.nik as token; a pipeline may only tighten"), out);

        Path f = protectedPipeline("protect", "arus_e2e_protect", "  decrypt: [card]\n");
        Path log = work.resolve("protect.log"), chk = work.resolve("chk-protect");
        Process val = arus(log, "validate", f.toString());
        assertEquals(0, val.waitFor(), Files.readString(log));
        assertTrue(Files.readString(log).contains("protected public.customers.card: randomized, decrypted at the sink"));
        Process a = arus(log, "run", f.toString(), "--checkpoints", chk.toString());
        try {
            waitFor(() -> count(pg("replica"), "public.customers") == CUSTOMERS, Duration.ofSeconds(120), "protected snapshot", log);
            try (Connection c = pg("shop"); Statement st = c.createStatement()) {
                st.execute("UPDATE customers SET card = '5500000000000004', complaint = 'email saya budi' || id || '@mail.co' WHERE id <= 100");
                st.execute("INSERT INTO customers VALUES (900001, '3201000000000001', '4111111111111111', 'baru@contoh.co.id', "
                        + "'081299990000', 'pw', 'tidak ada data pribadi')");
                st.execute("DELETE FROM customers WHERE id BETWEEN 101 AND 105");
                st.execute("UPDATE members SET name = name || '-renamed' WHERE nik <= '3301000000000050'");
                st.execute("DELETE FROM members WHERE nik > '3301000000000290'");
            }
            waitFor(() -> protectedDiff().isEmpty(), Duration.ofSeconds(120), "protected target equal to the source", log);
            waitFor(() -> hasCheckpoint(chk), Duration.ofSeconds(30), "a checkpoint", log);
        } finally {
            a.destroy();
            a.waitFor(30, TimeUnit.SECONDS);
        }
        assertEquals(List.of(), protectedDiff());
        assertFalse(Files.readString(log).contains("not DRBG"), "the CLI must run with DRBG");

        // deterministic: one ciphertext per NIK, different NIKs differ; token: 37 bytes
        Map<String, java.util.Set<String>> cipherByNik = new HashMap<>();
        Map<Long, String> nikById = new HashMap<>();
        try (Connection c = pg("shop"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT id, nik FROM customers")) {
            while (rs.next()) nikById.put(rs.getLong(1), rs.getString(2));
        }
        try (Connection c = pg("replica"); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, nik, length(phone), length(email), email FROM customers")) {
            java.util.Set<String> emails = new java.util.HashSet<>();
            while (rs.next()) {
                cipherByNik.computeIfAbsent(nikById.get(rs.getLong(1)), k -> new java.util.HashSet<>())
                        .add(java.util.HexFormat.of().formatHex(rs.getBytes(2)));
                assertEquals(37, rs.getInt(3), "token length");
                assertTrue(rs.getInt(4) > 45, "randomized ciphertext");
                emails.add(java.util.HexFormat.of().formatHex(rs.getBytes(5)));
            }
            assertTrue(emails.size() > CUSTOMERS - 10, "randomized emails are all different");
        }
        assertTrue(cipherByNik.values().stream().allMatch(x -> x.size() == 1), "deterministic: one ciphertext per NIK");
        assertEquals(cipherByNik.size(), cipherByNik.values().stream().flatMap(java.util.Set::stream).distinct().count(),
                "different NIKs, different ciphertext");

        // no plaintext of a protected field in the checkpoint files, also not the decrypted card
        List<String> samples = new ArrayList<>(List.of("4111111111111111", "5500000000000004", "secret-17", "3201000000000001"));
        for (int i = 1; i <= 40; i++) {
            samples.add("3201" + String.format("%012d", i));
            samples.add("user" + i + "@contoh.co.id");
            samples.add("0812" + String.format("%08d", i));
        }
        List<Path> files;
        try (Stream<Path> w = Files.walk(chk)) {
            files = w.filter(Files::isRegularFile).toList();
        }
        long bytes = 0;
        boolean holdsRecords = false;
        for (Path p : files) {
            String content = new String(Files.readAllBytes(p), java.nio.charset.StandardCharsets.ISO_8859_1);
            bytes += content.length();
            holdsRecords |= content.contains("diblokir, hubungi [PHONE]");
            for (String x : samples) assertFalse(content.contains(x), x + " in checkpoint file " + p);
        }
        // control: the checkpoints do hold records (the redacted text is readable), so the absence above means something
        assertTrue(holdsRecords, "no record found in the checkpoints at all");
        System.out.printf("protected: %d customers equal; %d checkpoint files, %d bytes, none holds plaintext of %d samples%n",
                CUSTOMERS + 1 - 5, files.size(), bytes, samples.size());
    }

    /** Source vs protected target: card decrypted, complaint redacted, card_bin derived, row set equal. */
    static List<String> protectedDiff() throws SQLException {
        Map<String, String> src = new HashMap<>(), dst = new HashMap<>();
        try (Connection c = pg("shop"); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, card, complaint FROM customers")) {
            while (rs.next()) {
                String card = rs.getString(2), complaint = rs.getString(3);
                String redacted = complaint
                        .replaceAll("budi[0-9]+@mail\\.co", "[EMAIL]")
                        .replace("4111 1111 1111 1111", "[CARD]")
                        .replaceAll("0812[0-9]{8}", "[PHONE]");
                src.put(rs.getString(1), card + "|" + redacted + "|" + card.substring(0, 6));
            }
        }
        try (Connection c = pg("replica"); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, card, complaint, card_bin FROM customers")) {
            while (rs.next()) dst.put(rs.getString(1), rs.getString(2) + "|" + rs.getString(3) + "|" + rs.getString(4));
        }
        List<String> out = new ArrayList<>(compare("customers", src, dst));
        // members: the key is ciphertext, so compare the multiset of names (an update must not add a row)
        Map<String, String> ms = new HashMap<>(), md = new HashMap<>();
        try (Connection c = pg("shop"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT name FROM members")) {
            while (rs.next()) ms.put(rs.getString(1), "");
        }
        try (Connection c = pg("replica"); Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT name FROM members")) {
            while (rs.next()) md.put(rs.getString(1), "");
        }
        out.addAll(compare("members", ms, md));
        return out;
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

    // ------------------------------------------------------------------ transform nodes (M1.3)

    static final int PAYMENTS = 3_000;

    static Path transformPipeline(String name, String slot, String nodes) throws IOException {
        String yaml = """
                pipeline: %s@1
                runtime: { parallelism: 2, checkpoint_interval: 2s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: shop
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [public.payments]
                  operations: [snapshot, insert, update, delete]
                  snapshot: { mode: initial }
                  slot: { name: %s }
                nodes:
                %s
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: %s
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  table_mapping: { public.payments: public.payments_out }
                """.formatted(name, slot, nodes.stripTrailing(), PG + "replica");
        Path f = work.resolve(name + ".yaml");
        Files.writeString(f, yaml);
        return f;
    }

    static final String NODES = """
              - id: not-void
                type: filter
                where: "status <> 'void'"
              - id: shape
                type: map
                set: { customer: "UPPER(customer)", unit: "amount / qty" }
                drop: [qty]
              - id: fit
                type: schema_cast
                casts: { amount: "DECIMAL(12, 1)" }
            """;

    /** What the target must hold, computed by PostgreSQL from the source: the nodes' meaning, written in SQL. */
    static final String EXPECTED_PAYMENTS = "SELECT id, upper(customer), round(amount, 1)::text, status, "
            + "CASE WHEN qty = 0 THEN NULL ELSE round(amount / qty, 13)::text END FROM public.payments "
            + "WHERE status <> 'void' ORDER BY id";
    static final String TARGET_PAYMENTS = "SELECT id, customer, amount::text, status, unit::text FROM public.payments_out ORDER BY id";

    @Test
    void transformsOnTheWay() throws Exception {
        try (Connection c = pg("shop"); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE public.payments (id bigint PRIMARY KEY, customer text NOT NULL, amount numeric(12,2) NOT NULL, "
                    + "qty int NOT NULL, status text NOT NULL)");
            st.execute("INSERT INTO payments SELECT g, 'cust-' || (g % 97), (g * 137 % 1000000) / 100.0, 1 + g % 5, "
                    + "CASE WHEN g % 10 = 0 THEN 'void' ELSE 'ok' END FROM generate_series(1, " + PAYMENTS + ") g");
        }
        try (Connection c = pg("replica"); Statement st = c.createStatement()) {
            // amount numeric(12,1) needs the schema_cast; unit is DECIMAL(23, 13) as Flink derives amount / qty
            st.execute("CREATE TABLE public.payments_out (id bigint PRIMARY KEY, customer text NOT NULL, amount numeric(12,1), "
                    + "status text NOT NULL, unit numeric(23,13))");
        }
        // refused before any job: the key cannot be dropped; without the cast the target is lossy
        Path bad = transformPipeline("transform-bad", "arus_e2e_tbad", NODES.replace("drop: [qty]", "drop: [qty, id]"));
        Path badLog = work.resolve("transform-bad.log");
        assertEquals(1, arus(badLog, "validate", bad.toString()).waitFor(), Files.readString(badLog));
        assertTrue(Files.readString(badLog).contains("id is part of the primary key"), Files.readString(badLog));
        Path noCast = transformPipeline("transform-nocast", "arus_e2e_tnc", NODES.substring(0, NODES.indexOf("  - id: fit")));
        Path ncLog = work.resolve("transform-nocast.log");
        assertEquals(1, arus(ncLog, "validate", noCast.toString()).waitFor(), Files.readString(ncLog));
        assertTrue(Files.readString(ncLog).contains("does not fit numeric"), Files.readString(ncLog));

        Path f = transformPipeline("transform", "arus_e2e_transform", NODES);
        Path log = work.resolve("transform.log");
        assertEquals(0, arus(log, "validate", f.toString()).waitFor(), Files.readString(log));
        Process a = arus(log, "run", f.toString(), "--checkpoints", work.resolve("chk-transform").toString());
        try {
            long expected = PAYMENTS - PAYMENTS / 10;
            waitFor(() -> count(pg("replica"), "public.payments_out") == expected, Duration.ofSeconds(120),
                    "snapshot through the nodes", log);
            try (Connection c = pg("shop"); Statement st = c.createStatement()) {
                st.execute("UPDATE payments SET status = 'void' WHERE id BETWEEN 1 AND 50");        // leave: DELETE in target
                st.execute("UPDATE payments SET status = 'ok', amount = amount + 0.05 WHERE id IN (10, 20, 30)"); // enter
                st.execute("UPDATE payments SET qty = 0 WHERE id = 101");                          // division by zero → NULL
                st.execute("UPDATE payments SET amount = 0.04 WHERE id = 102");                     // rounds to 0.0
                st.execute("DELETE FROM payments WHERE id IN (103, 110)");                          // 110 was void: absent
                st.execute("INSERT INTO payments VALUES (5001, 'new', 12.35, 2, 'ok'), (5002, 'new', 1.00, 1, 'void')");
            }
            waitFor(() -> transformDiff().isEmpty(), Duration.ofSeconds(120), "transformed target equal to the source", log);
        } finally {
            a.destroy();
            a.waitFor(30, TimeUnit.SECONDS);
        }
        assertEquals(List.of(), transformDiff());
        try (Connection c = pg("replica"); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT amount::text, unit::text, customer FROM payments_out WHERE id IN (101, 5001) ORDER BY id")) {
            rs.next();
            assertNull(rs.getString(2), "qty 0: the expression error gives NULL");
            rs.next();
            assertEquals("12.4", rs.getString(1), "HALF_UP to DECIMAL(12, 1)");
            assertEquals("6.1750000000000", rs.getString(2));
            assertEquals("NEW", rs.getString(3));
        }
        System.out.printf("transformed: %d of %d source rows in the target%n", count(pg("replica"), "public.payments_out"),
                count(pg("shop"), "public.payments"));
    }

    static List<String> transformDiff() throws SQLException {
        try (Connection src = pg("shop"); Connection dst = pg("replica")) {
            return compare("payments", rows(src, EXPECTED_PAYMENTS), rows(dst, TARGET_PAYMENTS));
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
