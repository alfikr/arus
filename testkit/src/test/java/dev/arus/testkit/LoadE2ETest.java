package dev.arus.testkit;

import static dev.arus.testkit.OperationsE2ETest.metric;
import static dev.arus.testkit.OperationsE2ETest.scrape;
import static dev.arus.testkit.ReplicationE2ETest.JAR;
import static dev.arus.testkit.ReplicationE2ETest.arusWithJvm;
import static dev.arus.testkit.ReplicationE2ETest.hasCheckpoint;
import static dev.arus.testkit.ReplicationE2ETest.pg;
import static dev.arus.testkit.ReplicationE2ETest.USER;
import static dev.arus.testkit.ReplicationE2ETest.PASSWORD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Initial load of a wide table (50 columns) from PostgreSQL to PostgreSQL with a small heap and a bounded sink
 * buffer ({@code max_buffered_rows}): changes during the snapshot, kill -9 once batches were spilled, restore, and at
 * the end the target equals the source (row count and a checksum over every column). It also measures: rows per
 * second, peak heap and resident memory of the pipeline process, checkpoint size, WAL held by the slot, and changes
 * spilled. It also follows the snapshot progress events ({@code --events}): the percentage only rises, also across the
 * restore, a remaining time is estimated, and {@code arus.snapshot.completed} comes once, with every chunk finished.
 *
 * Small by default, so it runs with the other end-to-end tests, yet large enough that the snapshot spans several
 * checkpoints (the target grows only when one completes) and the kill lands in the middle of it. As a load test:
 * {@code -Dload.rows=5000000 -Dload.heap=512m -Dload.maxBuffered=20000 -Dload.parallelism=2 -Dload.interval=10s}.
 * {@code -Dload.maxBuffered=0} turns the bound off (to see what the heap does without it); {@code -Dload.kill=false}
 * skips the kill. Uses its own databases {@code ld_src} and {@code ld_dst}. For measurements:
 * {@code -Dload.targetPort=55512} puts {@code ld_dst} on a second PostgreSQL ({@code docker compose --profile load},
 * service {@code postgres-target}), so source and target do not share a server and the slot holds only the source's
 * WAL; {@code -Dload.jfr=FILE} records the pipeline process with Java Flight Recorder (each process its own file);
 * {@code -Dload.urlParams=?k=v} is appended to the sink URL; {@code -Dload.bulk=batch} writes row by row. Results: docs/roadmap.md, M1.5 finding 17.
 */
class LoadE2ETest {
    static final int ROWS = Integer.getInteger("load.rows", 200_000);
    static final String HEAP = System.getProperty("load.heap", "512m");
    static final int MAX_BUFFERED = Integer.getInteger("load.maxBuffered", 5_000);
    static final int PARALLELISM = Integer.getInteger("load.parallelism", 2);
    static final String INTERVAL = System.getProperty("load.interval", "2s");
    static final boolean KILL = !"false".equals(System.getProperty("load.kill"));
    static final int METRICS = 19261;
    static final int TARGET_PORT = Integer.getInteger("load.targetPort", 55510);
    static final String JFR = System.getProperty("load.jfr");
    /** Appended to the sink URL, e.g. {@code ?reWriteBatchedInserts=false} to compare. */
    static final String URL_PARAMS = System.getProperty("load.urlParams", "");
    /** {@code bulk_write} of the sink: copy (the PostgreSQL default) or batch. */
    static final String BULK = System.getProperty("load.bulk");
    static int jfrRuns;
    /** About 20 chunks for the default size, so the progress moves in steps; 20000 rows a chunk at most. */
    static final int CHUNK = Math.max(1_000, Math.min(20_000, ROWS / 20));
    static Path work;

    /** 49 columns besides the key: text, varchar, integer, bigint, numeric, timestamptz, date, boolean. */
    static final List<String[]> COLUMNS = new ArrayList<>();
    static {
        add("txt", 10, "text", "md5(g::text || '%d')");
        add("vc", 5, "varchar(40)", "'kota-' || (g %% (%d * 37 + 11))");
        add("int", 10, "integer", "(g * %d) %% 2000000000");
        add("big", 4, "bigint", "g::bigint * 1000003 + %d");
        add("num", 8, "numeric(14,2)", "((g * %d) %% 100000000)::numeric / 100");
        add("ts", 5, "timestamptz(6)", "timestamptz '2020-01-01 00:00:00+00' + (g * %d) * interval '1 second'");
        add("dt", 4, "date", "date '2000-01-01' + ((g + %d) %% 9000)");
        add("bool", 3, "boolean", "(g + %d) %% 3 = 0");
    }

    static void add(String prefix, int n, String type, String expr) {
        for (int i = 1; i <= n; i++) COLUMNS.add(new String[] {String.format("c_%s%02d", prefix, i), type, String.format(expr, i)});
    }

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        assertEquals(49, COLUMNS.size());
        work = Files.createTempDirectory("arus-ld");
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_ld%'");
            st.execute("DROP DATABASE IF EXISTS ld_src WITH (FORCE)");
            st.execute("DROP DATABASE IF EXISTS ld_dst WITH (FORCE)");
            st.execute("CREATE DATABASE ld_src");
        }
        try (Connection c = conn("arus", TARGET_PORT); Statement st = c.createStatement()) {
            st.execute("DROP DATABASE IF EXISTS ld_dst WITH (FORCE)");
            st.execute("CREATE DATABASE ld_dst");
        }
        StringBuilder ddl = new StringBuilder("CREATE TABLE public.wide (id bigint PRIMARY KEY");
        for (String[] col : COLUMNS) ddl.append(", ").append(col[0]).append(' ').append(col[1]);
        ddl.append(")");
        for (String db : List.of("ld_src", "ld_dst")) sql(db, ddl.toString());
        long t0 = System.nanoTime();
        int step = 500_000;
        for (int from = 1; from <= ROWS; from += step) sql("ld_src", insert(from, Math.min(ROWS, from + step - 1)));
        sql("ld_src", "VACUUM ANALYZE wide");
        System.out.printf("load: %,d rows of 50 columns, %s in the source, generated in %.1f s%n", ROWS,
                size("ld_src"), (System.nanoTime() - t0) / 1e9);
    }

    static String insert(long from, long to) {
        StringBuilder b = new StringBuilder("INSERT INTO wide SELECT g");
        for (String[] col : COLUMNS) b.append(", ").append(col[2]);
        return b.append(" FROM generate_series(").append(from).append(", ").append(to).append(") g").toString();
    }

    @AfterAll
    static void dropSlots() throws Exception {
        if (work == null) return;
        try (Connection c = pg("arus"); Statement st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_ld%' AND NOT active");
        }
    }

    /** ld_dst lives on the target server; everything else on the test kit's PostgreSQL. */
    static Connection db(String db) throws SQLException { return db.equals("ld_dst") ? conn(db, TARGET_PORT) : pg(db); }

    static Connection conn(String db, int port) throws SQLException {
        return java.sql.DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + port + "/" + db, USER, PASSWORD);
    }

    static void sql(String db, String... statements) throws SQLException {
        try (Connection c = db(db); Statement st = c.createStatement()) {
            for (String s : statements) st.execute(s);
        }
    }

    static String one(String db, String query) throws SQLException {
        try (Connection c = db(db); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(query)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    static String size(String db) throws SQLException { return one(db, "SELECT pg_size_pretty(pg_total_relation_size('wide'))"); }

    /** Row count and a sum of a hash of every row's text: equal on both sides when every column of every row is. */
    static String checksum(String db) throws SQLException {
        return one(db, "SELECT count(*) || ' rows, hash ' || coalesce(sum(('x' || substr(md5(w::text), 1, 15))::bit(60)::bigint), 0) "
                + "FROM wide w");
    }

    static long targetRows() throws SQLException { return Long.parseLong(one("ld_dst", "SELECT count(*) FROM wide")); }

    static Path pipeline() throws IOException {
        Path f = work.resolve("load.yaml");
        Files.writeString(f, """
                pipeline: load@1
                runtime: { parallelism: %d, checkpoint_interval: %s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: ld_src
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [public.wide]
                  snapshot: { mode: initial }
                  slot: { name: arus_ld_wide }
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: jdbc:postgresql://127.0.0.1:%d/ld_dst%s
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  batch_size: 1000
                """.formatted(PARALLELISM, INTERVAL, TARGET_PORT, URL_PARAMS));
        return f;
    }

    /**
     * Chunk size, buffer bound and the progress options come from arus.properties, not from the pipeline or the
     * command line: the spill counter and the number of chunks show that they took effect.
     */
    static Path properties(Path events) throws IOException {
        Path f = work.resolve("arus.properties");
        Files.writeString(f, """
                run.events=%s
                run.progress-interval=1
                run.progress-step=5
                connector.arus.cdc-postgres.chunk_size=%d
                connector.arus.jdbc.max_buffered_rows=%d
                """.formatted(events, CHUNK, MAX_BUFFERED)
                + (BULK == null ? "" : "connector.arus.jdbc.bulk_write=" + BULK + "\n"));
        return f;
    }

    /** What the monitor saw over the run. */
    static final class Peak {
        long heapKb, rssKb, checkpointBytes, slotWalBytes;
        double spilled;

        void sample(Process p, Path chk) {
            heapKb = Math.max(heapKb, heapUsedKb(p.pid()));
            rssKb = Math.max(rssKb, rssKb(p.pid()));
            checkpointBytes = Math.max(checkpointBytes, latestCheckpointBytes(chk));
            try {
                String wal = one("arus", "SELECT pg_current_wal_lsn() - restart_lsn FROM pg_replication_slots WHERE slot_name = 'arus_ld_wide'");
                if (wal != null) slotWalBytes = Math.max(slotWalBytes, new BigDecimal(wal).longValue());
            } catch (SQLException ignored) {
            }
            try {
                spilled = Math.max(spilled, metric(scrape(METRICS), "arus_sink_spilled_rows_total", ""));
            } catch (Exception ignored) {
                // not up yet
            }
        }
    }

    /** Heap in use (survivor, eden and old generation), from jstat; 0 when it cannot be read. */
    static long heapUsedKb(long pid) {
        try {
            Process j = new ProcessBuilder("jstat", "-gc", Long.toString(pid)).redirectErrorStream(true).start();
            List<String> lines = new String(j.getInputStream().readAllBytes()).lines().toList();
            j.waitFor(5, TimeUnit.SECONDS);
            if (lines.size() < 2) return 0;
            String[] head = lines.get(0).trim().split("\\s+"), vals = lines.get(1).trim().split("\\s+");
            double kb = 0;
            for (int i = 0; i < head.length && i < vals.length; i++)
                if (List.of("S0U", "S1U", "EU", "OU").contains(head[i])) kb += Double.parseDouble(vals[i]);
            return (long) kb;
        } catch (Exception e) {
            return 0;
        }
    }

    /** Peak resident memory of the process so far (VmHWM). */
    static long rssKb(long pid) {
        try {
            for (String l : Files.readAllLines(Path.of("/proc/" + pid + "/status")))
                if (l.startsWith("VmHWM:")) return Long.parseLong(l.replaceAll("\\D", ""));
        } catch (Exception ignored) {
        }
        return 0;
    }

    /** Size of the newest completed checkpoint (chk-N with a _metadata file). */
    static long latestCheckpointBytes(Path chk) {
        if (!Files.isDirectory(chk)) return 0;
        try (Stream<Path> s = Files.walk(chk)) {
            Path meta = s.filter(x -> x.getFileName().toString().equals("_metadata"))
                    .max((a, b) -> Long.compare(a.toFile().lastModified(), b.toFile().lastModified())).orElse(null);
            if (meta == null) return 0;
            try (Stream<Path> d = Files.walk(meta.getParent())) {
                return d.filter(Files::isRegularFile).mapToLong(x -> x.toFile().length()).sum();
            }
        } catch (IOException | java.io.UncheckedIOException e) {
            return 0;
        }
    }

    static String mb(long bytes) { return String.format("%.1f MB", bytes / 1048576.0); }

    @Test
    void loadsAWideTableWithABoundedBuffer() throws Exception {
        Path f = pipeline(), log = work.resolve("load.log"), chk = work.resolve("chk"), events = work.resolve("events.jsonl");
        String[] watch = {"--config", properties(events).toString()};
        String expected = checksum("ld_src");
        Peak peak = new Peak();
        long t0 = System.nanoTime();
        Process p = arusWithJvm(log, HEAP, jvm(), concat(new String[] {"run", f.toString(), "--checkpoints", chk.toString(),
                "--metrics-port", Integer.toString(METRICS)}, watch));
        boolean changed = false, killed = !KILL;
        long changedAt = 0, deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(Math.max(5, ROWS / 20_000));
        long expectedRows = ROWS;
        try {
            while (System.nanoTime() < deadline) {
                assertTrue(p.isAlive(), "the pipeline died (exit " + (p.isAlive() ? "" : p.exitValue()) + ")\n" + tail(log));
                peak.sample(p, chk);
                long copied = targetRows();
                // changes while the snapshot runs: updates, deletes and inserts across the whole table
                if (!changed && copied >= ROWS / 4) {
                    sql("ld_src", "UPDATE wide SET c_int01 = c_int01 + 1, c_txt01 = 'baru' WHERE id % 50 = 0",
                            "DELETE FROM wide WHERE id % 997 = 0",
                            insert(ROWS + 1, ROWS + 1000));
                    expected = checksum("ld_src");
                    expectedRows = Long.parseLong(expected.substring(0, expected.indexOf(' ')));
                    changed = true;
                    changedAt = copied;
                }
                // the target grows a checkpoint at a time; a snapshot read whole within the first ones leaves no middle
                assertTrue(killed || copied < ROWS, "the snapshot was done before the kill: raise -Dload.rows or shorten "
                        + "-Dload.interval (" + copied + " target rows)");
                // kill -9 once batches were spilled and a checkpoint holds them, in the middle of the snapshot
                if (changed && !killed && peak.spilled > 0 && hasCheckpoint(chk) && copied < ROWS) {
                    p.destroyForcibly().waitFor();
                    System.out.printf("load: killed -9 at %,d target rows, %,.0f changes spilled so far%n", copied, peak.spilled);
                    Thread.sleep(2_000);
                    p = arusWithJvm(log, HEAP, jvm(), concat(new String[] {"run", f.toString(), "--checkpoints", chk.toString(),
                            "--restore", "latest", "--metrics-port", Integer.toString(METRICS)}, watch));
                    killed = true;
                }
                if (changed && killed && copied == expectedRows && checksum("ld_dst").equals(expected)) break;
                Thread.sleep(1_000);
            }
            double seconds = (System.nanoTime() - t0) / 1e9;
            peak.sample(p, chk);
            assertEquals(expected, checksum("ld_dst"), "target differs from the source\n" + tail(log));
            if (MAX_BUFFERED > 0) assertTrue(peak.spilled > 0, "max_buffered_rows from arus.properties did not apply");
            String orphans = MAX_BUFFERED == 0 ? "no" : one("ld_dst", "SELECT count(*) FROM arus_spill");
            System.out.printf("load: %,d rows x 50 columns (%s) equal in %.0f s = %,.0f rows/s; heap -Xmx%s, max_buffered_rows %d, "
                    + "parallelism %d, checkpoint every %s%n", ROWS, size("ld_src"), seconds, ROWS / seconds, HEAP, MAX_BUFFERED,
                    PARALLELISM, INTERVAL);
            System.out.printf("load: peak heap used %s, peak RSS %s, largest checkpoint %s, WAL held by the slot up to %s, "
                    + "%,.0f changes spilled (last process), %s spilled rows left (orphans of the killed run); changes at %,d rows%n",
                    mb(peak.heapKb * 1024), mb(peak.rssKb * 1024), mb(peak.checkpointBytes), mb(peak.slotWalBytes), peak.spilled,
                    orphans, changedAt);
            assertSnapshotProgress(events, log);
        } finally {
            p.destroy();
            p.waitFor(30, TimeUnit.SECONDS);
        }
    }

    /**
     * A flight recording per process with -Dload.jfr, profile settings (method samples every 10 ms) unless
     * -Dload.jfrSettings names another .jfc file.
     */
    static List<String> jvm() {
        if (JFR == null) return List.of();
        String f = JFR.replaceAll("(\\.jfr)?$", "-" + (++jfrRuns) + ".jfr");
        return List.of("-XX:StartFlightRecording=settings=" + System.getProperty("load.jfrSettings", "profile") + ",filename=" + f + ",dumponexit=true");
    }

    static String[] concat(String[] a, String[] b) {
        String[] r = java.util.Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, r, a.length, b.length);
        return r;
    }

    /**
     * The events of both processes: progress that only rises (a restore continues from the checkpoint the last
     * reported progress came from, or a later one), an estimated remaining time, one completion with all chunks.
     * The completion comes one checkpoint after the last chunk, so it may follow the equal target by a few seconds.
     */
    /**
     * The snapshot rate between the first and the last progress event strictly between 0 and 100% of one process:
     * chunks committed per second times the chunk size, without the start of the run, the last checkpoint and this
     * test's own checks, which the end-to-end rate includes. Empty with fewer than two such events.
     */
    static String steadyRate(List<com.fasterxml.jackson.databind.JsonNode> all) {
        List<com.fasterxml.jackson.databind.JsonNode> mid = new ArrayList<>();
        for (var e : all) {
            double pct = e.path("data").path("percent").asDouble();
            if (!e.path("type").asText().equals("arus.snapshot.progress") || pct <= 0 || pct >= 100) continue;
            // a restored process counts again from its checkpoint: only the events after the last restart
            if (!mid.isEmpty() && e.path("data").path("chunks_finished").asLong()
                    < mid.get(mid.size() - 1).path("data").path("chunks_finished").asLong()) mid.clear();
            mid.add(e);
        }
        if (mid.size() < 2) return "";
        var a = mid.get(0);
        var b = mid.get(mid.size() - 1);
        double s = java.time.Duration.between(java.time.Instant.parse(a.path("time").asText()),
                java.time.Instant.parse(b.path("time").asText())).toMillis() / 1e3;
        long chunks = b.path("data").path("chunks_finished").asLong() - a.path("data").path("chunks_finished").asLong();
        return s <= 0 ? "" : String.format("; steady snapshot rate %,.0f rows/s (%d chunks in %.0f s)", chunks * CHUNK / s, chunks, s);
    }

    static void assertSnapshotProgress(Path events, Path log) throws Exception {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        List<com.fasterxml.jackson.databind.JsonNode> all;
        while (true) {
            all = new ArrayList<>();
            for (String l : Files.exists(events) ? Files.readAllLines(events) : List.<String>of()) all.add(json.readTree(l));
            if (all.stream().anyMatch(e -> e.path("type").asText().equals("arus.snapshot.completed"))) break;
            assertTrue(System.nanoTime() < until, "no arus.snapshot.completed: " + all + "\n" + tail(log));
            Thread.sleep(1_000);
        }
        List<Double> percents = new ArrayList<>();
        boolean eta = false;
        int completed = 0;
        for (var e : all) {
            String type = e.path("type").asText();
            if (!type.startsWith("arus.snapshot.")) continue;
            var d = e.path("data");
            percents.add(d.path("percent").asDouble());
            eta |= d.path("eta_seconds").asLong() > 0;
            if (type.equals("arus.snapshot.completed")) {
                completed++;
                assertEquals(100.0, d.path("percent").asDouble());
                assertTrue(d.path("chunks_total").asLong() > 0, e.toString());
                assertEquals(d.path("chunks_total").asLong(), d.path("chunks_finished").asLong(), e.toString());
                assertEquals(100.0, d.path("tables").path("public.wide").asDouble(), e.toString());
                // chunk_size from arus.properties: the key range (rows plus the inserts) in chunks of that size
                long chunks = d.path("chunks_total").asLong(), expected = (ROWS + 1000 + CHUNK - 1) / CHUNK;
                assertTrue(Math.abs(chunks - expected) <= 1, chunks + " chunks, expected about " + expected);
            }
            assertEquals("load@1", e.path("subject").asText());
        }
        System.out.println("load: snapshot progress events " + percents + (eta ? ", with ETA" : "") + steadyRate(all));
        assertEquals(1, completed, "one completion: " + percents);
        for (int i = 1; i < percents.size(); i++)
            assertTrue(percents.get(i) >= percents.get(i - 1), "progress went back: " + percents);
        // the default size is read in a few checkpoints, so the steps between are few
        assertTrue(percents.stream().anyMatch(x -> x > 0 && x < 100), "progress in steps: " + percents);
        // a remaining time needs two checkpoints with progress in one process; the default size has about one
        // before the kill and one after (SnapshotProgressTest covers the estimate itself)
        if (ROWS >= 1_000_000) assertTrue(eta, "a remaining time was estimated: " + all);
        var scraped = scrape(METRICS);
        String series = scraped.keySet().stream().filter(k -> k.contains("arus_snapshot")).toList().toString();
        // Flink's reporters turn the dot of the table name into _, as in job_name
        assertEquals(100.0, metric(scraped, "arus_snapshot_percent", "table=\"public_wide\""), series);
        assertEquals(1.0, metric(scraped, "arus_snapshot_done", ""), series);
    }

    static String tail(Path log) throws IOException {
        List<String> lines = Files.readAllLines(log);
        return String.join("\n", lines.subList(Math.max(0, lines.size() - 40), lines.size()));
    }
}
