package dev.arus.testkit;

import static dev.arus.testkit.OperationsE2ETest.sql;
import static dev.arus.testkit.ReplicationE2ETest.JAR;
import static dev.arus.testkit.ReplicationE2ETest.arus;
import static dev.arus.testkit.ReplicationE2ETest.compare;
import static dev.arus.testkit.ReplicationE2ETest.pg;
import static dev.arus.testkit.ReplicationE2ETest.rows;
import static dev.arus.testkit.ReplicationE2ETest.waitFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * {@code arus deploy} against a real Flink 1.20 cluster (docker-compose profile {@code cluster}): the job runs in the
 * cluster's task manager with arus-job.jar and the plugin JARs as user JARs, child-first over the cluster's lib/, so
 * this is also the test that the plugins are self-contained and do not collide in one classloader (spec §5.7).
 *
 * Deploying version 2 of a running pipeline stops version 1 with a savepoint and starts version 2 from it, here with
 * another sink parallelism; the target stays equal to the source across the upgrade, with changes before, during and
 * after it.
 */
class DeployE2ETest {
    static final String FLINK = "http://127.0.0.1:18081";
    static final Path SHARED = Path.of("/tmp/arus-flink");
    static Path work, checkpoints;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        assumeTrue(reachable(), "the Flink cluster of docker-compose.yml (profile cluster) is not running at " + FLINK);
        work = Files.createTempDirectory("arus-deploy");
        checkpoints = SHARED.resolve(work.getFileName().toString());
        try (Connection c = pg("arus"); var st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_deploy%' AND NOT active");
            st.execute("DROP DATABASE IF EXISTS deploy_src WITH (FORCE)");
            st.execute("DROP DATABASE IF EXISTS deploy_dst WITH (FORCE)");
            st.execute("CREATE DATABASE deploy_src");
            st.execute("CREATE DATABASE deploy_dst");
        }
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (work == null) return;
        // a job left over by a failed test would hold the slot and a task slot of the shared cluster
        Process p = arus(work.resolve("cleanup.log"), "stop", work.resolve("v2.yaml").toString(), "--flink", FLINK);
        p.waitFor(3, TimeUnit.MINUTES);
        sql("arus", "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_deploy%' AND NOT active");
    }

    static boolean reachable() {
        try {
            HttpResponse<String> r = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(FLINK + "/overview"))
                    .timeout(Duration.ofSeconds(3)).build(), HttpResponse.BodyHandlers.ofString());
            return r.statusCode() == 200;
        } catch (Exception e) {
            return false;
        }
    }

    static String get(String url) throws Exception {
        HttpResponse<String> r = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(10)).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, r.statusCode(), url + ": " + r.body());
        return r.body();
    }

    static Path pipeline(int version, int sinkParallelism) throws Exception {
        String yaml = """
                pipeline: deploy@%d
                runtime: { parallelism: 1, checkpoint_interval: 2s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: deploy_src
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [public.orders]
                  snapshot: { mode: initial }
                  chunk_size: 2000
                  slot: { name: arus_deploy }
                nodes:
                  - { id: fresh, type: filter, where: "status <> 'void'" }
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  parallelism: %d
                  url: jdbc:postgresql://127.0.0.1:55510/deploy_dst
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                """.formatted(version, sinkParallelism);
        Path f = work.resolve("v" + version + ".yaml");
        Files.writeString(f, yaml);
        return f;
    }

    static String cli(String log, String... args) throws Exception {
        Path l = work.resolve(log);
        Process p = arus(l, args);
        assertTrue(p.waitFor(5, TimeUnit.MINUTES), "arus " + args[0] + " did not end");
        return p.exitValue() + "\n" + Files.readString(l);
    }

    static final String SRC = "SELECT id, customer, amount::text, status FROM public.orders WHERE status <> 'void' ORDER BY id";
    static final String DST = "SELECT id, customer, amount::text, status FROM public.orders ORDER BY id";

    static List<String> diff() throws Exception {
        try (Connection s = pg("deploy_src"); Connection d = pg("deploy_dst")) {
            return compare("orders", rows(s, SRC), rows(d, DST));
        }
    }

    /** A burst of changes: inserts, updates (some to void, which the filter drops), and deletes. */
    static void changes(int from, int n) throws Exception {
        sql("deploy_src",
                "INSERT INTO orders SELECT g, 'c' || (g % 97), g * 1.25, 'new' FROM generate_series(" + from + ", " + (from + n - 1) + ") g",
                "UPDATE orders SET status = 'paid', amount = amount + 1 WHERE id % 7 = 0 AND id BETWEEN " + (from - n) + " AND " + (from + n),
                "UPDATE orders SET status = 'void' WHERE id % 11 = 0 AND id BETWEEN " + (from - n) + " AND " + (from + n),
                "DELETE FROM orders WHERE id % 13 = 0 AND id BETWEEN " + (from - n) + " AND " + (from + n));
    }

    @Test
    void deployUpgradeThroughSavepointAndStop() throws Exception {
        sql("deploy_src", "CREATE TABLE public.orders (id bigint PRIMARY KEY, customer text NOT NULL, amount numeric(12,2), status text NOT NULL)");
        sql("deploy_dst", "CREATE TABLE public.orders (id bigint PRIMARY KEY, customer text NOT NULL, amount numeric(12,2), status text NOT NULL)");
        changes(1, 20_000);

        String out = cli("usage.log", "deploy", pipeline(1, 1).toString(), "--flink", FLINK);
        assertTrue(out.startsWith("1\n") && out.contains("--checkpoints URI is required"), out);

        out = cli("deploy-v1.log", "deploy", work.resolve("v1.yaml").toString(), "--flink", FLINK,
                "--checkpoints", checkpoints.toString());
        assertTrue(out.startsWith("0\n"), out);
        assertTrue(out.contains("arus: deploy@1 deployed as job"), out);

        waitFor(() -> diff().isEmpty(), Duration.ofMinutes(3), "snapshot on the cluster");
        changes(20_001, 2_000);
        waitFor(() -> diff().isEmpty(), Duration.ofMinutes(2), "changes on the cluster");

        out = cli("status.log", "status", "--flink", FLINK);
        assertTrue(Pattern.compile("deploy@1\\s+\\w+\\s+RUNNING").matcher(out).find(), out);
        // status judges a job's restarts by the restart-reset-after it was deployed with, kept as a job parameter
        Matcher id = Pattern.compile("deploy@1\\s+(\\w+)\\s+RUNNING").matcher(out);
        assertTrue(id.find(), out);
        String config = get(FLINK + "/jobs/" + id.group(1) + "/config");
        assertTrue(config.contains("\"arus.restart-reset-after\":\"600\""), config);
        // snapshot progress from the JobManager through the REST API; done, or one checkpoint short of it. A snapshot
        // that ended before a checkpoint counted its chunks shows "(done)" without counts (SnapshotTracker)
        assertTrue(Pattern.compile("\n  snapshot (100\\.0|99\\.9)% \\((\\d+/\\d+ chunks|done\\))").matcher(out).find(), out);

        // version 2 replaces version 1 from a savepoint while changes keep coming
        Thread load = new Thread(() -> {
            try {
                for (int i = 0; i < 10; i++) {
                    changes(30_001 + i * 500, 500);
                    Thread.sleep(500);
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        load.start();
        out = cli("deploy-v2.log", "deploy", pipeline(2, 2).toString(), "--flink", FLINK,
                "--checkpoints", checkpoints.toString());
        load.join();
        assertTrue(out.startsWith("0\n"), out);
        Matcher sp = Pattern.compile("deploy@1 stopped at savepoint (\\S+)").matcher(out);
        assertTrue(sp.find(), out);
        assertTrue(out.contains("arus: deploy@2 deployed as job") && out.contains("restored from " + sp.group(1)), out);
        changes(40_001, 1_000);
        waitFor(() -> diff().isEmpty(), Duration.ofMinutes(2), "changes across the upgrade");

        // restored from a savepoint taken after the snapshot: done from the start. The JobManager's REST API serves
        // operator metrics from a cache it refreshes every few seconds, so a job just started may show none yet.
        String[] status = new String[1];
        waitFor(() -> (status[0] = cli("status2.log", "status", "--flink", FLINK)).contains("\n  snapshot 100.0%"),
                Duration.ofSeconds(60), "snapshot progress of deploy@2 in status");
        out = status[0];
        assertTrue(Pattern.compile("deploy@2\\s+\\w+\\s+RUNNING").matcher(out).find(), out);
        assertTrue(Pattern.compile("deploy@1\\s+\\w+\\s+FINISHED").matcher(out).find(), out);

        out = cli("stop.log", "stop", work.resolve("v2.yaml").toString(), "--flink", FLINK);
        assertTrue(out.startsWith("0\n") && out.contains("deploy@2"), out);
        assertTrue(out.contains("stopped at savepoint file:" + checkpoints), out);
        out = cli("stop-again.log", "stop", work.resolve("v2.yaml").toString(), "--flink", FLINK);
        assertTrue(out.startsWith("1\n") && out.contains("no job of pipeline deploy is running"), out);
        assertEquals(List.of(), diff());
        System.out.println("deployed: " + rows(pg("deploy_dst"), DST).size() + " orders equal across deploy@1 → deploy@2 "
                + "(savepoint " + sp.group(1) + ")");
    }
}
