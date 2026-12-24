package dev.arus.testkit;

import static dev.arus.testkit.DeployE2ETest.FLINK;
import static dev.arus.testkit.DeployE2ETest.SHARED;
import static dev.arus.testkit.DeployE2ETest.reachable;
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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Jobs one after another on the same Flink cluster do not fill its metaspace (roadmap M1.5 finding 20).
 *
 * Every job loads arus-job.jar and the plugins in a classloader of its own, on the task manager and on the job
 * manager. Anything that outlives the job and points into that classloader (a thread of a bundled library, a JDBC
 * driver left in DriverManager, a connection pool in a static field) keeps all its classes, about 45 MB of metaspace
 * per job (10 to 20 MB for this small pipeline); the 256 MB default then runs out and the task manager exits. Here a pipeline is
 * upgraded {@value #UPGRADES} times through savepoints, each version a new job: the task manager must be the same
 * process at the end, and the target equal to the source after every version.
 */
class ClassLoaderLeakE2ETest {
    static final int UPGRADES = 30;
    static Path work, checkpoints;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "end-to-end tests run with -De2e=true (testkit/e2e.sh)");
        assumeTrue(Files.exists(JAR), "build the CLI first: " + JAR);
        assumeTrue(reachable(), "the Flink cluster of docker-compose.yml (profile cluster) is not running at " + FLINK);
        work = Files.createTempDirectory("arus-leak");
        checkpoints = SHARED.resolve(work.getFileName().toString());
        try (Connection c = pg("arus"); var st = c.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_leak%' AND NOT active");
            st.execute("DROP DATABASE IF EXISTS leak_src WITH (FORCE)");
            st.execute("DROP DATABASE IF EXISTS leak_dst WITH (FORCE)");
            st.execute("CREATE DATABASE leak_src");
            st.execute("CREATE DATABASE leak_dst");
        }
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (work == null) return;
        Process p = arus(work.resolve("cleanup.log"), "stop", work.resolve("v" + UPGRADES + ".yaml").toString(), "--flink", FLINK);
        p.waitFor(3, TimeUnit.MINUTES);
        sql("arus", "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'arus_leak%' AND NOT active");
    }

    static Path pipeline(int version) throws Exception {
        Path f = work.resolve("v" + version + ".yaml");
        Files.writeString(f, """
                pipeline: leak@%d
                runtime: { parallelism: 1, checkpoint_interval: 2s }
                source:
                  id: source
                  type: cdc
                  connector: arus.cdc-postgres@0.1.0
                  hostname: 127.0.0.1
                  port: 55510
                  database: leak_src
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                  tables: [public.items]
                  snapshot: { mode: initial }
                  chunk_size: 1000
                  slot: { name: arus_leak }
                sink:
                  id: sink
                  type: jdbc
                  connector: arus.jdbc@0.1.0
                  url: jdbc:postgresql://127.0.0.1:55510/leak_dst
                  username: arus
                  password: ${env:E2E_DB_PASSWORD}
                """.formatted(version));
        return f;
    }

    static final ObjectMapper JSON = new ObjectMapper();

    static JsonNode get(String path) throws Exception {
        HttpResponse<String> r = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(FLINK + path))
                .timeout(Duration.ofSeconds(10)).build(), HttpResponse.BodyHandlers.ofString());
        return JSON.readTree(r.body());
    }

    static String taskManager() throws Exception {
        JsonNode tms = get("/taskmanagers").path("taskmanagers");
        assertEquals(1, tms.size(), "one task manager: " + tms);
        return tms.get(0).path("id").asText();
    }

    /** Metaspace in use and classes loaded/unloaded of a process, from the REST API's JVM metrics. */
    static String jvm(String metricsPath) throws Exception {
        long used = 0, loaded = 0, unloaded = 0;
        for (JsonNode m : get(metricsPath + "?get=Status.JVM.Memory.Metaspace.Used,Status.JVM.ClassLoader.ClassesLoaded,"
                + "Status.JVM.ClassLoader.ClassesUnloaded")) {
            long v = m.path("value").asLong();
            switch (m.path("id").asText()) {
                case "Status.JVM.Memory.Metaspace.Used" -> used = v;
                case "Status.JVM.ClassLoader.ClassesLoaded" -> loaded = v;
                default -> unloaded = v;
            }
        }
        return String.format("metaspace %d MB, %d classes loaded, %d unloaded", used >> 20, loaded, unloaded);
    }

    static List<String> diff() throws Exception {
        String q = "SELECT id, name, qty FROM public.items ORDER BY id";
        try (Connection s = pg("leak_src"); Connection d = pg("leak_dst")) {
            return compare("items", rows(s, q), rows(d, q));
        }
    }

    static String cli(String log, String... args) throws Exception {
        Path l = work.resolve(log);
        Process p = arus(l, args);
        assertTrue(p.waitFor(5, TimeUnit.MINUTES), "arus " + args[0] + " did not end");
        return p.exitValue() + "\n" + Files.readString(l);
    }

    @Test
    void jobsAfterEachOtherDoNotFillTheMetaspace() throws Exception {
        String ddl = "CREATE TABLE public.items (id bigint PRIMARY KEY, name text NOT NULL, qty int NOT NULL)";
        sql("leak_src", ddl, "INSERT INTO items SELECT g, 'item ' || g, g % 10 FROM generate_series(1, 3000) g");
        sql("leak_dst", ddl);
        String tm = taskManager();
        List<String> trace = new ArrayList<>();
        trace.add("before: task manager " + jvm("/taskmanagers/" + tm + "/metrics") + "; job manager " + jvm("/jobmanager/metrics"));
        for (int v = 1; v <= UPGRADES; v++) {
            String out = cli("deploy-v" + v + ".log", "deploy", pipeline(v).toString(), "--flink", FLINK,
                    "--checkpoints", checkpoints.toString());
            assertTrue(out.startsWith("0\n") && out.contains("arus: leak@" + v + " deployed as job"), out);
            int from = 3000 + v * 100;
            sql("leak_src", "INSERT INTO items SELECT g, 'v" + v + "', g % 10 FROM generate_series(" + (from + 1) + ", " + (from + 100) + ") g",
                    "UPDATE items SET qty = qty + 1 WHERE id % 50 = " + v);
            try {
                waitFor(() -> diff().isEmpty(), Duration.ofMinutes(2), "leak@" + v + " on the cluster");
            } catch (AssertionError e) {
                // a task manager that ran out of metaspace exits, and the job then waits for one in vain
                throw new AssertionError(e.getMessage() + "; task managers " + get("/taskmanagers").path("taskmanagers")
                        + "\n" + String.join("\n", trace), e);
            }
            assertEquals(tm, taskManager(), "the task manager restarted after leak@" + v + " (metaspace?):\n" + String.join("\n", trace));
            trace.add("after leak@" + v + ": task manager " + jvm("/taskmanagers/" + tm + "/metrics") + "; job manager "
                    + jvm("/jobmanager/metrics"));
        }
        String out = cli("stop.log", "stop", work.resolve("v" + UPGRADES + ".yaml").toString(), "--flink", FLINK);
        assertTrue(out.startsWith("0\n"), out);
        assertEquals(tm, taskManager());
        System.out.println("classloaders: " + String.join("\n  ", trace));
    }
}
