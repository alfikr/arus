package dev.arus.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RestartsTest {
    @TempDir Path dir;

    @AfterEach
    void reset() { Main.props = ArusProperties.NONE; }

    @Test
    void defaultsAreExponentialAndStartOverAfterTenMinutes() {
        Main.Restarts r = Main.Restarts.of(new String[] {"run", "p.yaml"});
        assertEquals(Main.Restarts.DEFAULT, r);
        Configuration conf = new Configuration();
        r.apply(conf);
        assertEquals("exponential-delay", conf.getString("restart-strategy.type", null));
        assertEquals("10", conf.getString("restart-strategy.exponential-delay.attempts-before-reset-backoff", null));
        assertEquals("600s", conf.getString("restart-strategy.exponential-delay.reset-backoff-threshold", null));
        assertEquals("120s", conf.getString("restart-strategy.exponential-delay.max-backoff", null));
    }

    @Test
    void theCommandLineWinsOverTheFile() throws Exception {
        Path f = dir.resolve("arus.properties");
        Files.writeString(f, "restart-attempts=3\nrun.restart-reset-after=300\n");
        Main.props = ArusProperties.load(f);
        assertEquals(new Main.Restarts(3, 120, 300), Main.Restarts.of(new String[] {"run", "p.yaml"}));
        assertEquals(new Main.Restarts(7, 120, 600), Main.Restarts.of(new String[] {"deploy", "p.yaml", "--restart-attempts", "7"}));
    }

    @Test
    void zeroAttemptsMeansNoRestart() {
        Configuration conf = new Configuration();
        Main.Restarts.of(new String[] {"run", "p.yaml", "--restart-attempts", "0"}).apply(conf);
        assertEquals("none", conf.getString("restart-strategy.type", null));
    }

    @Test
    void settingsThatCannotWorkAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> Main.Restarts.of(new String[] {"run", "p", "--restart-attempts", "-1"}));
        assertThrows(IllegalArgumentException.class, () -> Main.Restarts.of(new String[] {"run", "p", "--restart-max-backoff", "1"}));
        // a reset sooner than the longest wait would start over in the middle of a series of failures
        assertThrows(IllegalArgumentException.class, () -> Main.Restarts.of(new String[] {"run", "p", "--restart-reset-after", "60"}));
    }

    @Test
    void theReasonIsTheInnermostCause() {
        String trace = """
                org.apache.flink.runtime.JobException: Recovery is suppressed
                \tat org.apache.flink.X.y(X.java:1)
                Caused by: java.io.IOException: writing 3 changes failed: SQLState 08006 (connection)
                \tat dev.arus.Z.z(Z.java:2)
                Caused by: java.net.SocketException: Connection reset
                \t... 12 more
                """;
        assertEquals("java.net.SocketException: Connection reset", RestartWatch.rootCause(trace));
        assertEquals("java.lang.IllegalStateException: boom", RestartWatch.rootCause("java.lang.IllegalStateException: boom\n\tat a.b(c)"));
        assertNull(RestartWatch.rootCause(""));
        assertTrue(RestartWatch.rootCause("x".repeat(1000)).length() <= RestartWatch.REASON_MAX + 3);
    }

    @Test
    void oneEventPerRestartSeen() throws Exception {
        List<String> seen = new ArrayList<>();
        Path log = dir.resolve("events.jsonl");
        try (Events events = new Events("p@1", log)) {
            RestartWatch w = new RestartWatch("http://127.0.0.1:1", "job", 1000, events);
            w.observe(new RestartWatch.Restarts(0, 0, null));
            w.observe(new RestartWatch.Restarts(1, 5, "java.io.IOException: a"));
            w.observe(new RestartWatch.Restarts(1, 5, "java.io.IOException: a"));
            w.observe(new RestartWatch.Restarts(3, 9, "java.io.IOException: b"));
        }
        for (String l : Files.readAllLines(log)) if (l.contains("arus.job.restarted")) seen.add(l);
        assertEquals(2, seen.size(), seen.toString());
        assertTrue(seen.get(1).contains("\"data\":{\"restarts\":3,\"error\":\"java.io.IOException\"}"), seen.get(1));
    }
}
