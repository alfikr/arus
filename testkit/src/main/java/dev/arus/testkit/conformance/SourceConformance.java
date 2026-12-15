package dev.arus.testkit.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Conformance tests of a source plugin (spec §5.7 "Uji kesesuaian"). A plugin's test extends this class and returns
 * its {@link SourceFixture}; the tests run the arus CLI against the fixture's test system, with the plugin installed
 * through {@code arus plugin install} (so its JAR passes the shading check first) and {@code arus.testkit-capture} as
 * the sink. They run with {@code -De2e=true}.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class SourceConformance {
    protected abstract SourceFixture fixture();

    /** How long the source may take to deliver everything after the restore. */
    protected Duration convergence() { return Duration.ofMinutes(3); }

    protected SourceFixture fixture;
    protected Arus arus;
    protected String pluginRef;

    @BeforeAll
    void install() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "conformance tests run with -De2e=true");
        fixture = fixture();
        arus = Arus.in(Files.createTempDirectory("arus-conformance-"));
        fixture.env().forEach(arus::env);
        String out = arus.install(fixture.pluginJar()).output();
        pluginRef = out.lines().filter(l -> l.startsWith("arus: installed ")).map(l -> l.split(" ")[2]).findFirst()
                .orElseThrow(() -> new AssertionError("no plugin installed:\n" + out));
        arus.install(TestPlugins.capture());
    }

    @AfterAll
    void cleanUp() throws Exception {
        if (fixture != null) fixture.cleanUp();
    }

    protected Path pipeline(String name, String source, Path captureDir, int checkpointMillis) throws Exception {
        String yaml = """
                pipeline: %s@1
                runtime: { parallelism: 1, checkpoint_interval: %dms }
                source:
                  id: source
                %s
                sink:
                  id: sink
                  type: capture
                  connector: %s
                  dir: %s
                """.formatted(name, checkpointMillis, TestPlugins.indent(source), TestPlugins.CAPTURE, captureDir);
        Path f = arus.work().resolve(name + ".yaml");
        Files.writeString(f, yaml);
        return f;
    }

    @Test
    protected void validateRefusesWrongConfigs() throws Exception {
        List<SourceFixture.Wrong> wrong = fixture.wrongConfigs();
        assertTrue(!wrong.isEmpty(), "the fixture names no wrong config");
        int i = 0;
        for (SourceFixture.Wrong w : wrong) {
            Path f = pipeline("wrong" + i, w.source(), arus.work(), 1000);
            Arus.Result r = arus.run("wrong" + i++ + ".log", "validate", f.toString());
            assertEquals(1, r.exit(), "validate accepted " + w.source() + "\n" + r.output());
            assertTrue(r.output().contains(w.expected()), "validate's message lacks '" + w.expected() + "':\n" + r.output());
        }
    }

    @Test
    protected void probeExplainsAnUnmetPrerequisite() throws Exception {
        SourceFixture.Wrong w = fixture.unmetPrerequisite();
        Path f = pipeline("probe", w.source(), arus.work(), 1000);
        Arus.Result r = arus.run("probe.log", "probe", f.toString());
        assertEquals(1, r.exit(), r.output());
        assertTrue(r.output().lines().anyMatch(l -> l.startsWith("FAIL  source") && l.contains(w.expected())),
                "probe has no FAIL line for the source with '" + w.expected() + "':\n" + r.output());
    }

    /**
     * Changes while the job runs; kill -9 after a checkpoint; restore from the latest checkpoint. The records add up
     * to the source; no change arrives twice outside the replay window; replayed changes keep record id and values;
     * the changes of a key keep their order; no secret in a log or a metric.
     */
    @Test
    protected void killAndRestoreLosesNothing() throws Exception {
        fixture.prepare();
        Path capture = Files.createDirectories(arus.work().resolve("capture"));
        Path chk = arus.work().resolve("checkpoints");
        Path f = pipeline("conformance", fixture.source(), capture, 1000);
        int port = 19300 + (int) (ProcessHandle.current().pid() % 500);
        Process p = arus.start("run1.log", "run", f.toString(), "--checkpoints", chk.toString(), "--metrics-port", String.valueOf(port));
        String metrics = "";
        try {
            fixture.startChanges();
            Arus.await(() -> Arus.hasCheckpoint(chk) && CaptureLog.read(capture).size() > 0, Duration.ofMinutes(2),
                    () -> "no checkpoint and no record:\n" + log("run1.log"));
            metrics = Arus.scrape(port);
            Arus.kill(p);
            p = arus.start("run2.log", "run", f.toString(), "--checkpoints", chk.toString(), "--restore", "latest",
                    "--metrics-port", String.valueOf(port));
            fixture.awaitChanges();
            Map<String, Map<List<String>, Map<String, String>>> expected = fixture.expectedState();
            Arus.await(() -> CaptureLog.read(capture).finalState().equals(expected), convergence(),
                    () -> "the records do not add up to the source: " + difference(expected, capture) + "\n" + log("run2.log"));
            metrics += Arus.scrape(port);
        } finally {
            Arus.kill(p);
        }
        CaptureLog log = CaptureLog.read(capture);
        assertTrue(log.attempts() >= 2, "the restore wrote nothing");
        assertEquals(List.of(), log.duplicates(), "changes delivered twice outside the replay window");
        assertEquals(List.of(), log.unstableReplays(), "replayed changes differ");
        if (fixture.positions() != null) assertEquals(List.of(), log.outOfOrder(fixture.positions()), "changes of a key out of order");
        String logs = log("run1.log") + log("run2.log") + log("probe.log");
        for (String secret : fixture.secrets()) {
            if (secret == null || secret.length() < 4) continue;   // too short to tell from other text
            assertTrue(!logs.contains(secret), "a secret appears in the logs");
            assertTrue(!metrics.contains(secret), "a secret appears in the metrics");
        }
        assertTrue(!metrics.isEmpty(), "no metrics scraped from port " + port);
    }

    String log(String name) {
        try {
            return arus.log(name);
        } catch (Exception e) {
            return "";
        }
    }

    static String difference(Map<String, Map<List<String>, Map<String, String>>> expected, Path capture) {
        try {
            var actual = CaptureLog.read(capture).finalState();
            List<String> out = new ArrayList<>();
            for (var t : expected.entrySet()) {
                var a = actual.getOrDefault(t.getKey(), Map.of());
                for (var e : t.getValue().entrySet())
                    if (!e.getValue().equals(a.get(e.getKey()))) out.add(t.getKey() + " " + e.getKey() + ": want " + e.getValue() + ", got " + a.get(e.getKey()));
                for (var k : a.keySet()) if (!t.getValue().containsKey(k)) out.add(t.getKey() + " " + k + ": not in the source");
            }
            for (var t : actual.keySet()) if (!expected.containsKey(t)) out.add("table " + t + " not expected");
            return out.size() + " differences, e.g. " + out.subList(0, Math.min(5, out.size()));
        } catch (Exception e) {
            return e.toString();
        }
    }
}
