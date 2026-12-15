package dev.arus.testkit.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dev.arus.testkit.generate.Workload;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Conformance tests of a sink plugin (spec §5.7 "Uji kesesuaian"), with {@code arus.testkit-generate} as the source:
 * a known sequence of inserts, updates and deletes, so the target's final state is known without reading a source.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class SinkConformance {
    protected abstract SinkFixture fixture();

    protected int keys() { return 2_000; }

    protected int changes() { return 60_000; }

    /** Changes per second; with the defaults the job runs about ten seconds, so the kill lands in the middle. */
    protected int rate() { return 6_000; }

    protected SinkFixture fixture;
    protected Arus arus;

    @BeforeAll
    void install() throws Exception {
        assumeTrue(Boolean.getBoolean("e2e"), "conformance tests run with -De2e=true");
        fixture = fixture();
        arus = Arus.in(Files.createTempDirectory("arus-conformance-"));
        fixture.env().forEach(arus::env);
        arus.install(fixture.pluginJar());
        arus.install(TestPlugins.generate());
    }

    @AfterAll
    void cleanUp() throws Exception {
        if (fixture != null) fixture.cleanUp();
    }

    protected Path pipeline(String name, String sink, int changes, int sinkParallelism) throws Exception {
        String yaml = """
                pipeline: %s@1
                runtime: { parallelism: 1, checkpoint_interval: 1s }
                source:
                  id: source
                  type: generate
                  connector: %s
                  keys: %d
                  changes: %d
                  rate: %d
                  seed: 11
                sink:
                  id: sink
                  parallelism: %d
                %s
                """.formatted(name, TestPlugins.GENERATE, keys(), changes, rate(), sinkParallelism, TestPlugins.indent(sink));
        Path f = arus.work().resolve(name + ".yaml");
        Files.writeString(f, yaml);
        return f;
    }

    @Test
    protected void validateRefusesWrongConfigs() throws Exception {
        List<SinkFixture.Wrong> wrong = fixture.wrongConfigs();
        assertTrue(!wrong.isEmpty(), "the fixture names no wrong config");
        int i = 0;
        for (SinkFixture.Wrong w : wrong) {
            Path f = pipeline("wrong" + i, w.sink(), 10, 1);
            Arus.Result r = arus.run("wrong" + i++ + ".log", "validate", f.toString());
            assertEquals(1, r.exit(), "validate accepted " + w.sink() + "\n" + r.output());
            assertTrue(r.output().contains(w.expected()), "validate's message lacks '" + w.expected() + "':\n" + r.output());
        }
    }

    @Test
    protected void probeExplainsAnUnmetPrerequisite() throws Exception {
        SinkFixture.Wrong w = fixture.unmetPrerequisite();
        Path f = pipeline("probe", w.sink(), 10, 1);
        Arus.Result r = arus.run("probe.log", "probe", f.toString());
        assertEquals(1, r.exit(), r.output());
        assertTrue(r.output().lines().anyMatch(l -> l.startsWith("FAIL  sink") && l.contains(w.expected())),
                "probe has no FAIL line for the sink with '" + w.expected() + "':\n" + r.output());
    }

    /** kill -9 after a checkpoint, restore with another sink parallelism; the target ends exactly as generated. */
    @Test
    protected void killAndRestoreEndsExactlyAsGenerated() throws Exception {
        fixture.prepareTarget();
        Path chk = arus.work().resolve("checkpoints");
        Path f = pipeline("conformance", fixture.sink(), changes(), 2);
        Process p = arus.start("run1.log", "run", f.toString(), "--checkpoints", chk.toString());
        try {
            Arus.await(() -> Arus.hasCheckpoint(chk) && !fixture.readTarget().isEmpty(), Duration.ofMinutes(2),
                    () -> "no checkpoint and nothing written:\n" + log("run1.log"));
            Arus.kill(p);
            Path f3 = pipeline("conformance", fixture.sink(), changes(), 3);
            p = arus.start("run2.log", "run", f3.toString(), "--checkpoints", chk.toString(), "--restore", "latest");
            assertTrue(p.waitFor(5, TimeUnit.MINUTES), "the bounded job did not finish:\n" + log("run2.log"));
            assertEquals(0, p.exitValue(), log("run2.log"));
        } finally {
            Arus.kill(p);
        }
        Map<Long, Map<String, String>> want = expected(changes());
        Map<Long, Map<String, String>> have = fixture.readTarget();
        List<String> diff = new ArrayList<>();
        for (var e : want.entrySet()) if (!e.getValue().equals(have.get(e.getKey()))) diff.add(e.getKey() + ": want " + e.getValue() + ", got " + have.get(e.getKey()));
        for (Long k : have.keySet()) if (!want.containsKey(k)) diff.add(k + ": deleted or never written, got " + have.get(k));
        assertEquals(List.of(), diff.subList(0, Math.min(10, diff.size())), diff.size() + " rows differ");
        String logs = log("run1.log") + log("run2.log");
        for (String secret : fixture.secrets())
            if (secret != null && secret.length() >= 4) assertTrue(!logs.contains(secret), "a secret appears in the logs");
    }

    /** The generator's final state as text, the form {@link SinkFixture#readTarget()} returns. */
    protected Map<Long, Map<String, String>> expected(int changes) {
        Map<Long, Map<String, String>> out = new LinkedHashMap<>();
        new Workload(11, keys()).finalState(changes).forEach((k, row) -> {
            Map<String, String> m = new LinkedHashMap<>();
            for (int i = 0; i < Workload.COLUMNS.length; i++)
                m.put(Workload.COLUMNS[i], row[i] == null ? null : row[i] instanceof BigDecimal d ? d.toPlainString() : row[i].toString());
            out.put(k, m);
        });
        return out;
    }

    String log(String name) {
        try {
            return arus.log(name);
        } catch (Exception e) {
            return "";
        }
    }
}
