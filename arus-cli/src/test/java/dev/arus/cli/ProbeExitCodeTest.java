package dev.arus.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@code probe} and {@code monitor} end with exit code 0 only after they checked something; scripts and cron read 0
 * as "the prerequisites are there" or "the slot is fine". A connector that is not installed, a config the compiler
 * refuses and an unreachable database end with 1.
 */
class ProbeExitCodeTest {
    @TempDir Path tmp;

    static final String SOURCE = "{ id: source, type: cdc, connector: %s, hostname: 127.0.0.1, port: 1, database: d, "
            + "username: u, tables: [public.t], slot: { name: s }%s }";
    static final String SINK = "{ id: sink, type: jdbc, connector: arus.jdbc@0.1.0, url: \"jdbc:postgresql://127.0.0.1:1/d\", "
            + "username: u }";

    int[] probeAndMonitor(String connector, String extra) throws Exception {
        Path pipeline = tmp.resolve("p.yaml");
        Files.writeString(pipeline, "pipeline: p@1\nsource: " + SOURCE.formatted(connector, extra) + "\nsink: " + SINK + "\n");
        return new int[] {Main.probe(new String[] {"probe", pipeline.toString()}),
                Main.monitor(new String[] {"monitor", pipeline.toString()})};
    }

    @Test
    void connectorNotInstalled() throws Exception {
        assertEquals(1, probeAndMonitor("acme.nope@1.0.0", "")[0]);
        assertEquals(1, probeAndMonitor("acme.nope@1.0.0", "")[1]);
    }

    @Test
    void configRefused() throws Exception {
        int[] codes = probeAndMonitor("arus.cdc-postgres@0.1.0", ", chunk_sise: 10");
        assertEquals(1, codes[0]);
        assertEquals(1, codes[1]);
    }

    @Test
    void databaseUnreachable() throws Exception {
        int[] codes = probeAndMonitor("arus.cdc-postgres@0.1.0", "");
        assertEquals(1, codes[0]);
        assertEquals(1, codes[1]);
    }
}
