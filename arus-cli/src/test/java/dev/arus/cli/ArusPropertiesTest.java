package dev.arus.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ArusPropertiesTest {
    @TempDir Path dir;

    @AfterEach
    void reset() { Main.props = ArusProperties.NONE; }

    Path write(String name, String text) throws Exception {
        Path f = dir.resolve(name);
        Files.createDirectories(f.getParent());
        Files.writeString(f, text);
        return f;
    }

    @Test
    void searchOrderIsOptionThenVariableThenWorkingFolderThenJarFolder() throws Exception {
        Path cwd = dir.resolve("cwd"), jar = dir.resolve("jar");
        write("jar/arus.properties", "events=jar");
        assertEquals("jar", ArusProperties.find(new String[] {"run"}, Map.of(), cwd, jar).option("run", "events"));
        write("cwd/arus.properties", "events=cwd");
        assertEquals("cwd", ArusProperties.find(new String[] {"run"}, Map.of(), cwd, jar).option("run", "events"));
        write("env.properties", "events=env");
        assertEquals("env", ArusProperties.find(new String[] {"run"}, Map.of("ARUS_CONFIG", dir.resolve("env.properties").toString()),
                cwd, jar).option("run", "events"));
        write("cwd/named.properties", "events=named");
        assertEquals("named", ArusProperties.find(new String[] {"run", "p.yaml", "--config", "named.properties"},
                Map.of("ARUS_CONFIG", "env.properties"), cwd, jar).option("run", "events"));

        var e = assertThrows(IllegalArgumentException.class,
                () -> ArusProperties.find(new String[] {"run", "--config", "missing.properties"}, Map.of(), cwd, jar));
        assertTrue(e.getMessage().contains("does not exist"), e.getMessage());
        assertNull(ArusProperties.find(new String[] {"run"}, Map.of(), dir.resolve("empty"), null).file, "no file is fine");
    }

    @Test
    void unknownKeysAreErrors() throws Exception {
        Path f = write("arus.properties", """
                metrics-port=9249
                run.progres-step=5
                runn.events=x
                connector.nothing=1
                connector.arus.jdbc.max_buffered_rows=50000
                """);
        var e = assertThrows(IllegalArgumentException.class, () -> ArusProperties.load(f));
        assertTrue(e.getMessage().contains("key connector.nothing (connector.<plugin id>.<key>)"), e.getMessage());
        assertTrue(!e.getMessage().contains("metrics-port") && !e.getMessage().contains("max_buffered_rows"), e.getMessage());
        assertTrue(e.getMessage().contains("option run.progres-step (did you mean progress-step?)"), e.getMessage());
        assertTrue(e.getMessage().contains("key runn.events (runn is not a command)"), e.getMessage());
    }

    @Test
    void commandLineThenCommandThenAllThenDefault() throws Exception {
        Main.props = ArusProperties.load(write("arus.properties", """
                progress-step=7
                run.progress-step=5
                monitor-interval=60
                """));
        assertEquals("3", Main.opt(new String[] {"run", "p.yaml", "--progress-step", "3"}, "--progress-step", "10"));
        assertEquals("5", Main.opt(new String[] {"run", "p.yaml"}, "--progress-step", "10"));
        assertEquals("7", Main.opt(new String[] {"deploy", "p.yaml"}, "--progress-step", "10"));
        assertEquals("60", Main.opt(new String[] {"run", "p.yaml"}, "--monitor-interval", "30"));
        assertEquals("10", Main.opt(new String[] {"run", "p.yaml"}, "--metrics-port", "10"));
    }

    @Test
    void connectorDefaultsAreNestedByPluginId() throws Exception {
        ArusProperties p = ArusProperties.load(write("arus.properties", """
                connector.arus.cdc-postgres.chunk_size=20000
                connector.arus.cdc-postgres.slot.warn_lag_mb=1024
                connector.arus.jdbc.max_buffered_rows=50000
                connector.acme.typo.x=1
                """));
        assertEquals(Map.of("chunk_size", "20000", "slot", Map.of("warn_lag_mb", "1024")), p.connectorDefaults("arus.cdc-postgres"));
        assertEquals(Map.of("max_buffered_rows", "50000"), p.connectorDefaults("arus.jdbc"));
        assertEquals(Map.of(), p.connectorDefaults("arus.other"));
        assertEquals(List.of("connector.acme.typo.x"), p.unknownConnectors(Set.of("arus.cdc-postgres", "arus.jdbc")));
    }
}
