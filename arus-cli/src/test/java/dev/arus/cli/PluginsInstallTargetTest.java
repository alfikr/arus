package dev.arus.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PluginsInstallTargetTest {
    @TempDir Path tmp;

    Path dir() throws IOException { return Files.createDirectories(tmp.resolve("plugins")); }

    @Test
    void targetIsADirectChildOfTheRealDirectory() throws IOException {
        Path dir = dir();
        assertEquals(dir.toRealPath().resolve("acme.orders@1.2.0-rc.1.jar"), Plugins.installTarget(dir, "acme.orders", "1.2.0-rc.1"));

        // a link to the directory is followed once, to its real path; the target is inside the real directory
        Path link = Files.createSymbolicLink(tmp.resolve("link"), dir);
        assertEquals(dir.toRealPath().resolve("acme.orders@1.0.0.jar"), Plugins.installTarget(link, "acme.orders", "1.0.0"));
    }

    @Test
    void traversalInIdOrVersionIsRefused() throws IOException {
        Path dir = dir();
        for (String[] bad : new String[][] {{"acme.orders", "../../../etc/x"}, {"acme.orders", "1.0.0/../../x"},
                {"..", "1.0.0"}, {"acme.orders/..", "1.0.0"}, {"acme.orders", "1.0"}, {"acme.orders", "1.0.0\u0000"},
                {"acme.orders", "/abs"}}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> Plugins.installTarget(dir, bad[0], bad[1]), bad[0] + "@" + bad[1]);
            assertTrue(e.getMessage().startsWith("plugin id") || e.getMessage().startsWith("plugin version"), e.getMessage());
        }
        assertEquals(1, Files.list(tmp).count(), "nothing written outside");
    }

    @Test
    void linksAndNonFilesAtTheTargetAreRefused() throws IOException {
        Path dir = dir();
        Path outside = Files.writeString(tmp.resolve("outside.jar"), "x");

        Path jar = dir.resolve("acme.orders@1.0.0.jar");
        Files.createSymbolicLink(jar, outside);
        assertThrows(IllegalArgumentException.class, () -> Plugins.installTarget(dir, "acme.orders", "1.0.0"));
        Files.delete(jar);

        Files.createDirectory(jar);
        assertThrows(IllegalArgumentException.class, () -> Plugins.installTarget(dir, "acme.orders", "1.0.0"));
        Files.delete(jar);

        // the checksum file is written too: a link there would write outside
        Files.createSymbolicLink(dir.resolve("acme.orders@1.0.0.jar.sha256"), tmp.resolve("elsewhere"));
        assertThrows(IllegalArgumentException.class, () -> Plugins.installTarget(dir, "acme.orders", "1.0.0"));

        // dangling link at the jar
        Files.createSymbolicLink(dir.resolve("acme.orders@2.0.0.jar"), tmp.resolve("missing"));
        assertThrows(IllegalArgumentException.class, () -> Plugins.installTarget(dir, "acme.orders", "2.0.0"));

        // an existing regular file is fine: reinstall compares or replaces it
        Files.writeString(dir.resolve("acme.orders@3.0.0.jar"), "old");
        assertEquals(dir.toRealPath().resolve("acme.orders@3.0.0.jar"), Plugins.installTarget(dir, "acme.orders", "3.0.0"));
    }
}
