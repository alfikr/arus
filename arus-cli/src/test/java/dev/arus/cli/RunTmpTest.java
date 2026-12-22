package dev.arus.cli;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RunTmpTest {
    @Test
    void sweepRemovesOnlyTheDirectoriesOfEndedProcesses(@TempDir Path base) throws Exception {
        Process ended = new ProcessBuilder("true").start();
        ended.waitFor();
        Path dead = Files.createDirectories(base.resolve(RunTmp.PREFIX + ended.pid()));
        Files.writeString(dead.resolve("flink-rpc-akka_x.jar"), "jar");
        Path own = Files.createDirectories(base.resolve(RunTmp.PREFIX + ProcessHandle.current().pid()));
        Path odd = Files.createDirectories(base.resolve(RunTmp.PREFIX + "x"));
        Path other = Files.createDirectories(base.resolve("flink-something"));

        RunTmp.sweep(base);

        assertFalse(Files.exists(dead));
        assertTrue(Files.exists(own) && Files.exists(odd) && Files.exists(other));
    }
}
