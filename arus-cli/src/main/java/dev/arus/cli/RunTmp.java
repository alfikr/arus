package dev.arus.cli;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.stream.Stream;

/**
 * The local cluster's temporary directory ({@code io.tmp.dirs}), one per {@code arus run} process:
 * {@code <java.io.tmpdir>/arus-run-<pid>}.
 *
 * Flink extracts its RPC system (a jar of about 20 MB) into that directory at every cluster start and deletes it only
 * when the cluster closes. A process that is killed leaves it behind, and on a tmpfs those jars fill memory. With a
 * directory per process, every start removes the directories of processes that are no longer alive, and a normal
 * exit removes its own.
 */
final class RunTmp {
    static final String PREFIX = "arus-run-";

    private RunTmp() {}

    static Path create() throws IOException {
        Path base = Paths.get(System.getProperty("java.io.tmpdir"));
        sweep(base);
        Path own = base.resolve(PREFIX + ProcessHandle.current().pid());
        Files.createDirectories(own);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> delete(own)));
        return own;
    }

    /** Removes the directories of {@code arus run} processes that have ended. */
    static void sweep(Path base) {
        try (Stream<Path> dirs = Files.list(base)) {
            dirs.filter(d -> d.getFileName().toString().startsWith(PREFIX) && Files.isDirectory(d)).forEach(d -> {
                long pid;
                try {
                    pid = Long.parseLong(d.getFileName().toString().substring(PREFIX.length()));
                } catch (NumberFormatException e) {
                    return;
                }
                boolean alive = pid == ProcessHandle.current().pid() || ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false);
                if (!alive) delete(d);
            });
        } catch (IOException ignored) {
            // nothing to sweep
        }
    }

    static void delete(Path dir) {
        try (Stream<Path> all = Files.walk(dir)) {
            all.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                    // in use, or already gone
                }
            });
        } catch (IOException ignored) {
            // already gone
        }
    }
}
