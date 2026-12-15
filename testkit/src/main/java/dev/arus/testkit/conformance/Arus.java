package dev.arus.testkit.conformance;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * The arus CLI as a separate process, the way an operator runs it, with a plugin directory of its own.
 *
 * Where arus is: system property {@code arus.home}, the directory of arus.jar; else {@code arus-cli/target} in the
 * current directory or one of its parents (the Arus source tree).
 */
public final class Arus {
    private final Path jar;
    private final Path plugins;
    private final Path work;
    private final Map<String, String> env = new HashMap<>();

    private Arus(Path jar, Path plugins, Path work) {
        this.jar = jar;
        this.plugins = plugins;
        this.work = work;
    }

    public static Path home() {
        String h = System.getProperty("arus.home");
        if (h != null) return Path.of(h);
        for (Path d = Path.of("").toAbsolutePath(); d != null; d = d.getParent()) {
            Path t = d.resolve("arus-cli/target");
            if (Files.exists(t.resolve("arus.jar"))) return t;
        }
        throw new IllegalStateException("arus.jar not found: set -Darus.home to the directory of arus.jar");
    }

    /** An empty plugin directory under {@code work}; install the plugins a test needs. */
    public static Arus in(Path work) throws IOException {
        Path jar = home().resolve("arus.jar");
        if (!Files.exists(jar)) throw new IllegalStateException("no arus.jar in " + jar.getParent());
        return new Arus(jar, Files.createDirectories(work.resolve("plugins")), work);
    }

    public Path work() { return work; }

    public Path plugins() { return plugins; }

    /** Environment of every arus process, e.g. the secrets that pipelines reference as {@code ${env:...}}. */
    public Arus env(String name, String value) {
        env.put(name, value);
        return this;
    }

    public record Result(int exit, String output) {
        @Override public String toString() { return "exit " + exit + "\n" + output; }
    }

    static final Set<String> PIPELINE_COMMANDS = Set.of("validate", "probe", "monitor", "run", "deploy", "plugins");

    public Process start(String log, String... args) throws IOException {
        List<String> cmd = new ArrayList<>(List.of(java(), "-Xmx1g", "-jar", jar.toString()));
        cmd.addAll(List.of(args));
        if (args.length > 0 && (PIPELINE_COMMANDS.contains(args[0]) || args.length > 1 && args[1].equals("install"))
                && !List.of(args).contains("--plugins")) {
            cmd.add("--plugins");
            cmd.add(plugins.toString());
        }
        ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(work.resolve(log).toFile()));
        pb.environment().putAll(env);
        return pb.start();
    }

    public Result run(String log, Duration timeout, String... args) throws Exception {
        Process p = start(log, args);
        if (!p.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            p.destroyForcibly().waitFor();
            throw new AssertionError("arus " + String.join(" ", args) + " did not end within " + timeout + "\n" + log(log));
        }
        return new Result(p.exitValue(), log(log));
    }

    public Result run(String log, String... args) throws Exception { return run(log, Duration.ofMinutes(3), args); }

    /** Installs a plugin JAR; the install runs the JAR check of spec §5.7 and fails the test when it refuses. */
    public Result install(Path pluginJar) throws Exception {
        Result r = run("install-" + pluginJar.getFileName() + ".log", "plugin", "install", pluginJar.toString());
        if (r.exit() != 0) throw new AssertionError("arus plugin install refused " + pluginJar + ":\n" + r.output());
        return r;
    }

    public String log(String log) throws IOException {
        Path l = work.resolve(log);
        return Files.exists(l) ? Files.readString(l) : "";
    }

    /** kill -9: no shutdown hook, no cancel, no final checkpoint. */
    public static void kill(Process p) throws InterruptedException {
        p.destroyForcibly();
        p.waitFor(30, TimeUnit.SECONDS);
    }

    public static boolean hasCheckpoint(Path dir) {
        if (!Files.isDirectory(dir)) return false;
        try (Stream<Path> s = Files.walk(dir, 3)) {
            return s.anyMatch(p -> p.getFileName().toString().equals("_metadata"));
        } catch (IOException e) {
            return false;
        }
    }

    /** The Prometheus endpoint of {@code run --metrics-port}, or "" when it does not answer. */
    public static String scrape(int port) {
        try {
            HttpResponse<String> r = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port))
                    .timeout(Duration.ofSeconds(5)).build(), HttpResponse.BodyHandlers.ofString());
            return r.body();
        } catch (Exception e) {
            return "";
        }
    }

    static String java() {
        return Path.of(System.getProperty("java.home"), "bin", "java").toString();
    }

    public interface Check { boolean ok() throws Exception; }

    /** Polls until the check holds; the message of the failure is built only then. */
    public static void await(Check check, Duration timeout, java.util.function.Supplier<String> failure) throws Exception {
        long end = System.nanoTime() + timeout.toNanos();
        Exception last = null;
        while (System.nanoTime() < end) {
            try {
                if (check.ok()) return;
                last = null;
            } catch (Exception e) {
                last = e;
            }
            Thread.sleep(500);
        }
        throw new AssertionError(failure.get() + (last == null ? "" : "\nlast error: " + last));
    }
}
