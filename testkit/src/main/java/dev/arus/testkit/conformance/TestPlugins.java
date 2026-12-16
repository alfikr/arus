package dev.arus.testkit.conformance;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

/**
 * The test kit's own plugins: {@code arus.testkit-capture} (sink) and {@code arus.testkit-generate} (source). From
 * system properties {@code arus.testkit.capture} and {@code arus.testkit.generate} (paths of the plugin JARs), else
 * from {@code testkit/plugins/<name>/target} in the Arus source tree.
 */
public final class TestPlugins {
    private TestPlugins() {}

    public static final String CAPTURE = "arus.testkit-capture@0.1.0", GENERATE = "arus.testkit-generate@0.1.0";

    public static Path capture() { return find("capture"); }

    public static Path generate() { return find("generate"); }

    static Path find(String name) {
        String p = System.getProperty("arus.testkit." + name);
        if (p != null) return Path.of(p);
        for (Path d = Path.of("").toAbsolutePath(); d != null; d = d.getParent()) {
            Path t = d.resolve("testkit/plugins/" + name + "/target");
            if (Files.isDirectory(t)) {
                try (Stream<Path> s = Files.list(t)) {
                    var jar = s.filter(f -> f.getFileName().toString().endsWith("-plugin.jar")).findFirst();
                    if (jar.isPresent()) return jar.get();
                } catch (IOException ignored) {
                    // try the parent
                }
            }
        }
        throw new IllegalStateException("plugin JAR of arus.testkit-" + name + " not found: set -Darus.testkit." + name);
    }

    static String indent(String yaml) {
        return yaml.strip().lines().map(l -> "  " + l).reduce((a, b) -> a + "\n" + b).orElse("");
    }
}
