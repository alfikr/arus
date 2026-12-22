package dev.arus.cli;

import dev.arus.compiler.Descriptor;
import dev.arus.compiler.PluginJar;
import dev.arus.compiler.PluginRegistry;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Installed plugins (spec §5.7): a directory of {@code <id>@<version>.jar}, each with the SHA-256 recorded when it was
 * installed ({@code .jar.sha256}), and {@code install.log}, the audit of installations. Only the deployment admin
 * installs plugins; {@code arus plugin install} checks the JAR first ({@link PluginJar}) and refuses to replace an
 * installed version with different bytes, because installed versions are immutable.
 *
 * A pipeline loads only the plugins it names, into one classloader (one classloader per job), after checking each
 * JAR's hash again. The same JARs go to Flink as the job's user JARs ({@code pipeline.jars}).
 */
final class Plugins {
    private Plugins() {}

    record Loaded(ClassLoader loader, PluginRegistry registry, List<Path> jars) {}

    /** {@code --plugins}, else {@code ARUS_PLUGINS}, else {@code plugins} in arus.properties, else {@code plugins/} next to arus.jar. */
    static Path dir(String[] args) {
        String d = Main.optEnv(args, "--plugins", "ARUS_PLUGINS");
        if (d != null) return Path.of(d).toAbsolutePath();
        try {
            Path jar = Path.of(Main.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            return (Files.isDirectory(jar) ? jar : jar.getParent()).resolve("plugins");
        } catch (Exception e) {
            return Path.of("plugins").toAbsolutePath();
        }
    }

    /** ref → JAR of every installed plugin. */
    static Map<String, Path> installed(Path dir) throws IOException {
        Map<String, Path> out = new TreeMap<>();
        if (!Files.isDirectory(dir)) return out;
        try (Stream<Path> s = Files.list(dir)) {
            s.filter(p -> p.getFileName().toString().endsWith(".jar")).forEach(p -> {
                String n = p.getFileName().toString();
                out.put(n.substring(0, n.length() - ".jar".length()), p);
            });
        }
        return out;
    }

    /** The named plugins, hash-checked, in one classloader over the engine's. Unknown refs are left to the compiler. */
    static Loaded load(Path dir, Collection<String> refs) throws IOException {
        Map<String, Path> all = installed(dir);
        List<Path> jars = new ArrayList<>();
        List<URL> urls = new ArrayList<>();
        for (String ref : refs) {
            Path jar = ref == null ? null : all.get(ref);
            if (jar == null || jars.contains(jar)) continue;
            verify(ref, jar);
            jars.add(jar);
            urls.add(url(jar));
        }
        ClassLoader cl = new URLClassLoader("arus-plugins", urls.toArray(URL[]::new), Main.class.getClassLoader());
        return new Loaded(cl, PluginRegistry.discover(cl), jars);
    }

    static void verify(String ref, Path jar) throws IOException {
        Path sum = sumFile(jar);
        if (!Files.exists(sum))
            throw new IllegalArgumentException("plugin " + ref + " has no recorded hash (" + sum.getFileName()
                    + "); install it with arus plugin install");
        String want = Files.readString(sum, StandardCharsets.UTF_8).trim().split("\\s+")[0];
        String have = PluginJar.sha256(jar);
        if (!want.equalsIgnoreCase(have))
            throw new IllegalArgumentException("plugin " + ref + " changed since it was installed (sha256 " + have
                    + ", installed " + want + "); installed versions are immutable");
    }

    static URL url(Path p) {
        try {
            return p.toUri().toURL();
        } catch (MalformedURLException e) {
            throw new IllegalStateException(e);
        }
    }

    static Path sumFile(Path jar) { return jar.resolveSibling(jar.getFileName() + ".sha256"); }

    static PluginJar checker() {
        String flink = org.apache.flink.runtime.util.EnvironmentInformation.getVersion();
        return new PluginJar(Main.class.getClassLoader(), flink == null || flink.startsWith("<") ? null : flink);
    }

    static void print(PluginJar.Report r) {
        String kind = r.descriptor() == null || r.descriptor().kind() == null ? "?" : r.descriptor().kind().name().toLowerCase();
        System.out.println(r.ref() + "  " + kind + "  sha256 " + r.sha256() + "  " + (r.ok() ? "ok" : "REFUSED"));
        for (PluginJar.Finding f : r.findings()) System.out.println("  " + f);
    }

    /** {@code arus plugin check <jar>}: 0 when the JAR may be installed. */
    static int check(String[] args) throws IOException {
        PluginJar.Report r = checker().check(Path.of(Main.arg(args, 2)));
        print(r);
        return r.ok() ? 0 : 1;
    }

    /** {@code arus plugin install <jar> [--plugins DIR]}. */
    static int install(String[] args) throws IOException {
        Path src = Path.of(Main.arg(args, 2)).toAbsolutePath().normalize();
        PluginJar.Report r = checker().check(src);
        print(r);
        if (!r.ok()) return 1;
        Path dir = dir(args);
        Files.createDirectories(dir);
        Path target;
        try {
            target = installTarget(dir, r.descriptor().id(), r.descriptor().version());
        } catch (IllegalArgumentException e) {
            System.err.println("arus: refused: " + e.getMessage());
            return 1;
        }
        dir = target.getParent();
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            String have = Files.exists(sumFile(target)) ? Files.readString(sumFile(target)).trim().split("\\s+")[0] : "";
            if (have.equalsIgnoreCase(r.sha256()) && PluginJar.sha256(target).equalsIgnoreCase(r.sha256())) {
                System.out.println("arus: " + r.ref() + " is already installed in " + dir);
                return 0;
            }
            System.err.println("arus: " + r.ref() + " is installed with other contents; installed versions are immutable, "
                    + "give the plugin a new version");
            return 1;
        }
        Path tmp = Files.createTempFile(dir, ".install-", ".jar");
        Files.copy(src, tmp, StandardCopyOption.REPLACE_EXISTING);
        if (!PluginJar.sha256(tmp).equalsIgnoreCase(r.sha256())) {
            Files.deleteIfExists(tmp);
            System.err.println("arus: " + src + " changed while it was installed");
            return 1;
        }
        Files.writeString(sumFile(target), r.sha256() + "  " + target.getFileName() + "\n", StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
        Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE);
        String audit = Instant.now() + " install " + r.ref() + " sha256=" + r.sha256() + " from=" + src
                + " by=" + System.getProperty("user.name") + "\n";
        Files.writeString(dir.resolve("install.log"), audit, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        System.out.println("arus: installed " + r.ref() + " in " + dir);
        return 0;
    }

    /**
     * Where a plugin is installed: {@code <id>@<version>.jar} directly in the installation directory. Id and version
     * are checked strictly before they form a file name ({@link Descriptor#jarFileName}); the directory is resolved to
     * its real path, and the normalized target, as well as its {@code .sha256} file, must be a direct child of it and
     * neither a link nor anything but a regular file. Each check alone would stop a traversal; both stay, so a later
     * change to one does not open the other.
     */
    static Path installTarget(Path dir, String id, String version) throws IOException {
        String name = Descriptor.jarFileName(id, version);
        Path base = dir.toRealPath();
        Path target = base.resolve(name).normalize();
        for (Path p : List.of(target, sumFile(target))) {
            if (!base.equals(p.getParent()))
                throw new IllegalArgumentException(p + " is outside the plugin directory " + base);
            if (Files.isSymbolicLink(p) || Files.exists(p, LinkOption.NOFOLLOW_LINKS) && !Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
                throw new IllegalArgumentException(p + " exists and is not a regular file");
        }
        return target;
    }

    /** {@code arus plugins}: installed plugins with kind and node type. */
    static int list(String[] args) throws IOException {
        Path dir = dir(args);
        Map<String, Path> all = installed(dir);
        if (all.isEmpty()) System.err.println("arus: no plugins installed in " + dir);
        for (var e : all.entrySet()) {
            Loaded l = load(dir, List.of(e.getKey()));
            l.registry().all().forEach((ref, i) -> System.out.println(ref + "  " + i.descriptor().kind().name().toLowerCase()
                    + "  type " + i.descriptor().nodeType()));
        }
        return 0;
    }
}
