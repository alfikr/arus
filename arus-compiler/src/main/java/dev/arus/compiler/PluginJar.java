package dev.arus.compiler;

import dev.arus.spi.ConnectorPlugin;
import dev.arus.spi.Spi;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Pattern;

/**
 * Static check of a plugin JAR before it is installed (spec §5.7 "Paket", "Uji kesesuaian"). All plugins of a job share
 * one classloader, so a plugin may take only the Arus SPI and the Flink API from the engine; everything else it needs
 * must be inside the JAR, relocated into its private namespace. The check reads the JAR without running its code:
 * <ul>
 *   <li>one plugin class, named in {@code META-INF/services/dev.arus.spi.ConnectorPlugin}, with
 *       {@code arus-plugin.yaml} in its package, and a descriptor whose {@code spi} and {@code flink} ranges include
 *       this engine;</li>
 *   <li>every class lies in the plugin's package (and below) or in {@code arus.shaded.<id>}, the relocation prefix
 *       of the build template;</li>
 *   <li>every class those classes refer to outside the private namespace is provided by the engine: the JDK, the Arus
 *       SPI, Flink, or SLF4J (Flink's logging API). A reference that the engine satisfies only because it carries the
 *       same library for itself (Jackson, Guava, ...) is an error: it works by accident and breaks when the engine
 *       changes. A reference that nothing satisfies is a warning: an optional dependency of a bundled library, which
 *       fails only if that code is reached.</li>
 * </ul>
 * A reference inside the relocation prefix to a class that is not in the JAR is an optional dependency relocated along
 * with its library, and is not reported, unless the class exists in the engine under its original name: then a
 * bundled library may have expected it from the runtime (as Flink CDC expects Flink's commons-lang3), relocation
 * pointed the reference into the plugin, and the class is missing there. That is a warning, not an error: a static
 * check cannot tell whether the code is reached (Flink CDC refers to Calcite and Janino for transforms Arus does not
 * use). The conformance tests run the plugin and catch what is reached.
 */
public final class PluginJar {
    public enum Level { ERROR, WARN }

    public record Finding(Level level, String message) {
        @Override public String toString() { return level + " " + message; }
    }

    public record Report(Path jar, String sha256, Descriptor descriptor, String pluginClass, List<Finding> findings) {
        public boolean ok() { return findings.stream().noneMatch(f -> f.level() == Level.ERROR); }

        public String ref() { return descriptor == null ? jar.getFileName().toString() : descriptor.ref(); }
    }

    static final String SERVICES = "META-INF/services/" + ConnectorPlugin.class.getName();
    private static final Pattern VERSIONED = Pattern.compile("META-INF/versions/\\d+/(.*)");

    private final ClassLoader engine;
    private final String flinkVersion;

    /**
     * @param engine       classloader of the engine's provided classes (Arus SPI, Flink); references into those
     *                     packages must resolve here
     * @param flinkVersion Flink version of the runtime, checked against the descriptor's {@code flink} range
     */
    public PluginJar(ClassLoader engine, String flinkVersion) {
        this.engine = engine;
        this.flinkVersion = flinkVersion;
    }

    /** Private relocation prefix of a plugin id, as in the build template: {@code arus.shaded.arus_cdc_postgres}. */
    public static String shadedPrefix(String id) {
        return "arus.shaded." + id.replaceAll("[^A-Za-z0-9]", "_");
    }

    public static String sha256(Path file) throws IOException {
        try (InputStream in = Files.newInputStream(file)) {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] buf = new byte[1 << 16];
            for (int n; (n = in.read(buf)) > 0; ) md.update(buf, 0, n);
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public Report check(Path jar) throws IOException {
        List<Finding> f = new ArrayList<>();
        String sha = sha256(jar);
        try (JarFile jf = new JarFile(jar.toFile(), false)) {
            // 1. the plugin class and its descriptor
            JarEntry services = jf.getJarEntry(SERVICES);
            if (services == null) {
                f.add(new Finding(Level.ERROR, "no " + SERVICES + ": the JAR does not name its plugin class"));
                return new Report(jar, sha, null, null, f);
            }
            List<String> impls = serviceEntries(jf, services);
            if (impls.size() != 1) {
                f.add(new Finding(Level.ERROR, SERVICES + " names " + impls.size() + " classes " + impls
                        + "; one plugin is one JAR"));
                if (impls.isEmpty()) return new Report(jar, sha, null, null, f);
            }
            String pluginClass = impls.get(0);
            String own = pluginClass.contains(".") ? pluginClass.substring(0, pluginClass.lastIndexOf('.')) : "";
            if (jf.getJarEntry(pluginClass.replace('.', '/') + ".class") == null)
                f.add(new Finding(Level.ERROR, "plugin class " + pluginClass + " is not in the JAR"));
            String descPath = (own.isEmpty() ? "" : own.replace('.', '/') + "/") + "arus-plugin.yaml";
            JarEntry de = jf.getJarEntry(descPath);
            Descriptor d = null;
            if (de == null) {
                f.add(new Finding(Level.ERROR, "no descriptor " + descPath + " next to the plugin class"));
            } else {
                try (InputStream in = jf.getInputStream(de)) {
                    d = PluginRegistry.YAML.readValue(in, Descriptor.class);
                    descriptorChecks(d, f);
                } catch (IOException e) {
                    f.add(new Finding(Level.ERROR, "descriptor " + descPath + " cannot be read: " + firstLine(e.getMessage())));
                }
            }
            if (own.isEmpty()) {
                f.add(new Finding(Level.ERROR, "the plugin class is in the unnamed package; it needs a package of its own"));
                return new Report(jar, sha, d, pluginClass, f);
            }

            // 2. classes in the JAR, 3. their references
            String shaded = d == null || d.id() == null ? null : shadedPrefix(d.id());
            List<String> privatePrefixes = new ArrayList<>(List.of(own.replace('.', '/') + "/"));
            if (shaded != null) privatePrefixes.add(shaded.replace('.', '/') + "/");
            Map<String, Integer> outside = new TreeMap<>();
            Map<String, Set<String>> leaked = new TreeMap<>(), absent = new TreeMap<>(), flink = new TreeMap<>(),
                    unbundled = new TreeMap<>();
            Set<String> inJar = new java.util.HashSet<>();
            for (Enumeration<JarEntry> en = jf.entries(); en.hasMoreElements(); ) {
                String n = en.nextElement().getName();
                if (n.endsWith(".class")) inJar.add(n.substring(0, n.length() - ".class".length()));
            }
            String shadedPath = shaded == null ? null : shaded.replace('.', '/') + "/";
            for (Enumeration<JarEntry> en = jf.entries(); en.hasMoreElements(); ) {
                JarEntry e = en.nextElement();
                String name = e.getName();
                var m = VERSIONED.matcher(name);
                if (m.matches()) name = m.group(1);
                if (!name.endsWith(".class") || name.endsWith("module-info.class") || name.endsWith("package-info.class")) continue;
                String cls = name.substring(0, name.length() - ".class".length());
                if (!isPrivate(cls, privatePrefixes)) {
                    outside.merge(group(cls), 1, Integer::sum);
                    continue;
                }
                byte[] bytes;
                try (InputStream in = jf.getInputStream(e)) {
                    bytes = in.readAllBytes();
                }
                for (String ref : referencedClasses(bytes)) {
                    if (shadedPath != null && ref.startsWith(shadedPath) && !inJar.contains(ref)) {
                        String original = ref.substring(shadedPath.length());
                        if (engine.getResource(original + ".class") != null)
                            unbundled.computeIfAbsent(group(original), k -> new LinkedHashSet<>()).add(original.replace('/', '.'));
                        continue;
                    }
                    if (isPrivate(ref, privatePrefixes)) continue;
                    Map<String, Set<String>> into = switch (provided(ref)) {
                        case PROVIDED -> null;
                        case NOT_PROVIDED -> flink;
                        case ENGINE_ONLY -> leaked;
                        case NOWHERE -> absent;
                    };
                    if (into != null) into.computeIfAbsent(group(ref), k -> new LinkedHashSet<>()).add(ref.replace('/', '.'));
                }
            }
            String relocate = shaded == null ? "the plugin's private package" : shaded;
            if (!outside.isEmpty()) {
                int total = outside.values().stream().mapToInt(Integer::intValue).sum();
                f.add(new Finding(Level.ERROR, "bundles " + total + " classes outside its private packages ("
                        + own + ", " + relocate + "): " + summary(outside) + hint(outside.keySet(), relocate)));
            }
            if (!leaked.isEmpty())
                f.add(new Finding(Level.ERROR, "refers to classes it neither bundles nor may take from the engine, which "
                        + "has them only for itself: " + refs(leaked) + "; shade them into " + relocate));
            if (!unbundled.isEmpty())
                f.add(new Finding(Level.WARN, "relocated references to classes that are not in the plugin but exist under "
                        + "their original names in the engine, so a bundled library may expect them from the runtime: "
                        + refs(unbundled) + "; if that code is reached, add those libraries to the plugin's dependencies, "
                        + "the runtime does not provide them to plugins"));
            if (!flink.isEmpty())
                f.add(new Finding(Level.WARN, "refers to Flink classes this runtime does not provide: " + refs(flink)
                        + "; fine if that code is never reached, else check the plugin's Flink version and artifacts"));
            if (!absent.isEmpty())
                f.add(new Finding(Level.WARN, "refers to classes that are nowhere (optional dependencies?): " + refs(absent)
                        + "; such code fails if it is reached. Relocating them too keeps them private."));

            // 4. service files name private classes; their interfaces are private or provided
            for (Enumeration<JarEntry> en = jf.entries(); en.hasMoreElements(); ) {
                JarEntry e = en.nextElement();
                if (!e.getName().startsWith("META-INF/services/") || e.isDirectory() || e.getName().equals(SERVICES)) continue;
                String iface = e.getName().substring("META-INF/services/".length()).replace('.', '/');
                if (!isPrivate(iface, privatePrefixes) && provided(iface) != Provision.PROVIDED)
                    f.add(new Finding(Level.ERROR, "service file " + e.getName() + " registers an interface outside the "
                            + "plugin that the engine does not provide; it would be read by another plugin's ServiceLoader"));
                for (String impl : serviceEntries(jf, e))
                    if (!isPrivate(impl.replace('.', '/'), privatePrefixes))
                        f.add(new Finding(Level.ERROR, "service file " + e.getName() + " names " + impl
                                + ", outside the plugin's private packages"));
            }
            return new Report(jar, sha, d, pluginClass, f);
        }
    }

    private void descriptorChecks(Descriptor d, List<Finding> f) {
        if (d.id() == null || d.version() == null || d.kind() == null) {
            f.add(new Finding(Level.ERROR, "descriptor needs id, version and kind"));
            return;
        }
        if (!d.id().matches("[a-z0-9]+(\\.[a-z0-9][a-z0-9-]*)+"))
            f.add(new Finding(Level.ERROR, "id " + d.id() + " needs a namespace, e.g. acme.my-source (lower case)"));
        range("spi", d.spi(), Spi.VERSION, f);
        range("flink", d.flink(), flinkVersion, f);
        if (d.stateVersion() == null)
            f.add(new Finding(Level.WARN, "descriptor has no state_version; restores cannot tell state formats apart"));
    }

    private static void range(String name, String range, String version, List<Finding> f) {
        if (range == null) {
            f.add(new Finding(Level.ERROR, "descriptor has no " + name + " range"));
            return;
        }
        try {
            if (version != null && !VersionRange.parse(range).contains(version))
                f.add(new Finding(Level.ERROR, name + " " + range + " does not include this engine's " + name + " " + version));
        } catch (IllegalArgumentException e) {
            f.add(new Finding(Level.ERROR, name + ": " + e.getMessage()));
        }
    }

    private static boolean isPrivate(String cls, List<String> prefixes) {
        for (String p : prefixes) if (cls.startsWith(p)) return true;
        return false;
    }

    private enum Provision { PROVIDED, NOT_PROVIDED, ENGINE_ONLY, NOWHERE }

    /** Whether a class outside the plugin comes from the JDK or a provided engine package, or from where else. */
    private Provision provided(String cls) {
        String res = cls + ".class";
        boolean inEngine = engine.getResource(res) != null;
        if (cls.startsWith("dev/arus/spi/") || cls.startsWith("org/slf4j/")
                || cls.startsWith("org/apache/flink/") && !cls.startsWith("org/apache/flink/cdc/"))
            return inEngine ? Provision.PROVIDED : Provision.NOT_PROVIDED;
        if (ClassLoader.getPlatformClassLoader().getResource(res) != null) return Provision.PROVIDED;
        return inEngine ? Provision.ENGINE_ONLY : Provision.NOWHERE;
    }

    private static String refs(Map<String, Set<String>> groups) {
        StringBuilder sb = new StringBuilder();
        groups.forEach((g, refs) -> sb.append(sb.isEmpty() ? "" : "; ").append(g).append(" (")
                .append(refs.size()).append(", e.g. ").append(refs.iterator().next()).append(')'));
        return sb.toString();
    }

    private static String group(String cls) {
        String[] p = cls.split("/");
        int n = Math.min(p.length - 1, 3);
        return n <= 0 ? "(unnamed package)" : String.join(".", java.util.Arrays.copyOf(p, n));
    }

    private static String summary(Map<String, Integer> groups) {
        StringBuilder sb = new StringBuilder();
        int shown = 0;
        for (var e : groups.entrySet().stream().sorted((a, b) -> b.getValue() - a.getValue()).toList()) {
            if (shown++ == 8) {
                sb.append(", … ").append(groups.size() - 8).append(" more packages");
                break;
            }
            sb.append(sb.isEmpty() ? "" : ", ").append(e.getKey()).append(" (").append(e.getValue()).append(')');
        }
        return sb.toString();
    }

    private static String hint(Set<String> groups, String relocate) {
        if (groups.stream().anyMatch(g -> g.startsWith("dev.arus.spi")))
            return "; the Arus SPI comes from the engine: declare dev.arus:arus-spi provided";
        if (groups.stream().anyMatch(g -> g.startsWith("org.apache.flink") && !g.startsWith("org.apache.flink.cdc")))
            return "; Flink comes from the runtime: declare Flink artifacts provided";
        return "; relocate them under " + relocate + " (build template arus-plugin-parent)";
    }

    private static List<String> serviceEntries(JarFile jf, JarEntry e) throws IOException {
        List<String> out = new ArrayList<>();
        try (InputStream in = jf.getInputStream(e)) {
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                String s = line.replaceAll("#.*", "").trim();
                if (!s.isEmpty()) out.add(s);
            }
        }
        return out;
    }

    /** Internal names of the classes in a class file's constant pool (CONSTANT_Class), array types unwrapped. */
    static Set<String> referencedClasses(byte[] classFile) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(classFile));
        if (in.readInt() != 0xCAFEBABE) throw new IOException("not a class file");
        in.readUnsignedShort();
        in.readUnsignedShort();
        int n = in.readUnsignedShort();
        String[] utf8 = new String[n];
        int[] classIdx = new int[n];
        int classes = 0;
        for (int i = 1; i < n; i++) {
            int tag = in.readUnsignedByte();
            switch (tag) {
                case 1 -> utf8[i] = in.readUTF();
                case 7 -> classIdx[classes++] = in.readUnsignedShort();
                case 8, 16, 19, 20 -> in.readUnsignedShort();
                case 3, 4, 9, 10, 11, 12, 17, 18 -> in.readInt();
                case 5, 6 -> {
                    in.readLong();
                    i++;
                }
                case 15 -> {
                    in.readUnsignedByte();
                    in.readUnsignedShort();
                }
                default -> throw new IOException("unknown constant pool tag " + tag);
            }
        }
        Set<String> out = new LinkedHashSet<>();
        for (int k = 0; k < classes; k++) {
            String s = utf8[classIdx[k]];
            if (s == null) continue;
            int a = 0;
            while (a < s.length() && s.charAt(a) == '[') a++;
            if (a > 0) {
                if (s.charAt(a) != 'L') continue;   // primitive array
                s = s.substring(a + 1, s.length() - 1);
            }
            out.add(s);
        }
        return out;
    }

    private static String firstLine(String s) {
        return s == null ? "" : s.split("\n", 2)[0];
    }
}
