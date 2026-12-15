package dev.arus.compiler;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.arus.spi.ConnectorPlugin;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.ServiceLoader;

/**
 * Plugins visible to one job classloader (spec §5.7: one classloader per job, no per-plugin loaders).
 * A plugin is its {@link ConnectorPlugin} implementation plus its {@code arus-plugin.yaml}; both must agree on
 * the id, and a reference {@code id@version} must match the installed version exactly (versions are immutable).
 */
public final class PluginRegistry {
    public record Installed(Descriptor descriptor, ConnectorPlugin plugin) {}

    static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true);

    private final Map<String, Installed> byRef;

    private PluginRegistry(Map<String, Installed> byRef) { this.byRef = Collections.unmodifiableMap(byRef); }

    /**
     * Each plugin ships its descriptor as {@code arus-plugin.yaml} in the package of its {@link ConnectorPlugin}
     * class, so plugins bundled into one jar (the CLI's shaded jar) do not overwrite each other's descriptor.
     */
    public static PluginRegistry discover(ClassLoader cl) {
        Map<String, Installed> byRef = new LinkedHashMap<>();
        Map<String, String> ids = new LinkedHashMap<>();
        for (ConnectorPlugin p : ServiceLoader.load(ConnectorPlugin.class, cl)) {
            URL u = p.getClass().getResource("arus-plugin.yaml");
            if (u == null)
                throw new IllegalStateException("plugin " + p.id() + " has no arus-plugin.yaml next to "
                        + p.getClass().getName());
            Descriptor d;
            try (InputStream in = u.openStream()) {
                d = YAML.readValue(in, Descriptor.class);
            } catch (IOException e) {
                throw new IllegalStateException("cannot read the descriptor of plugin " + p.id() + " (" + u + ")", e);
            }
            if (!d.id().equals(p.id()))
                throw new IllegalStateException("plugin class " + p.getClass().getName() + " says id " + p.id()
                        + " but its descriptor says " + d.id());
            compatible(d, "spi", d.spi(), dev.arus.spi.Spi.VERSION);
            String flink = org.apache.flink.runtime.util.EnvironmentInformation.getVersion();
            if (flink != null && !flink.startsWith("<")) compatible(d, "flink", d.flink(), flink);
            String prev = ids.put(d.id(), d.version());
            if (prev != null)
                throw new IllegalStateException("plugin " + d.id() + " installed twice (" + prev + " and "
                        + d.version() + ") in one classloader");
            byRef.put(d.ref(), new Installed(d, p));
        }
        return new PluginRegistry(byRef);
    }

    /** An engine upgrade can leave an installed plugin behind; it is refused rather than loaded into a job. */
    private static void compatible(Descriptor d, String what, String range, String version) {
        if (range != null && !VersionRange.parse(range).contains(version))
            throw new IllegalStateException("plugin " + d.ref() + " supports " + what + " " + range + ", this engine has "
                    + version);
    }

    public Installed find(String ref) { return byRef.get(ref); }

    public Map<String, Installed> all() { return byRef; }
}
