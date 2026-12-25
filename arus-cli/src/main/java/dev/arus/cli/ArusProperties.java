package dev.arus.cli;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

/**
 * {@code arus.properties}: settings of an installation, so they need not be repeated on every command line or in
 * every pipeline.
 *
 * <pre>
 * # options of the CLI, without the leading --; for every command, or for one ({@code run.}, {@code deploy.}, ...)
 * plugins=/opt/arus/plugins
 * flink=http://flink:8081
 * checkpoints=/var/lib/arus/checkpoints        # run: one folder per pipeline below it
 * run.metrics-port=9249
 * run.events=/var/log/arus/events.jsonl
 * run.progress-step=5
 * restart-attempts=10                          # run and deploy: failures in a row before the job ends
 * restart-reset-after=600                      # seconds without a failure after which the count starts over
 *
 * # defaults of a connector's settings, by plugin id; nested keys with dots
 * connector.arus.jdbc.max_buffered_rows=50000
 * connector.arus.jdbc.batch_size=1000
 * connector.arus.cdc-postgres.chunk_size=20000
 * connector.arus.cdc-postgres.slot.warn_lag_mb=1024
 * </pre>
 *
 * Found at {@code --config FILE}, else {@code ARUS_CONFIG}, else {@code ./arus.properties}, else
 * {@code arus.properties} next to arus.jar; none is fine, a named file that is missing is an error.
 *
 * Precedence, highest first: the command line; for {@code plugins} and {@code flink} the variables
 * {@code ARUS_PLUGINS} and {@code ARUS_FLINK}; {@code <command>.<option>}; {@code <option>}; the built-in default.
 * For connectors: what the pipeline writes; {@code connector.<id>.<key>}; the plugin's default. Values may be
 * secret references ({@code ${env:...}}, {@code ${file:...}}), resolved like those of the pipeline. Keys the file
 * does not know are errors, so a typo does not go unnoticed.
 */
final class ArusProperties {
    /** Options that may be set in the file; per-run ones ({@code --restore}, {@code --catalog} ...) only on the line. */
    static final Set<String> OPTIONS = Set.of("plugins", "flink", "checkpoints", "savepoints", "parallelism", "metrics-port",
            "monitor-interval", "events", "progress-interval", "progress-step", "catalog", "restart-attempts", "restart-max-backoff",
            "restart-reset-after");
    static final Set<String> COMMANDS = Set.of("validate", "probe", "monitor", "run", "deploy", "stop", "status", "plugins", "plugin");
    static final String CONNECTOR = "connector.";

    static final ArusProperties NONE = new ArusProperties(null, new Properties());

    final Path file;
    private final Properties props;

    private ArusProperties(Path file, Properties props) {
        this.file = file;
        this.props = props;
    }

    /** The file this invocation uses, per the search order above; checks its keys. */
    static ArusProperties find(String[] args, Map<String, String> env, Path cwd, Path jarDir) throws IOException {
        String named = null;
        for (int i = 0; i < args.length - 1; i++) if (args[i].equals("--config")) named = args[i + 1];
        if (named == null) named = env.get("ARUS_CONFIG");
        if (named != null) {
            Path f = cwd.resolve(named);
            if (!Files.isRegularFile(f)) throw new IllegalArgumentException("config file " + f + " does not exist");
            return load(f);
        }
        for (Path f : jarDir == null ? List.of(cwd.resolve("arus.properties"))
                : List.of(cwd.resolve("arus.properties"), jarDir.resolve("arus.properties")))
            if (Files.isRegularFile(f)) return load(f);
        return NONE;
    }

    static ArusProperties load(Path f) throws IOException {
        Properties p = new Properties();
        try (Reader r = Files.newBufferedReader(f, StandardCharsets.UTF_8)) {
            p.load(r);
        }
        ArusProperties a = new ArusProperties(f.toAbsolutePath(), p);
        List<String> wrong = a.unknownKeys();
        if (!wrong.isEmpty()) throw new IllegalArgumentException(f + ": unknown " + String.join("; ", wrong));
        return a;
    }

    private List<String> unknownKeys() {
        List<String> wrong = new ArrayList<>();
        for (String k : new TreeSet<>(props.stringPropertyNames())) {
            if (k.startsWith(CONNECTOR)) {
                if (k.length() <= CONNECTOR.length() || k.indexOf('.', CONNECTOR.length()) < 0)
                    wrong.add("key " + k + " (connector.<plugin id>.<key>)");
                continue;   // the key itself is checked against the plugin's config_schema when a pipeline uses it
            }
            int dot = k.indexOf('.');
            String option = dot < 0 ? k : k.substring(dot + 1);
            if (dot >= 0 && !COMMANDS.contains(k.substring(0, dot))) {
                wrong.add("key " + k + " (" + k.substring(0, dot) + " is not a command)");
            } else if (!OPTIONS.contains(option)) {
                String near = OPTIONS.stream().filter(o -> dev.arus.compiler.ConfigSchema.distance(o, option) <= 2).findFirst().orElse(null);
                wrong.add("option " + k + (near != null ? " (did you mean " + near + "?)" : " (options: " + new TreeSet<>(OPTIONS) + ")"));
            }
        }
        return wrong;
    }

    /** {@code <command>.<option>}, else {@code <option>}, else null. */
    String option(String command, String option) {
        String v = props.getProperty(command + "." + option);
        return v != null ? v.trim() : props.getProperty(option) == null ? null : props.getProperty(option).trim();
    }

    /**
     * {@code connector.<id>.<key>} as a nested map, for plugin {@code id} (e.g. {@code arus.jdbc}): keys with dots
     * below the id become maps ({@code slot.warn_lag_mb}). Values are strings; the compiler types them by the schema.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> connectorDefaults(String id) {
        String prefix = CONNECTOR + id + ".";
        Map<String, Object> out = new LinkedHashMap<>();
        for (String k : new TreeSet<>(props.stringPropertyNames())) {
            if (!k.startsWith(prefix)) continue;
            String[] path = k.substring(prefix.length()).split("\\.");
            Map<String, Object> m = out;
            for (int i = 0; i < path.length - 1; i++) {
                Object sub = m.computeIfAbsent(path[i], x -> new LinkedHashMap<String, Object>());
                if (!(sub instanceof Map<?, ?>)) throw new IllegalArgumentException(file + ": " + k + " sets a key below "
                        + path[i] + ", which is also set as a value");
                m = (Map<String, Object>) sub;
            }
            if (m.get(path[path.length - 1]) instanceof Map<?, ?>)
                throw new IllegalArgumentException(file + ": " + k + " is also a group of keys");
            m.put(path[path.length - 1], props.getProperty(k).trim());
        }
        return out;
    }

    /** Keys {@code connector.*} whose plugin id is none of {@code known}: a typo, or a plugin not installed. */
    List<String> unknownConnectors(Set<String> known) {
        List<String> out = new ArrayList<>();
        for (String k : new TreeSet<>(props.stringPropertyNames()))
            if (k.startsWith(CONNECTOR) && known.stream().noneMatch(id -> k.startsWith(CONNECTOR + id + "."))) out.add(k);
        return out;
    }

    @Override public String toString() { return file == null ? "no arus.properties" : file.toString(); }
}
