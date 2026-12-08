package dev.arus.compiler;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A pipeline definition (spec §5.1, §5.8). M1.1 knows the replication shape: one source and one sink.
 *
 * <pre>
 * pipeline: replicate-orders@1
 * runtime: { parallelism: 2, checkpoint_interval: 10s }
 * source: { id: source, type: cdc, connector: arus.cdc-postgres@0.1.0, ...connector config }
 * sink:   { id: sink,   type: jdbc, connector: arus.jdbc@0.1.0, ...connector config }
 * </pre>
 */
public record PipelineDef(String name, int version, Runtime runtime, Node source, Node sink, List<Object> nodes) {

    /** Keys the engine reads itself; everything else in a node is the connector's config. */
    static final Set<String> ENGINE_KEYS = Set.of("id", "type", "connector", "parallelism", "protect", "decrypt");

    public record Runtime(int parallelism, Duration checkpointInterval) {}

    public record Node(String id, String type, String connector, Integer parallelism, Map<String, Object> config,
                       Map<String, Object> raw) {}

    public String ref() { return name + "@" + version; }

    private static final Pattern REF = Pattern.compile("([a-z0-9][a-z0-9-_.]*)@([0-9]+)");
    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());

    public static PipelineDef load(Path file) throws IOException { return parse(Files.readString(file)); }

    public static PipelineDef parse(String yaml) throws IOException {
        Map<String, Object> m = YAML.readValue(yaml, new TypeReference<LinkedHashMap<String, Object>>() {});
        Object p = m.get("pipeline");
        if (p == null) throw new DefinitionException("pipeline: name@version is required");
        Matcher r = REF.matcher(p.toString());
        if (!r.matches()) throw new DefinitionException("pipeline must be name@version, got " + p);
        for (String k : m.keySet())
            if (!Set.of("pipeline", "runtime", "source", "sink", "nodes").contains(k))
                throw new DefinitionException("unknown top-level key " + k);
        Map<String, Object> rt = map(m.get("runtime"), "runtime");
        Runtime runtime = new Runtime(
                rt.containsKey("parallelism") ? ((Number) rt.get("parallelism")).intValue() : 1,
                duration(rt.getOrDefault("checkpoint_interval", "10s").toString()));
        @SuppressWarnings("unchecked")
        List<Object> nodes = m.get("nodes") == null ? List.of() : (List<Object>) m.get("nodes");
        return new PipelineDef(r.group(1), Integer.parseInt(r.group(2)), runtime,
                node(m.get("source"), "source"), node(m.get("sink"), "sink"), nodes);
    }

    private static Node node(Object o, String role) {
        if (o == null) throw new DefinitionException(role + " is required");
        Map<String, Object> n = map(o, role);
        Map<String, Object> config = new LinkedHashMap<>(n);
        ENGINE_KEYS.forEach(config::remove);
        Object par = n.get("parallelism");
        return new Node(n.getOrDefault("id", role).toString(), str(n, "type", role), str(n, "connector", role),
                par == null ? null : ((Number) par).intValue(), config, n);
    }

    private static String str(Map<String, Object> n, String key, String role) {
        Object v = n.get(key);
        if (v == null) throw new DefinitionException(role + "." + key + " is required");
        return v.toString();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object o, String path) {
        if (o == null) return Map.of();
        if (!(o instanceof Map<?, ?>)) throw new DefinitionException(path + " must be a map");
        return (Map<String, Object>) o;
    }

    public static Duration duration(String s) {
        Matcher m = Pattern.compile("([0-9]+)(ms|s|m|h)").matcher(s.trim());
        if (!m.matches()) throw new DefinitionException("invalid duration " + s + " (use e.g. 500ms, 10s, 1m)");
        long v = Long.parseLong(m.group(1));
        return switch (m.group(2)) {
            case "ms" -> Duration.ofMillis(v);
            case "s" -> Duration.ofSeconds(v);
            case "m" -> Duration.ofMinutes(v);
            default -> Duration.ofHours(v);
        };
    }

    public static final class DefinitionException extends RuntimeException {
        public DefinitionException(String message) { super(message); }
    }
}
