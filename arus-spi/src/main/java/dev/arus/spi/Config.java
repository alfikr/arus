package dev.arus.spi;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Connector configuration as written in the pipeline, with secret references already resolved by the
 * engine (spec §5.7: a plugin never resolves or logs secrets). Values are YAML scalars, lists and maps.
 */
public final class Config implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String path;
    private final Map<String, Object> values;
    private final Map<String, Object> raw;

    public Config(String path, Map<String, ?> values) { this(path, values, values); }

    /** @param raw the same config as written, with secret references unresolved */
    public Config(String path, Map<String, ?> values, Map<String, ?> raw) {
        this.path = path;
        this.values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
        this.raw = Collections.unmodifiableMap(new LinkedHashMap<>(raw));
    }

    /**
     * The value as written in the pipeline, e.g. {@code ${env:DB_PASSWORD}}. A plugin puts this, not the resolved
     * value, into the job graph and resolves it on the task with {@link Secrets}.
     */
    public String reference(String key) {
        Object v = raw.get(key);
        return v == null ? null : v.toString();
    }

    /** Where this config sits in the pipeline, for {@link Problem} paths. */
    public String path() { return path; }

    public Map<String, Object> asMap() { return values; }

    public boolean has(String key) { return values.containsKey(key) && values.get(key) != null; }

    public String string(String key) {
        Object v = values.get(key);
        if (v == null) throw new ConfigException(path + "." + key + " is required");
        return v.toString();
    }

    public String string(String key, String dflt) {
        Object v = values.get(key);
        return v == null ? dflt : v.toString();
    }

    public int integer(String key, int dflt) {
        Object v = values.get(key);
        if (v == null) return dflt;
        if (v instanceof Number n) return n.intValue();
        try {
            return Integer.parseInt(v.toString());
        } catch (NumberFormatException e) {
            throw new ConfigException(path + "." + key + " must be an integer, got " + v);
        }
    }

    public boolean bool(String key, boolean dflt) {
        Object v = values.get(key);
        if (v == null) return dflt;
        if (v instanceof Boolean b) return b;
        return Boolean.parseBoolean(v.toString());
    }

    @SuppressWarnings("unchecked")
    public List<String> strings(String key) {
        Object v = values.get(key);
        if (v == null) return List.of();
        if (v instanceof List<?> l) return l.stream().map(String::valueOf).toList();
        return List.of(v.toString());
    }

    @SuppressWarnings("unchecked")
    public Config sub(String key) {
        Object v = values.get(key);
        if (v == null) return new Config(path + "." + key, Map.of());
        if (!(v instanceof Map<?, ?> m)) throw new ConfigException(path + "." + key + " must be a map");
        Object r = raw.get(key);
        Map<String, ?> rawSub = r instanceof Map<?, ?> rm ? (Map<String, ?>) rm : (Map<String, ?>) m;
        return new Config(path + "." + key, (Map<String, ?>) m, rawSub);
    }

    @SuppressWarnings("unchecked")
    public Map<String, String> stringMap(String key) {
        Object v = values.get(key);
        if (v == null) return Map.of();
        if (!(v instanceof Map<?, ?> m)) throw new ConfigException(path + "." + key + " must be a map");
        Map<String, String> r = new LinkedHashMap<>();
        m.forEach((k, x) -> r.put(String.valueOf(k), String.valueOf(x)));
        return r;
    }

    /** Never prints values: they may hold resolved secrets. */
    @Override public String toString() { return "Config(" + path + ", keys=" + values.keySet() + ")"; }

    public static final class ConfigException extends RuntimeException {
        public ConfigException(String message) { super(message); }
    }
}
