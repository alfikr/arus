package dev.arus.compiler;

import dev.arus.spi.Problem;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Checks a connector's configuration against the {@code config_schema} of its descriptor (spec §5.7), before the
 * plugin's own {@code validate}. A subset of JSON Schema, enough for connector settings:
 * <ul>
 *   <li>{@code required}: keys that must be present;</li>
 *   <li>{@code properties}: per key a schema with {@code type} ({@code string}, {@code integer}, {@code number},
 *       {@code boolean}, {@code array}, {@code object}), {@code minimum}, {@code enum}, and for objects again
 *       {@code properties}, {@code required}, {@code additionalProperties};</li>
 *   <li>{@code additionalProperties: false}: a key the schema does not list is an error, with the listed key it
 *       is closest to, or the level it belongs to. Absent or true, unlisted keys pass, as in JSON Schema, so
 *       descriptors without a full schema keep working.</li>
 * </ul>
 * Scalars may be strings, as {@link dev.arus.spi.Config} parses them (from {@code arus.properties} or a secret
 * reference): {@code "8096"} is an integer. Messages never contain values; they may be secrets.
 */
public final class ConfigSchema {
    private ConfigSchema() {}

    public static List<Problem> check(Map<String, Object> schema, Map<String, ?> config, String path) {
        List<Problem> p = new ArrayList<>();
        if (schema != null) object(schema, config, path, null, p);
        return p;
    }

    @SuppressWarnings("unchecked")
    private static void object(Map<String, Object> schema, Map<String, ?> config, String path, Map<String, Object> parent,
                               List<Problem> p) {
        for (Object k : list(schema.get("required")))
            if (config.get(k.toString()) == null) p.add(Problem.error(path + "." + k, "is required"));
        Map<String, Object> props = schema.get("properties") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
        boolean closed = Boolean.FALSE.equals(schema.get("additionalProperties"));
        for (Map.Entry<String, ?> e : config.entrySet()) {
            Object s = props.get(e.getKey());
            if (s instanceof Map<?, ?> sub) {
                value((Map<String, Object>) sub, e.getValue(), path + "." + e.getKey(), props, p);
            } else if (closed) {
                p.add(Problem.error(path + "." + e.getKey(), "unknown key" + hint(e.getKey(), props, parent, path)));
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void value(Map<String, Object> schema, Object v, String path, Map<String, Object> siblings, List<Problem> p) {
        if (v == null) return;
        String type = schema.get("type") == null ? null : schema.get("type").toString();
        if (type == null) return;
        switch (type) {
            case "object" -> {
                if (!(v instanceof Map<?, ?> m)) {
                    p.add(Problem.error(path, "must be a map"));
                    return;
                }
                object(schema, (Map<String, ?>) m, path, siblings, p);
            }
            case "array" -> {
                if (!(v instanceof List<?>) && !(v instanceof String)) p.add(Problem.error(path, "must be a list"));
            }
            case "integer", "number" -> {
                Double d = number(v, type.equals("integer"));
                if (d == null) p.add(Problem.error(path, "must be " + (type.equals("integer") ? "an integer" : "a number")));
                else if (schema.get("minimum") instanceof Number min && d < min.doubleValue())
                    p.add(Problem.error(path, "must be at least " + min));
            }
            case "boolean" -> {
                if (!(v instanceof Boolean) && !List.of("true", "false").contains(v.toString().toLowerCase()))
                    p.add(Problem.error(path, "must be true or false"));
            }
            case "string" -> {
                if (v instanceof Map<?, ?> || v instanceof List<?>) p.add(Problem.error(path, "must be a single value"));
            }
            default -> { }
        }
        if (schema.get("enum") instanceof List<?> allowed && !(v instanceof Map<?, ?>) && !(v instanceof List<?>)
                && allowed.stream().noneMatch(a -> a.toString().equals(v.toString())))
            p.add(Problem.error(path, "must be one of " + allowed));
    }

    private static Double number(Object v, boolean integer) {
        if (v instanceof Number n) return integer && n.doubleValue() != Math.rint(n.doubleValue()) ? null : n.doubleValue();
        try {
            return integer ? (double) Long.parseLong(v.toString().trim()) : Double.parseDouble(v.toString().trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static List<?> list(Object o) { return o instanceof List<?> l ? l : List.of(); }

    /** The listed key this one is closest to, or that it is a key of the level above (e.g. {@code snapshot.chunk_size}). */
    private static String hint(String key, Map<String, Object> props, Map<String, Object> parent, String path) {
        String best = null;
        int bestD = Integer.MAX_VALUE;
        for (String k : props.keySet()) {
            int d = distance(key, k);
            if (d < bestD) {
                bestD = d;
                best = k;
            }
        }
        if (best != null && bestD <= Math.max(1, Math.min(3, key.length() / 3))) return "; did you mean " + best + "?";
        if (parent != null && parent.containsKey(key))
            return "; " + key + " belongs one level up, at " + path.substring(0, path.lastIndexOf('.')) + "." + key;
        return props.isEmpty() ? "" : "; known keys: " + String.join(", ", props.keySet());
    }

    /** Edit distance, for suggestions. */
    public static int distance(String a, String b) {
        int[] prev = new int[b.length() + 1], cur = new int[b.length() + 1];
        for (int j = 0; j <= b.length(); j++) prev[j] = j;
        for (int i = 1; i <= a.length(); i++) {
            cur[0] = i;
            for (int j = 1; j <= b.length(); j++)
                cur[j] = Math.min(Math.min(cur[j - 1] + 1, prev[j] + 1), prev[j - 1] + (a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1));
            int[] t = prev;
            prev = cur;
            cur = t;
        }
        return prev[b.length()];
    }

    /** Values of {@code arus.properties} are strings; this gives them the schema's types (lists split on commas). */
    @SuppressWarnings("unchecked")
    static Object coerce(Map<String, Object> schema, Object v) {
        if (!(v instanceof String s) || schema == null || schema.get("type") == null) return v;
        String t = s.trim();
        return switch (schema.get("type").toString()) {
            case "integer" -> {
                try {
                    yield Long.parseLong(t);
                } catch (NumberFormatException e) {
                    yield s;   // reported by check
                }
            }
            case "number" -> {
                try {
                    yield Double.parseDouble(t);
                } catch (NumberFormatException e) {
                    yield s;
                }
            }
            case "boolean" -> t.equalsIgnoreCase("true") ? Boolean.TRUE : t.equalsIgnoreCase("false") ? Boolean.FALSE : s;
            case "array" -> {
                List<Object> out = new ArrayList<>();
                Map<String, Object> items = schema.get("items") instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
                for (String part : t.split(",")) if (!part.isBlank()) out.add(coerce(items, part.trim()));
                yield out;
            }
            default -> s;
        };
    }

    /** The schema of a dotted path, e.g. {@code slot.warn_lag_mb}; null when the schema does not list it. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> at(Map<String, Object> schema, List<String> path) {
        Map<String, Object> s = schema;
        for (String k : path) {
            if (s == null || !(s.get("properties") instanceof Map<?, ?> props) || !(props.get(k) instanceof Map<?, ?> sub)) return null;
            s = (Map<String, Object>) sub;
        }
        return s;
    }
}
