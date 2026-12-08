package dev.arus.compiler;

import dev.arus.spi.Secrets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Resolves secret references in connector config before the plugin validates it (spec §5.7); the syntax and the
 * runtime resolution are in {@link Secrets}.
 */
public final class SecretResolver {
    private final Secrets secrets;

    public SecretResolver() { this(System::getenv); }

    public SecretResolver(Function<String, String> env) { this.secrets = new Secrets(env); }

    public Secrets secrets() { return secrets; }

    public Map<String, Object> resolve(String path, Map<String, Object> config) {
        Map<String, Object> out = new LinkedHashMap<>();
        config.forEach((k, v) -> out.put(k, resolveValue(path + "." + k, v)));
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object resolveValue(String path, Object v) {
        if (v instanceof String s) return secrets.resolve(path, s);
        if (v instanceof Map<?, ?> m) return resolve(path, (Map<String, Object>) m);
        if (v instanceof List<?> l) {
            List<Object> r = new ArrayList<>();
            for (int i = 0; i < l.size(); i++) r.add(resolveValue(path + "[" + i + "]", l.get(i)));
            return r;
        }
        return v;
    }
}
