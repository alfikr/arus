package dev.arus.compiler;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Resolves secret references in connector config before the plugin sees it (spec §5.7). A pipeline
 * definition never holds a secret value, only a reference: {@code ${env:NAME}} or {@code ${file:/path}}.
 * A secret store (Vault, KMS) is a later resolver behind the same syntax.
 */
public final class SecretResolver {
    private static final Pattern REF = Pattern.compile("\\$\\{(env|file):([^}]+)}");

    private final Function<String, String> env;

    public SecretResolver() { this(System::getenv); }

    public SecretResolver(Function<String, String> env) { this.env = env; }

    public Map<String, Object> resolve(String path, Map<String, Object> config) {
        Map<String, Object> out = new LinkedHashMap<>();
        config.forEach((k, v) -> out.put(k, resolveValue(path + "." + k, v)));
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object resolveValue(String path, Object v) {
        if (v instanceof String s) return resolveString(path, s);
        if (v instanceof Map<?, ?> m) return resolve(path, (Map<String, Object>) m);
        if (v instanceof List<?> l) {
            List<Object> r = new ArrayList<>();
            for (int i = 0; i < l.size(); i++) r.add(resolveValue(path + "[" + i + "]", l.get(i)));
            return r;
        }
        return v;
    }

    private String resolveString(String path, String s) {
        Matcher m = REF.matcher(s);
        StringBuilder b = new StringBuilder();
        while (m.find()) {
            String value = switch (m.group(1)) {
                case "env" -> env.apply(m.group(2));
                case "file" -> readFile(path, m.group(2));
                default -> null;
            };
            if (value == null)
                throw new IllegalArgumentException(path + ": secret reference " + m.group(0) + " is not set");
            m.appendReplacement(b, Matcher.quoteReplacement(value));
        }
        m.appendTail(b);
        return b.toString();
    }

    private static String readFile(String path, String file) {
        try {
            return Files.readString(Path.of(file)).strip();
        } catch (IOException e) {
            throw new IllegalArgumentException(path + ": cannot read secret file " + file);
        }
    }
}
