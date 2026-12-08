package dev.arus.spi;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Secret references (spec §5.7, §12): a pipeline holds {@code ${env:NAME}} or {@code ${file:/path}}, never a value.
 * The compiler resolves them to validate and probe on the client; operators resolve them again on the task, so the
 * job graph carries only the reference. A secret store (Vault, KMS) is a later resolver behind the same syntax.
 */
public final class Secrets {
    private static final Pattern REF = Pattern.compile("\\$\\{(env|file):([^}]+)}");

    private final Function<String, String> env;

    public Secrets(Function<String, String> env) { this.env = env; }

    /** Resolver for the current process environment. */
    public static Secrets system() { return new Secrets(System::getenv); }

    public static boolean isReference(String s) { return s != null && REF.matcher(s).find(); }

    /** Resolves every reference in {@code s}; {@code path} only names the place in error messages. */
    public String resolve(String path, String s) {
        if (s == null) return null;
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
