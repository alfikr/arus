package dev.arus.compiler;

import java.util.ArrayList;
import java.util.List;

/**
 * Version range of a plugin descriptor ({@code spi}, {@code flink}, spec §5.7): space-separated comparisons such as
 * {@code ">=1.20 <2.1"}. Missing components compare as 0, so {@code 1.20} equals {@code 1.20.0}; a qualifier such
 * as {@code -SNAPSHOT} is ignored.
 */
public record VersionRange(String text, List<Bound> bounds) {
    public record Bound(String op, int[] version) {}

    public static VersionRange parse(String text) {
        if (text == null || text.isBlank()) throw new IllegalArgumentException("empty version range");
        List<Bound> bounds = new ArrayList<>();
        for (String part : text.trim().split("\\s+")) {
            int i = 0;
            while (i < part.length() && "<>=!".indexOf(part.charAt(i)) >= 0) i++;
            String op = i == 0 ? "=" : part.substring(0, i);
            if (!List.of("=", ">=", ">", "<=", "<").contains(op))
                throw new IllegalArgumentException("unknown comparison '" + op + "' in version range '" + text + "'");
            bounds.add(new Bound(op, version(part.substring(i), text)));
        }
        return new VersionRange(text, bounds);
    }

    public boolean contains(String version) {
        int[] v = version(version, version);
        for (Bound b : bounds) {
            int c = compare(v, b.version());
            boolean ok = switch (b.op()) {
                case "=" -> c == 0;
                case ">=" -> c >= 0;
                case ">" -> c > 0;
                case "<=" -> c <= 0;
                default -> c < 0;
            };
            if (!ok) return false;
        }
        return true;
    }

    static int[] version(String s, String context) {
        String core = s.split("[-+]", 2)[0];
        if (core.isEmpty()) throw new IllegalArgumentException("no version in '" + context + "'");
        String[] p = core.split("\\.");
        int[] v = new int[p.length];
        try {
            for (int i = 0; i < p.length; i++) v[i] = Integer.parseInt(p[i]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("not a version: '" + s + "' in '" + context + "'");
        }
        return v;
    }

    static int compare(int[] a, int[] b) {
        for (int i = 0; i < Math.max(a.length, b.length); i++) {
            int x = i < a.length ? a[i] : 0, y = i < b.length ? b[i] : 0;
            if (x != y) return Integer.compare(x, y);
        }
        return 0;
    }

    @Override public String toString() { return text; }
}
