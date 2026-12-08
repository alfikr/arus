package dev.arus.runtime.protect;

import java.io.Serializable;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * One {@code derive} expression (spec §5.10 "Turunan"): computed from plaintext in the protect operator, the result
 * is an ordinary text field. Until the expression evaluator lands (M1.3) only the forms that open part of a value
 * are accepted: {@code substr(f, start, length)} (start from 0), {@code left(f, n)}, {@code right(f, n)},
 * {@code email_domain(f)}. A result equal to the whole value is never emitted: it becomes null and is counted.
 */
public record Derivation(String name, String function, String source, int a, int b) implements Serializable {
    private static final Pattern FORM = Pattern.compile(
            "\\s*(substr|left|right|email_domain)\\s*\\(\\s*([A-Za-z_][A-Za-z0-9_]*)\\s*(?:,\\s*(\\d+)\\s*)?(?:,\\s*(\\d+)\\s*)?\\)\\s*");

    public static Derivation parse(String name, String expr) {
        Matcher m = FORM.matcher(expr);
        if (!m.matches())
            throw new IllegalArgumentException("derive " + name + ": unsupported expression; use substr(f, start, length), "
                    + "left(f, n), right(f, n) or email_domain(f)");
        String fn = m.group(1);
        int args = (m.group(3) == null ? 0 : 1) + (m.group(4) == null ? 0 : 1);
        int need = switch (fn) {
            case "substr" -> 2;
            case "left", "right" -> 1;
            default -> 0;
        };
        if (args != need) throw new IllegalArgumentException("derive " + name + ": " + fn + " takes " + (need + 1) + " arguments");
        int a = m.group(3) == null ? 0 : Integer.parseInt(m.group(3));
        int b = m.group(4) == null ? 0 : Integer.parseInt(m.group(4));
        if (!fn.equals("email_domain") && (fn.equals("substr") ? b : a) == 0)
            throw new IllegalArgumentException("derive " + name + ": length 0 yields nothing");
        return new Derivation(name, fn, m.group(2), a, b);
    }

    /** Null when the input is null, the result is empty, or the result would be the whole value. */
    public String apply(String v) {
        if (v == null) return null;
        String r = switch (function) {
            case "substr" -> a >= v.length() ? "" : v.substring(a, Math.min(v.length(), a + b));
            case "left" -> v.substring(0, Math.min(a, v.length()));
            case "right" -> v.substring(Math.max(0, v.length() - a));
            default -> {
                int at = v.lastIndexOf('@');
                yield at < 0 ? "" : v.substring(at + 1).toLowerCase();
            }
        };
        if (r.isEmpty() || r.equals(v)) return null;
        return r;
    }

    /** True when {@link #apply} withheld the result because it equals the whole value. */
    public boolean wouldOpenWhole(String v) {
        if (v == null || v.isEmpty()) return false;
        String r = switch (function) {
            case "substr" -> a >= v.length() ? "" : v.substring(a, Math.min(v.length(), a + b));
            case "left" -> v.substring(0, Math.min(a, v.length()));
            case "right" -> v.substring(Math.max(0, v.length() - a));
            default -> "";
        };
        return r.equals(v);
    }
}
