package dev.arus.runtime.protect;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Mode {@code redact} (spec §5.10 "Redaksi"): replaces PII patterns inside free text with markers and leaves the rest
 * readable. Best effort by design; the field is not equivalent to an encrypted one.
 *
 * Patterns run in a fixed order (email, card, nik, phone) so a card number is not first eaten as a NIK.
 */
public final class Redactor {
    public static final List<String> PATTERNS = List.of("email", "card", "nik", "phone");

    private record Rule(String name, Pattern pattern, Predicate<String> accept, String marker) {}

    private static final Map<String, Rule> RULES = Map.of(
            "email", new Rule("email", Pattern.compile("[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)*\\.[A-Za-z]{2,}"),
                    s -> true, "[EMAIL]"),
            // 13-19 digits, optionally grouped by single spaces or dashes, that pass the Luhn check
            "card", new Rule("card", Pattern.compile("(?<![\\d-])\\d(?:[ -]?\\d){12,18}(?![\\d])"), Redactor::luhn, "[CARD]"),
            "nik", new Rule("nik", Pattern.compile("(?<!\\d)\\d{16}(?!\\d)"), s -> true, "[NIK]"),
            // Indonesian mobile (+62 / 62 / 0, then 8) and international numbers with a leading +
            "phone", new Rule("phone", Pattern.compile(
                    "(?<![\\w+])(?:(?:\\+62|62|0)8\\d{1,3}[ -]?\\d{3,4}[ -]?\\d{3,5}|\\+\\d{1,3}[ -]?\\d{2,4}[ -]?\\d{3,4}[ -]?\\d{3,4})(?!\\d)"),
                    s -> true, "[PHONE]"));

    private final List<Rule> rules = new ArrayList<>();

    public Redactor(List<String> patterns) {
        for (String p : PATTERNS) if (patterns.contains(p)) rules.add(RULES.get(p));
        for (String p : patterns)
            if (!RULES.containsKey(p)) throw new IllegalArgumentException("unknown redact pattern " + p + "; known: " + PATTERNS);
    }

    public List<String> patterns() { return rules.stream().map(Rule::name).toList(); }

    /** Result of one redaction: the text and how often each pattern (in {@link #patterns()} order) matched. */
    public record Result(String text, int[] matches) {}

    public Result redact(String text) {
        int[] counts = new int[rules.size()];
        if (text == null) return new Result(null, counts);
        String s = text;
        for (int i = 0; i < rules.size(); i++) {
            Rule r = rules.get(i);
            Matcher m = r.pattern.matcher(s);
            StringBuilder b = null;
            int last = 0;
            while (m.find()) {
                if (!r.accept.test(m.group())) continue;
                if (b == null) b = new StringBuilder(s.length());
                b.append(s, last, m.start()).append(r.marker);
                last = m.end();
                counts[i]++;
            }
            if (b != null) s = b.append(s, last, s.length()).toString();
        }
        return new Result(s, counts);
    }

    static boolean luhn(String s) {
        int sum = 0, n = 0;
        boolean dbl = false;
        for (int i = s.length() - 1; i >= 0; i--) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') continue;
            int d = c - '0';
            if (dbl && (d *= 2) > 9) d -= 9;
            sum += d;
            dbl = !dbl;
            n++;
        }
        return n >= 13 && sum % 10 == 0;
    }
}
