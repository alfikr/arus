package arus.spike.laya;

import java.util.Map;

/**
 * Python's {@code json.dumps(obj, ensure_ascii=False)} for a flat string map, byte for byte.
 *
 * Laya tokenizes the serialized state, so the runtime must produce exactly the text the model was
 * trained on: separators {@code ", "} and {@code ": "}, short escapes for quote, backslash, newline, CR, tab, BS and FF,
 * backslash-u plus 4 lowercase hex digits for other control characters, everything else (U+2028, emoji)
 * written as is. Jackson's defaults differ on the separators, so a generic JSON writer is not enough.
 */
final class PyJson {
    private PyJson() {}

    static String dumps(Map<String, String> m) {
        StringBuilder b = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, String> e : m.entrySet()) {
            if (!first) b.append(", ");
            first = false;
            str(b, e.getKey());
            b.append(": ");
            str(b, e.getValue());
        }
        return b.append('}').toString();
    }

    private static void str(StringBuilder b, String s) {
        b.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                case '\b' -> b.append("\\b");
                case '\f' -> b.append("\\f");
                default -> {
                    if (c < 0x20) b.append(String.format("\\u%04x", (int) c));
                    else b.append(c);
                }
            }
        }
        b.append('"');
    }
}
