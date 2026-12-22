package dev.arus.runtime.protect;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.arus.spi.LogicalType;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Mode {@code scramble} (spec §5.10 "Scramble"): replaces a value with a fake one of the same type and shape, so masked
 * data still fits the target's columns and still looks like data to people and applications.
 * <ul>
 *   <li>text: every digit becomes a digit, every letter a letter of the same case; spaces and punctuation stay, so
 *       an e-mail still looks like an e-mail and a phone number like a phone number. The length in characters
 *       does not change.</li>
 *   <li>INT, BIGINT, DECIMAL: the digits are replaced; sign, digit count and scale stay.</li>
 *   <li>DATE, TIMESTAMP, TIMESTAMP_LTZ: shifted by 1 to {@code shift_days} days, forward or back; the time of day
 *       stays.</li>
 *   <li>JSON (jsonb): structure, keys, booleans and nulls stay; every text and number leaf is scrambled as above,
 *       each on its own (the same e-mail scrambles the same in every document), a text leaf that is an ISO date
 *       ({@code 1990-05-15}, optionally followed by a time) is shifted like a date. With {@code keys}, only the
 *       values under those keys (at any depth, their whole subtree) are scrambled.</li>
 * </ul>
 * Keyed and deterministic: the same value of the same column always gives the same result (CDC updates, re-runs
 * and joins on a scrambled column agree), and without the key the result says nothing about the value. It is not
 * reversible and not one-to-one: two values can give the same result, so a scrambled column is no key.
 *
 * @param keepFirst characters (digits for numbers) left as they are at the start, e.g. a card's BIN
 * @param keepLast  characters left as they are at the end, e.g. a card's last four digits
 * @param shiftDays largest date shift in days
 * @param keys      JSON only: the keys whose values are scrambled; empty: every leaf
 */
public record Scrambler(int keepFirst, int keepLast, int shiftDays, List<String> keys) implements Serializable {
    public static final int DEFAULT_SHIFT_DAYS = 30;
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN)
            .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final Pattern ISO_DATE = Pattern.compile("(\\d{4}-\\d{2}-\\d{2})([T ]\\d{2}:\\d{2}.*)?");

    public Scrambler {
        keys = keys == null ? List.of() : List.copyOf(keys);
    }

    public Scrambler(int keepFirst, int keepLast, int shiftDays) { this(keepFirst, keepLast, shiftDays, List.of()); }

    /** Keyed pseudo-random blocks: block {@code counter} of HMAC(key, field, plaintext, counter). */
    @FunctionalInterface
    interface Keyed {
        byte[] block(byte[] plain, int counter);
    }

    /** Kinds that can be scrambled. */
    public static boolean supports(LogicalType.Kind k) {
        return switch (k) {
            case STRING, INT, BIGINT, DECIMAL, DATE, TIMESTAMP, TIMESTAMP_LTZ, JSON -> true;
            default -> false;
        };
    }

    static boolean temporal(LogicalType.Kind k) {
        return k == LogicalType.Kind.DATE || k == LogicalType.Kind.TIMESTAMP || k == LogicalType.Kind.TIMESTAMP_LTZ;
    }

    Object scramble(LogicalType t, Object v, Keyed keyed) {
        if (v == null) return null;
        if (t.kind() == LogicalType.Kind.JSON) return json((String) v, keyed);
        byte[] plain = PlainCodec.encode(t, v);
        Stream s = new Stream(c -> keyed.block(plain, c));
        return switch (t.kind()) {
            case STRING -> text((String) v, s);
            case INT -> {
                BigInteger r = digits(BigInteger.valueOf((Integer) v), BigInteger.valueOf(Integer.MAX_VALUE), s);
                yield r.intValue();
            }
            case BIGINT -> digits(BigInteger.valueOf((Long) v), BigInteger.valueOf(Long.MAX_VALUE), s).longValue();
            case DECIMAL -> {
                BigDecimal d = (BigDecimal) v;
                yield new BigDecimal(digits(d.unscaledValue(), null, s), d.scale());
            }
            case DATE -> ((LocalDate) v).plusDays(shift(s));
            case TIMESTAMP -> ((LocalDateTime) v).plusDays(shift(s));
            case TIMESTAMP_LTZ -> ((Instant) v).plusSeconds(86_400L * shift(s));
            default -> throw new IllegalArgumentException("scramble does not apply to " + t);
        };
    }

    // ------------------------------------------------------------------ JSON

    private String json(String v, Keyed keyed) {
        JsonNode root;
        try {
            root = JSON.readTree(v);
        } catch (JsonProcessingException e) {
            return text(v, stream(keyed, "s:" + v));   // not JSON after all: scramble it as text
        }
        if (root == null) return v;
        JsonNode out = node(root, keys.isEmpty(), keyed);
        try {
            return JSON.writeValueAsString(out);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("writing scrambled JSON failed");
        }
    }

    private JsonNode node(JsonNode n, boolean all, Keyed keyed) {
        if (n.isObject()) {
            ObjectNode o = JSON.getNodeFactory().objectNode();
            for (Iterator<Map.Entry<String, JsonNode>> it = n.fields(); it.hasNext(); ) {
                Map.Entry<String, JsonNode> e = it.next();
                o.set(e.getKey(), node(e.getValue(), all || keys.contains(e.getKey()), keyed));
            }
            return o;
        }
        if (n.isArray()) {
            ArrayNode a = JSON.getNodeFactory().arrayNode();
            for (JsonNode x : n) a.add(node(x, all, keyed));
            return a;
        }
        if (!all) return n;
        JsonNodeFactory f = JSON.getNodeFactory();
        if (n.isTextual()) return f.textNode(leaf(n.textValue(), keyed));
        if (n.isIntegralNumber())
            return f.numberNode(digits(n.bigIntegerValue(), null, stream(keyed, "n:" + n.bigIntegerValue())));
        if (n.isNumber()) {
            BigDecimal d = n.decimalValue();
            return f.numberNode(new BigDecimal(digits(d.unscaledValue(), null, stream(keyed, "n:" + d.toPlainString())), d.scale()));
        }
        return n;   // boolean, null
    }

    /** A text leaf: an ISO date (with or without a time after it) is shifted, anything else scrambled as text. */
    private String leaf(String v, Keyed keyed) {
        Stream s = stream(keyed, "s:" + v);
        Matcher m = ISO_DATE.matcher(v);
        if (m.matches()) {
            try {
                return LocalDate.parse(m.group(1)).plusDays(shift(s)) + (m.group(2) == null ? "" : m.group(2));
            } catch (DateTimeParseException e) {
                // shaped like a date but not one: plain text
            }
        }
        return text(v, s);
    }

    private static Stream stream(Keyed keyed, String leaf) {
        byte[] plain = leaf.getBytes(StandardCharsets.UTF_8);
        return new Stream(c -> keyed.block(plain, c));
    }

    private long shift(Stream s) {
        int n = shiftDays <= 0 ? DEFAULT_SHIFT_DAYS : shiftDays;
        int d = 1 + s.below(n);
        return s.below(2) == 0 ? d : -d;
    }

    /** Positions in [0, n) that keep their value; none when keeping them would leave less than half scrambled. */
    private boolean[] kept(int n) {
        boolean[] k = new boolean[n];
        if (keepFirst + keepLast == 0 || 2 * (keepFirst + keepLast) > n) return k;
        for (int i = 0; i < keepFirst; i++) k[i] = true;
        for (int i = 0; i < keepLast; i++) k[n - 1 - i] = true;
        return k;
    }

    private String text(String v, Stream s) {
        int[] cps = v.codePoints().toArray();
        // keep_first / keep_last count the characters that would be scrambled, so "4111-1111-1111-1234" keeps "1234"
        int n = 0;
        for (int c : cps) if (Character.isLetterOrDigit(c)) n++;
        boolean[] keep = kept(n);
        StringBuilder b = new StringBuilder(v.length());
        int i = 0;
        for (int c : cps) {
            if (!Character.isLetterOrDigit(c)) {
                b.appendCodePoint(c);
                continue;
            }
            if (keep[i++]) b.appendCodePoint(c);
            else if (Character.isDigit(c)) b.append((char) ('0' + s.below(10)));
            else if (Character.isUpperCase(c)) b.append((char) ('A' + s.below(26)));
            else b.append((char) ('a' + s.below(26)));
        }
        return b.toString();
    }

    /** Same sign and digit count; a leading digit stays non-zero. {@code max} bounds the magnitude (null: none). */
    private BigInteger digits(BigInteger v, BigInteger max, Stream s) {
        String d = v.abs().toString();
        boolean[] keep = kept(d.length());
        for (int attempt = 0; ; attempt++) {
            char[] out = d.toCharArray();
            for (int i = 0; i < out.length; i++)
                if (!keep[i]) out[i] = (char) (i == 0 && out.length > 1 ? '1' + s.below(9) : '0' + s.below(10));
            BigInteger r = new BigInteger(new String(out));
            if (max == null || r.compareTo(max) <= 0) return v.signum() < 0 ? r.negate() : r;
            if (attempt == 64) return v.signum() < 0 ? r.mod(max).negate() : r.mod(max);   // practically unreachable
        }
    }

    /** Unbiased draws from the keyed blocks. */
    private static final class Stream {
        private final java.util.function.IntFunction<byte[]> prf;
        private byte[] block;
        private int pos, counter;

        Stream(java.util.function.IntFunction<byte[]> prf) { this.prf = prf; }

        int below(int n) {
            int limit = 256 - 256 % n;
            while (true) {
                if (block == null || pos == block.length) {
                    block = prf.apply(counter++);
                    pos = 0;
                }
                int b = block[pos++] & 0xFF;
                if (b < limit) return b % n;
            }
        }
    }
}
