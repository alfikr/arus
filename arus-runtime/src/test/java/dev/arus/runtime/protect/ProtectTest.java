package dev.arus.runtime.protect;

import static org.junit.jupiter.api.Assertions.*;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.Problem;
import dev.arus.spi.Protection;
import dev.arus.spi.Schema;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class ProtectTest {
    static String keyJson;
    static FieldCrypto crypto;
    static final LogicalType TEXT = LogicalType.of(Kind.STRING);

    static final Schema SRC = Schema.builder()
            .table("public.customers")
            .field("id", LogicalType.of(Kind.BIGINT), false)
            .field("nik", TEXT, false)
            .field("card", TEXT, true)
            .field("email", TEXT, true)
            .field("password", TEXT, true)
            .field("complaint", TEXT, true)
            .field("balance", LogicalType.decimal(12, 2), true)
            .primaryKey("id")
            .table("public.logs")
            .field("nik", TEXT, true)
            .field("msg", TEXT, true)
            .build();

    @BeforeAll
    static void keys() throws Exception {
        keyJson = Keyring.generate();
        crypto = new FieldCrypto(Keyring.parse(keyJson));
    }

    @Test
    void modesBehaveAsSpecified() {
        byte[] r1 = crypto.protect(Protection.Mode.RANDOMIZED, "card", TEXT, "4111111111111111");
        byte[] r2 = crypto.protect(Protection.Mode.RANDOMIZED, "card", TEXT, "4111111111111111");
        assertFalse(Arrays.equals(r1, r2), "randomized must differ per encryption");
        assertEquals(16 + 5 + 24 + 16, r1.length, "prefix 5 + nonce 24 + tag 16");
        assertEquals("4111111111111111", crypto.decrypt(Protection.Mode.RANDOMIZED, "card", TEXT, r1));

        byte[] d1 = crypto.protect(Protection.Mode.DETERMINISTIC, "nik", TEXT, "3201010101010001");
        byte[] d2 = crypto.protect(Protection.Mode.DETERMINISTIC, "nik", TEXT, "3201010101010001");
        assertArrayEquals(d1, d2);
        assertEquals(16 + 21, d1.length);
        assertEquals("3201010101010001", crypto.decrypt(Protection.Mode.DETERMINISTIC, "nik", TEXT, d1));

        byte[] t1 = crypto.protect(Protection.Mode.TOKEN, "nik", TEXT, "3201010101010001");
        assertArrayEquals(t1, crypto.protect(Protection.Mode.TOKEN, "nik", TEXT, "3201010101010001"));
        assertEquals(37, t1.length);
        assertThrows(IllegalArgumentException.class, () -> crypto.decrypt(Protection.Mode.TOKEN, "nik", TEXT, t1));

        BigDecimal amount = new BigDecimal("-1234.50");
        byte[] a = crypto.protect(Protection.Mode.RANDOMIZED, "balance", LogicalType.decimal(12, 2), amount);
        assertEquals(amount, crypto.decrypt(Protection.Mode.RANDOMIZED, "balance", LogicalType.decimal(12, 2), a));
        Instant now = Instant.parse("2026-12-08T01:02:03.123456Z");
        byte[] ts = crypto.protect(Protection.Mode.DETERMINISTIC, "at", LogicalType.temporal(Kind.TIMESTAMP_LTZ, 6), now);
        assertEquals(now, crypto.decrypt(Protection.Mode.DETERMINISTIC, "at", LogicalType.temporal(Kind.TIMESTAMP_LTZ, 6), ts));
    }

    @Test
    void ciphertextIsBoundToItsField() {
        byte[] c = crypto.protect(Protection.Mode.RANDOMIZED, "card", TEXT, "4111111111111111");
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> crypto.decrypt(Protection.Mode.RANDOMIZED, "email", TEXT, c));
        assertFalse(e.getMessage().contains("4111"), e.getMessage());
        // the same column in two tables gives the same deterministic value, so it can be joined
        assertArrayEquals(crypto.protect(Protection.Mode.DETERMINISTIC, "nik", TEXT, "x"),
                crypto.protect(Protection.Mode.DETERMINISTIC, "nik", TEXT, "x"));
    }

    @Test
    void otherKeysCannotDecrypt() throws Exception {
        FieldCrypto other = new FieldCrypto(Keyring.parse(Keyring.generate()));
        byte[] c = crypto.protect(Protection.Mode.DETERMINISTIC, "nik", TEXT, "3201010101010001");
        assertThrows(IllegalStateException.class, () -> other.decrypt(Protection.Mode.DETERMINISTIC, "nik", TEXT, c));
        assertFalse(Arrays.equals(c, other.protect(Protection.Mode.DETERMINISTIC, "nik", TEXT, "3201010101010001")));
    }

    @Test
    void keyringErrorsDoNotEchoTheSecret() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> Keyring.parse("{\"version\":1,"
                + "\"randomized\":{\"primaryKeyId\":1,\"key\":[]},\"deterministic\":{},\"token\":{}}"));
        assertFalse(e.getMessage().contains("primaryKeyId"), e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> Keyring.parse("not json"));
    }

    @Test
    void redactsPatternsInText() {
        Redactor r = new Redactor(Redactor.PATTERNS);
        Redactor.Result res = r.redact("NIK saya 3201010101010001, kartu 4111 1111 1111 1111, mail budi.s@contoh.co.id, "
                + "hp +62 812-3456-7890 atau 081234567890; nomor pesanan 1234567890123 tetap");
        assertEquals("NIK saya [NIK], kartu [CARD], mail [EMAIL], hp [PHONE] atau [PHONE]; nomor pesanan 1234567890123 tetap",
                res.text());
        assertArrayEquals(new int[] {1, 1, 1, 2}, res.matches());   // email, card, nik, phone
        assertEquals("tanpa data pribadi", r.redact("tanpa data pribadi").text());
        assertNull(r.redact(null).text());
        // only the chosen patterns run
        assertEquals("kartu [CARD] mail a@b.co", new Redactor(List.of("card")).redact("kartu 4111111111111111 mail a@b.co").text());
        assertThrows(IllegalArgumentException.class, () -> new Redactor(List.of("passport")));
    }

    @Test
    void luhn() {
        assertTrue(Redactor.luhn("4111111111111111"));
        assertTrue(Redactor.luhn("5500-0000-0000-0004"));
        assertFalse(Redactor.luhn("4111111111111112"));
    }

    @Test
    void derivationOpensOnlyPart() {
        Map<String, Object> derive = new java.util.LinkedHashMap<>();
        derive.put("card_bin", "SUBSTRING(card FROM 1 FOR 6)");
        derive.put("dom", "LOWER(SUBSTRING(email FROM POSITION('@' IN email) + 1))");
        derive.put("nik_len", "CHAR_LENGTH(nik)");
        derive.put("pw_set", "password IS NOT NULL");
        ProtectPlan.Result r = ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("nik", "deterministic", "card", "randomized",
                "email", "randomized", "password", "drop"), derive));
        assertEquals(List.of(), r.problems());
        Schema.Table out = r.plan().outputSchema().table("public.customers");
        assertEquals(LogicalType.of(Kind.INT), out.field("nik_len").type(), "the type comes from the expression");
        assertEquals(LogicalType.of(Kind.BOOLEAN), out.field("pw_set").type());
        assertNull(out.field("password"), "dropped, yet derive may still read it");
        ProtectPlan.TablePlan t = r.plan().tables.get("public.customers");
        Object[] row = {1L, "3201010101010001", "4111111111111111", "Budi@Contoh.co.id", "s3cret", null, null};
        assertEquals("411111", derive(t, "card_bin", row));
        assertEquals("contoh.co.id", derive(t, "dom", row));
        assertEquals(16, derive(t, "nik_len", row));
        assertEquals(true, derive(t, "pw_set", row));
        row[2] = "123456";
        assertNull(derive(t, "card_bin", row), "a short value would be returned whole: withheld");
        row[3] = "no-at-sign";
        assertNull(derive(t, "dom", row), "without @ the result is the whole value: withheld");

        for (String bad : List.of("card", "UPPER(card)", "CAST(nik AS VARCHAR(40))", "password"))
            assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("card", "randomized", "nik", "token",
                    "password", "drop"), Map.of("x", bad)))).get(0).contains("whole protected field"), bad);
        assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("card", "randomized"), Map.of("x", "LEFT(card, 6)"))))
                .get(0).length() > 0, "outside the subset");
        assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("card", "randomized"), Map.of("x", "SUBSTRING(nope FROM 1)"))))
                .get(0).contains("no table of the source has every field"));
    }

    static Object derive(ProtectPlan.TablePlan t, String name, Object[] row) {
        int i = java.util.Arrays.asList(t.names()).indexOf(name);
        Derivation d = t.derivations()[i];
        Object res;
        try {
            res = d.compiled().evaluator().eval(row);
        } catch (dev.arus.runtime.expr.Expr.EvalError e) {
            res = null;
        }
        return d.apply(res, row);
    }

    static Map<String, Object> protect(Object fields, Object derive) {
        java.util.LinkedHashMap<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("key", "${env:PII_KEY}");
        if (fields != null) m.put("fields", fields);
        if (derive != null) m.put("derive", derive);
        return m;
    }

    @Test
    void planBuildsTheProtectedSchema() {
        ProtectPlan.Result r = ProtectPlan.plan("source.protect", SRC, Map.of(), protect(Map.of(
                "nik", "deterministic", "card", Map.of("mode", "randomized"), "password", "drop",
                "complaint", Map.of("mode", "redact", "patterns", List.of("nik", "card"))), Map.of("card_bin", "SUBSTRING(card FROM 1 FOR 6)")));
        assertEquals(List.of(), r.problems());
        Schema.Table c = r.plan().outputSchema().table("public.customers");
        assertEquals(List.of("id", "nik", "card", "email", "complaint", "balance", "card_bin"),
                c.fields().stream().map(Schema.Field::name).toList());
        assertEquals(Kind.BYTES, c.field("nik").type().kind());
        assertEquals(Protection.Mode.DETERMINISTIC, c.field("nik").protection().mode());
        assertEquals(TEXT, c.field("nik").protection().plainType());
        assertEquals(Protection.Mode.REDACT, c.field("complaint").protection().mode());
        assertEquals(TEXT, c.field("complaint").type());
        assertNull(c.field("email").protection());
        // an unqualified column applies to every table that has it
        assertEquals(Protection.Mode.DETERMINISTIC, r.plan().outputSchema().table("public.logs").field("nik").protection().mode());
        assertTrue(r.plan().active());
        assertTrue(r.plan().needsKey());
    }

    static List<String> errors(ProtectPlan.Result r) {
        return r.problems().stream().filter(p -> p.severity() == Problem.Severity.ERROR).map(Problem::message).toList();
    }

    @Test
    void planRefusesWhatSpecForbids() {
        assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("id", "randomized"), null)))
                .get(0).contains("primary key column public.customers.id can only be deterministic or token"));
        assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("id", "drop"), null))).get(0).contains("cannot be dropped"));
        assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("balance", "redact"), null))).get(0).contains("redact applies to text"));
        assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("nope", "token"), null))).get(0).contains("no table"));
        assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("nik", "hash"), null))).get(0).contains("unknown mode"));
        Map<String, Object> literalKey = new java.util.LinkedHashMap<>(protect(Map.of("nik", "token"), null));
        literalKey.put("key", "{\"version\":1}");
        assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), literalKey)).get(0).contains("must be a secret reference"));
        Map<String, Object> noKey = Map.of("fields", Map.of("nik", "token"));
        assertTrue(errors(ProtectPlan.plan("p", SRC, Map.of(), noKey)).get(0).contains("need a key"));
        // redact and derive alone need no key on a table with a primary key
        assertEquals(List.of(), errors(ProtectPlan.plan("p", SRC.tables().get(0).name().equals("x") ? SRC
                : new Schema(List.of(SRC.tables().get(0))), Map.of(), Map.of("fields", Map.of("complaint", "redact")))));
    }

    /** A fixed stream of 9s: every digit draw gives 9, a leading digit 1, a shift +/- 10 days. */
    static final Scrambler.Keyed NINES = (plain, c) -> {
        byte[] b = new byte[32];
        Arrays.fill(b, (byte) 9);
        return b;
    };

    @Test
    void scrambleKeepsTypeAndShape() {
        Scrambler plain = new Scrambler(0, 0, 0);
        assertEquals("jjjj.jjj@jjjjj.jjj", plain.scramble(TEXT, "budi.san@gmail.com", NINES));
        assertEquals("Jjjj Jjjjjjj", plain.scramble(TEXT, "Budi Santoso", NINES));
        assertEquals("+99 999-9999", plain.scramble(TEXT, "+62 812-3456", NINES));
        assertEquals(1999999999, plain.scramble(LogicalType.of(Kind.INT), Integer.MAX_VALUE, NINES));
        assertEquals(-19, plain.scramble(LogicalType.of(Kind.INT), -42, NINES));
        assertEquals(9, plain.scramble(LogicalType.of(Kind.INT), 0, NINES));
        assertEquals(1999999999999999999L, plain.scramble(LogicalType.of(Kind.BIGINT), Long.MIN_VALUE + 1, NINES) instanceof Long l ? -l : 0);
        assertEquals(new BigDecimal("1999.99"), plain.scramble(LogicalType.decimal(12, 2), new BigDecimal("1234.56"), NINES));
        assertEquals(java.time.LocalDate.of(1990, 5, 5),
                plain.scramble(LogicalType.of(Kind.DATE), java.time.LocalDate.of(1990, 5, 15), NINES));
        assertEquals(Instant.parse("2026-01-01T10:15:30Z"),
                plain.scramble(LogicalType.temporal(Kind.TIMESTAMP_LTZ, 6), Instant.parse("2026-01-11T10:15:30Z"), NINES));
        assertNull(plain.scramble(TEXT, null, NINES));

        // keep_first / keep_last count letters and digits only
        Scrambler last4 = new Scrambler(0, 4, 0);
        assertEquals("9999-9999-9999-1234", last4.scramble(TEXT, "4111-1111-1111-1234", NINES));
        assertEquals(1999991234L, last4.scramble(LogicalType.of(Kind.BIGINT), 8123451234L, NINES));
        assertEquals("412345999999", new Scrambler(6, 0, 0).scramble(TEXT, "412345678901", NINES));
        // keeping half or more would leave too little scrambled: then nothing is kept
        assertEquals("99999", new Scrambler(2, 2, 0).scramble(TEXT, "12345", NINES));
        assertEquals("1299999990", new Scrambler(2, 2, 0).scramble(TEXT, "1234567890", NINES));
    }

    @Test
    void scrambleIsKeyedAndDeterministic() throws Exception {
        Scrambler s = new Scrambler(0, 0, 0);
        java.util.function.Function<String, Object> nik = v -> s.scramble(TEXT, v, (b, c) -> crypto.scrambleBlock("nik", b, c));
        Object a = nik.apply("3201010101010001");
        assertEquals(a, nik.apply("3201010101010001"), "same value, same column: same result");
        assertTrue(a.toString().matches("\\d{16}"));
        assertNotEquals("3201010101010001", a);
        assertNotEquals(a, s.scramble(TEXT, "3201010101010001", (b, c) -> crypto.scrambleBlock("ktp", b, c)),
                "another column scrambles differently");
        FieldCrypto other = new FieldCrypto(Keyring.parse(Keyring.generate()));
        assertNotEquals(a, s.scramble(TEXT, "3201010101010001", (b, c) -> other.scrambleBlock("nik", b, c)),
                "another key scrambles differently");
        // long text draws past the first block
        String longText = "x".repeat(500);
        Object l = s.scramble(TEXT, longText, (b, c) -> crypto.scrambleBlock("note", b, c));
        assertTrue(l.toString().matches("[a-z]{500}"));
        assertTrue(l.toString().chars().distinct().count() > 20);
    }

    static final LogicalType JSONB = LogicalType.of(Kind.JSON);

    @Test
    void scrambleJsonKeepsStructure() throws Exception {
        String doc = "{\"nik\":\"3201010101010001\",\"email\":\"budi@mail.co\",\"age\":42,\"score\":7.50,"
                + "\"vip\":true,\"note\":null,\"born\":\"1990-05-15\",\"seen\":\"2026-01-11T10:15:30+07:00\","
                + "\"tags\":[\"Abc\",12],\"addr\":{\"city\":\"Bandung\",\"zip\":\"40111\"}}";
        assertEquals("{\"nik\":\"9999999999999999\",\"email\":\"jjjj@jjjj.jj\",\"age\":19,\"score\":1.99,"
                + "\"vip\":true,\"note\":null,\"born\":\"1990-05-05\",\"seen\":\"2026-01-01T10:15:30+07:00\","
                + "\"tags\":[\"Jjj\",19],\"addr\":{\"city\":\"Jjjjjjj\",\"zip\":\"99999\"}}",
                new Scrambler(0, 0, 0).scramble(JSONB, doc, NINES));
        // keys: only those values, at any depth, with their whole subtree
        assertEquals("{\"nik\":\"9999999999999999\",\"email\":\"budi@mail.co\",\"addr\":{\"city\":\"Jjjjjjj\",\"zip\":\"40111\"},"
                        + "\"x\":{\"nik\":[\"999\",{\"a\":\"j\"}]}}",
                new Scrambler(0, 0, 0, List.of("nik", "city")).scramble(JSONB,
                        "{\"nik\":\"3201010101010001\",\"email\":\"budi@mail.co\",\"addr\":{\"city\":\"Bandung\",\"zip\":\"40111\"},"
                                + "\"x\":{\"nik\":[\"123\",{\"a\":\"b\"}]}}", NINES));
        // each leaf on its own: the same e-mail scrambles the same in any document and as a text column
        Scrambler s = new Scrambler(0, 0, 0);
        Scrambler.Keyed k = (b, c) -> crypto.scrambleBlock("profile", b, c);
        var m = new com.fasterxml.jackson.databind.ObjectMapper();
        String a = m.readTree(s.scramble(JSONB, "{\"email\":\"budi@mail.co\",\"n\":1}", k).toString()).get("email").asText();
        String b = m.readTree(s.scramble(JSONB, "[{\"other\":\"budi@mail.co\"}]", k).toString()).get(0).get("other").asText();
        assertEquals(a, b);
        assertNotEquals("budi@mail.co", a);
        // not JSON at all: scrambled as text
        assertEquals("jjj jjjj", s.scramble(JSONB, "not json", NINES));
    }

    static final Schema PEOPLE = Schema.builder()
            .table("public.people")
            .field("id", LogicalType.of(Kind.BIGINT), false)
            .field("name", LogicalType.string(80), true)
            .field("phone", TEXT, true)
            .field("born", LogicalType.of(Kind.DATE), true)
            .field("salary", LogicalType.decimal(12, 2), true)
            .field("vip", LogicalType.of(Kind.BOOLEAN), true)
            .field("profile", LogicalType.of(Kind.JSON), true)
            .primaryKey("id")
            .build();

    @Test
    void planScramblesInPlace() {
        ProtectPlan.Result r = ProtectPlan.plan("p", PEOPLE, Map.of(), protect(Map.of(
                "name", "scramble", "phone", Map.of("mode", "scramble", "keep_first", 4),
                "born", Map.of("mode", "scramble", "shift_days", 90), "salary", "scramble",
                "profile", Map.of("mode", "scramble", "keys", List.of("nik", "email"))), null));
        assertEquals(List.of(), r.problems());
        Schema.Table t = r.plan().outputSchema().table("public.people");
        assertEquals(LogicalType.string(80), t.field("name").type(), "the type, length bound included, stays");
        assertEquals(Protection.Mode.SCRAMBLE, t.field("name").protection().mode());
        assertEquals(LogicalType.of(Kind.DATE), t.field("born").type());
        assertEquals(LogicalType.decimal(12, 2), t.field("salary").type());
        assertTrue(r.plan().needsKey(), "scramble is keyed");
        ProtectPlan.TablePlan tp = r.plan().tables.get("public.people");
        assertEquals(new Scrambler(4, 0, Scrambler.DEFAULT_SHIFT_DAYS), tp.scramblers()[2]);
        assertEquals(new Scrambler(0, 0, 90), tp.scramblers()[3]);
        assertEquals(new Scrambler(0, 0, Scrambler.DEFAULT_SHIFT_DAYS, List.of("nik", "email")), tp.scramblers()[6]);
        assertEquals(LogicalType.of(Kind.JSON), t.field("profile").type());
        // scrambled values stay readable: a filter may use them
        assertDoesNotThrow(() -> dev.arus.runtime.expr.Expr.compile("phone LIKE '0812%'", t.fields(), dev.arus.runtime.expr.Expr.Use.FILTER));
    }

    @Test
    void planRefusesScrambleWhereItCannotWork() {
        java.util.function.Function<Object, String> err = rule -> errors(ProtectPlan.plan("p", PEOPLE, Map.of(),
                protect(rule instanceof Map<?, ?> m && m.containsKey("id") ? (Map<String, Object>) m : Map.of("phone", rule), null))).get(0);
        assertTrue(err.apply(Map.of("id", "scramble")).contains("cannot be scrambled"));
        assertTrue(err.apply(Map.of("vip", "scramble", "id", "deterministic")).contains("scramble applies to text"));
        assertTrue(err.apply(Map.of("mode", "scramble", "shift_days", 10)).contains("shift_days applies to dates"));
        assertTrue(err.apply(Map.of("mode", "scramble", "keys", List.of("a"))).contains("keys applies to JSON fields"));
        assertTrue(err.apply(Map.of("mode", "scramble", "keys", List.of())).contains("non-empty list"));
        assertTrue(err.apply(Map.of("mode", "token", "keep_last", 4)).contains("keep_last applies to mode scramble"));
        assertTrue(err.apply(Map.of("mode", "scramble", "keep_last", -1)).contains("whole number"));
        assertTrue(errors(ProtectPlan.plan("p", PEOPLE, Map.of(), protect(Map.of("born", Map.of("mode", "scramble",
                "keep_first", 2)), null))).get(0).contains("keep_first and keep_last apply to text and numbers"));
    }

    @Test
    void pipelineMayOnlyTightenAScramble() {
        Map<String, Map<String, ProtectPlan.Rule>> catalog = Map.of("public.people", Map.of(
                "phone", new ProtectPlan.Rule("scramble", List.of(), 0, 4, 0),
                "name", ProtectPlan.Rule.of("redact"),
                "born", new ProtectPlan.Rule("scramble", List.of(), 0, 0, 60),
                "profile", new ProtectPlan.Rule("scramble", List.of(), 0, 0, 0, List.of("nik"))));
        for (var ok : List.of(Map.<String, Object>of("name", "scramble"), Map.<String, Object>of("phone", "token"),
                Map.<String, Object>of("phone", Map.of("mode", "scramble", "keep_last", 2)),
                Map.<String, Object>of("born", Map.of("mode", "scramble", "shift_days", 365)),
                Map.<String, Object>of("profile", Map.of("mode", "scramble", "keys", List.of("nik", "email"))),
                Map.<String, Object>of("profile", "scramble")))
            assertEquals(List.of(), errors(ProtectPlan.plan("p", PEOPLE, catalog, protect(ok, null))), ok.toString());
        for (var bad : List.of(Map.<String, Object>of("phone", "deterministic"), Map.<String, Object>of("phone", "redact")))
            assertTrue(errors(ProtectPlan.plan("p", PEOPLE, catalog, protect(bad, null))).get(0).contains("may only tighten"), bad.toString());
        for (var bad : List.of(Map.<String, Object>of("phone", Map.of("mode", "scramble", "keep_last", 6)),
                Map.<String, Object>of("born", "scramble")))
            assertTrue(errors(ProtectPlan.plan("p", PEOPLE, catalog, protect(bad, null))).get(0).contains("keep less and shift further"), bad.toString());
        assertTrue(errors(ProtectPlan.plan("p", PEOPLE, catalog, protect(Map.of("profile", Map.of("mode", "scramble",
                "keys", List.of("email"))), null))).get(0).contains("may add keys, not remove them"));
    }

    @Test
    void pipelineMayOnlyTightenTheCatalog() {
        Map<String, Map<String, ProtectPlan.Rule>> catalog = Map.of("public.customers", Map.of(
                "nik", ProtectPlan.Rule.of("deterministic"), "complaint", ProtectPlan.Rule.of("redact"),
                "card", ProtectPlan.Rule.of("randomized")));
        // inherited without a protect block in the pipeline
        ProtectPlan.Result inherited = ProtectPlan.plan("p", SRC, catalog, Map.of("key", "${env:K}"));
        assertEquals(List.of(), errors(inherited));
        assertEquals(Protection.Mode.RANDOMIZED, inherited.plan().outputSchema().table("public.customers").field("card").protection().mode());
        // tighten: allowed
        for (var ok : List.of(Map.of("nik", "token"), Map.of("nik", "randomized"), Map.of("complaint", "randomized"),
                Map.of("card", "drop")))
            assertEquals(List.of(), errors(ProtectPlan.plan("p", SRC, catalog, protect(ok, null))), ok.toString());
        // loosen: refused
        for (var bad : List.of(Map.of("card", "deterministic"), Map.of("card", "redact"), Map.of("nik", "redact")))
            assertTrue(errors(ProtectPlan.plan("p", SRC, catalog, protect(bad, null))).get(0).contains("may only tighten"), bad.toString());
        assertTrue(errors(ProtectPlan.plan("p", SRC, catalog, protect(Map.of("complaint",
                Map.of("mode", "redact", "patterns", List.of("email"))), null))).get(0).contains("not remove them"));
    }

    @Test
    void decryptViewAndDecryptor() throws Exception {
        ProtectPlan plan = ProtectPlan.plan("p", SRC, Map.of(), protect(Map.of("nik", "token", "card", "randomized",
                "email", "deterministic"), null)).plan();
        ProtectPlan.DecryptView bad = plan.decryptView("sink", plan.outputSchema(), List.of("nik", "id", "missing"));
        assertEquals(4, bad.problems().size(), bad.problems().toString());   // nik is a token in both tables
        assertTrue(bad.problems().toString().contains("token") && bad.problems().toString().contains("not protected"));

        ProtectPlan.DecryptView v = plan.decryptView("sink", plan.outputSchema(), List.of("card", "public.customers.email"));
        assertEquals(List.of(), v.problems());
        Schema.Table vt = v.schema().table("public.customers");
        assertEquals(TEXT, vt.field("card").type());
        assertNull(vt.field("card").protection());
        assertEquals(Kind.BYTES, vt.field("nik").type().kind(), "token stays a token");

        Schema.Table w = plan.outputSchema().table("public.customers");
        Object[] row = new Object[w.fields().size()];
        row[w.indexOf("id")] = 7L;
        row[w.indexOf("card")] = crypto.protect(Protection.Mode.RANDOMIZED, "card", TEXT, "4111111111111111");
        row[w.indexOf("email")] = crypto.protect(Protection.Mode.DETERMINISTIC, "email", TEXT, "a@b.co");
        Path keyFile = Files.createTempFile("pii", ".json");
        Files.writeString(keyFile, keyJson);
        ProtectPlan withFileKey = ProtectPlan.plan("p", SRC, Map.of(), Map.of("key", "${file:" + keyFile + "}",
                "fields", Map.of("nik", "token", "card", "randomized", "email", "deterministic"))).plan();
        ArusRecord out = withFileKey.decryptView("sink", withFileKey.outputSchema(), List.of("card", "email")).decryptor()
                .decrypt(new ArusRecord("public.customers", ArusRecord.Op.CREATE, row, null, "public.customers:7",
                        ArusRecord.NO_TIME, null, ArusRecord.NO_TIME, false));
        assertEquals("4111111111111111", out.value(w.indexOf("card")));
        assertEquals("a@b.co", out.value(w.indexOf("email")));
        assertEquals(7L, out.value(w.indexOf("id")));
        Files.delete(keyFile);
    }
}
