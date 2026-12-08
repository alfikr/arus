package dev.arus.runtime.expr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.arus.runtime.expr.Expr.Use;
import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.Protection;
import dev.arus.spi.Schema;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ExprTest {
    static final LogicalType STR = LogicalType.of(Kind.STRING), INT = LogicalType.of(Kind.INT), BYTES = LogicalType.of(Kind.BYTES);
    static final List<Schema.Field> F = List.of(
            new Schema.Field("id", INT, false),
            new Schema.Field("amount", LogicalType.decimal(12, 2), true),
            new Schema.Field("status", STR, true),
            new Schema.Field("n", INT, true),
            new Schema.Field("ts", LogicalType.temporal(Kind.TIMESTAMP, 3), true),
            new Schema.Field("email", BYTES, true, new Protection(Protection.Mode.DETERMINISTIC, STR)),
            new Schema.Field("phone", STR, true, new Protection(Protection.Mode.REDACT, STR)));

    static Object eval(String sql, Use use, Object... row) { return Expr.compile(sql, F, use).evaluator().eval(row); }

    static Object[] row(Integer id, String amount, String status, Integer n) {
        return new Object[] {id, amount == null ? null : new BigDecimal(amount), status, n,
                LocalDateTime.of(2026, 12, 8, 10, 30), new byte[] {1, 2}, "08**"};
    }

    static String rejected(String sql, Use use) {
        return assertThrows(Expr.CompileError.class, () -> Expr.compile(sql, F, use), sql).getMessage();
    }

    @Test
    void evaluatesAndTypes() {
        Expr.Compiled c = Expr.compile("amount * 2", F, Use.MAP);
        assertEquals(LogicalType.decimal(23, 2), c.type);
        assertEquals(new BigDecimal("21.00"), c.evaluator().eval(row(1, "10.50", "a", 1)));
        assertEquals("A-1", eval("UPPER(status) || '-' || CAST(id AS STRING)", Use.MAP, row(1, "1", "a", 1)));
        assertEquals(10L, ((Number) eval("EXTRACT(HOUR FROM ts)", Use.MAP, row(1, "1", "a", 1))).longValue());
        assertEquals(Boolean.TRUE, eval("status IN ('a', 'b') AND amount > 5", Use.FILTER, row(1, "10", "a", 1)));
        assertNull(eval("amount + 1", Use.MAP, row(1, null, "a", 1)));
        assertEquals(Set.of("amount"), Expr.compile("amount + 1", F, Use.MAP).reads);
        assertEquals(1, Expr.compile("amount", F, Use.MAP).bareField);
    }

    @Test
    void runtimeErrorsHaveKinds() {
        Expr.EvalError e = assertThrows(Expr.EvalError.class, () -> eval("id / n", Use.MAP, row(1, "1", "a", 0)));
        assertEquals("DIVISION_BY_ZERO", e.kind);
        e = assertThrows(Expr.EvalError.class, () -> eval("CAST(status AS INT)", Use.MAP, row(1, "1", "abc", 1)));
        assertEquals("INVALID_CAST", e.kind);
        assertFalse(e.getMessage().contains("abc"), "no values in errors");
        assertTrue(Expr.compile("id / n", F, Use.MAP).nullable, "can fail → nullable");
        assertTrue(Expr.compile("CAST(status AS INT)", F, Use.MAP).nullable);
        assertFalse(Expr.compile("id + 1", F, Use.MAP).nullable);
    }

    @Test
    void protectedFieldsOnlyPassOrNullTest() {
        assertEquals(5, Expr.compile("email", F, Use.MAP).bareField);
        assertEquals(Boolean.TRUE, eval("email IS NOT NULL", Use.FILTER, row(1, "1", "a", 1)));
        assertTrue(rejected("UPPER(email)", Use.MAP).contains("protected field email"));
        assertTrue(rejected("email = 'x'", Use.FILTER).contains("protected field email"));
        assertTrue(rejected("email", Use.FILTER).contains("BOOLEAN") || rejected("email", Use.FILTER).contains("protected"));
        // redacted values are already safe text
        assertEquals("08**!", eval("phone || '!'", Use.MAP, row(1, "1", "a", 1)));
    }

    @Test
    void deriveReadsPlainButNotTheWholeValue() {
        Expr.Compiled c = Expr.compile("SUBSTRING(email FROM POSITION('@' IN email) + 1)", F, Use.DERIVE);
        assertEquals("x.id", c.evaluator().eval(new Object[] {1, null, null, null, null, "a@x.id", null}));
        assertTrue(rejected("email", Use.DERIVE).contains("whole protected field"));
        assertTrue(rejected("UPPER(TRIM(email))", Use.DERIVE).contains("whole protected field"));
        assertTrue(rejected("CAST(email AS VARCHAR(100))", Use.DERIVE).contains("whole protected field"));
    }

    @Test
    void outsideTheSubsetIsRejected() {
        assertTrue(rejected("CURRENT_TIMESTAMP", Use.MAP).length() > 0);
        assertTrue(rejected("RAND()", Use.MAP).length() > 0);
        assertTrue(rejected("(SELECT 1)", Use.MAP).length() > 0);
        assertTrue(rejected("SUM(amount) OVER ()", Use.MAP).length() > 0);
        assertTrue(rejected("nope + 1", Use.MAP).contains("unknown field nope"));
        assertTrue(rejected("t.amount", Use.MAP).contains("qualified"));
        assertTrue(rejected("amount + status", Use.MAP).length() > 0);
        assertTrue(rejected("amount + 1", Use.FILTER).contains("BOOLEAN"));
        assertTrue(rejected("REGEXP_REPLACE(status, 'a', 'b')", Use.MAP).length() > 0);
    }
}
