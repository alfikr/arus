package arus.spike.expr;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.function.Function;

/** Expressions under test, each with a hand-written Java baseline of the intended SQL semantics. */
final class Cases {
    record Ok(String id, SqlExpr.Use use, String sql, Function<Txn, Object> java) {}
    record Bad(String id, SqlExpr.Use use, String sql, String why) {}

    static final List<Ok> OK = List.of(
        new Ok("F1", SqlExpr.Use.FILTER, "amount > 100 AND status = 'PAID'",
                t -> t.amount > 100 && t.status.equals("PAID")),
        new Ok("F2", SqlExpr.Use.FILTER, "nik IS NOT NULL AND card_number IS NULL",
                t -> t.cardNumber == null),
        new Ok("F3", SqlExpr.Use.FILTER, "nik = nik_ref",
                t -> t.nikRef == null ? null : t.nik.equals(t.nikRef)),
        new Ok("M1", SqlExpr.Use.MAP, "CASE WHEN status = 'PAID' THEN amount * 1.1 ELSE 0 END",
                t -> t.status.equals("PAID") ? t.amount * 1.1 : 0.0),
        new Ok("M2", SqlExpr.Use.MAP, "UPPER(TRIM(merchant)) || '-' || CAST(account_id AS VARCHAR)",
                t -> t.merchant == null ? null : t.merchant.trim().toUpperCase(Locale.ROOT) + "-" + t.accountId),
        new Ok("M3", SqlExpr.Use.MAP, "COALESCE(note, 'none')",
                t -> t.note == null ? "none" : t.note),
        new Ok("M4", SqlExpr.Use.MAP, "CAST(amount AS DECIMAL(18, 2))",
                t -> FlinkSemantics.fit(BigDecimal.valueOf(t.amount), 18, 2)),
        new Ok("M7", SqlExpr.Use.MAP, "CAST(amount * 1e16 AS DECIMAL(18, 2))",          // overflow -> NULL
                t -> FlinkSemantics.fit(BigDecimal.valueOf(t.amount * 1e16), 18, 2)),
        new Ok("M8", SqlExpr.Use.MAP, "CAST(CAST(amount AS DECIMAL(18, 3)) AS DECIMAL(18, 1))",
                t -> FlinkSemantics.fit(FlinkSemantics.fit(BigDecimal.valueOf(t.amount), 18, 3), 18, 1)),
        new Ok("M5", SqlExpr.Use.MAP, "EXTRACT(HOUR FROM ts)",
                t -> (long) Instant.ofEpochMilli(t.ts).atZone(ZoneOffset.UTC).getHour()),
        new Ok("M6", SqlExpr.Use.MAP, "nik",
                t -> Txn.deterministic(t.nik)),
        new Ok("D1", SqlExpr.Use.DERIVE, "SUBSTRING(card_number FROM 1 FOR 6)",
                t -> t.cardNumber == null ? null : t.cardNumber.substring(0, 6)),
        new Ok("D2", SqlExpr.Use.DERIVE, "SUBSTRING(nik FROM 1 FOR 4)",
                t -> t.nik.substring(0, 4)));

    static final List<Bad> BAD = List.of(
        new Bad("X1", SqlExpr.Use.FILTER, "ts < CURRENT_TIMESTAMP", "waktu sistem"),
        new Bad("X2", SqlExpr.Use.FILTER, "RAND() > 0.5", "tidak deterministik"),
        new Bad("X3", SqlExpr.Use.FILTER, "amount > (SELECT 1)", "subquery"),
        new Bad("X4", SqlExpr.Use.FILTER, "SUM(amount) > 0", "agregasi"),
        new Bad("X5", SqlExpr.Use.MAP, "ROW_NUMBER() OVER ()", "jendela"),
        new Bad("X6", SqlExpr.Use.FILTER, "amout > 1", "field tidak ada"),
        new Bad("X7", SqlExpr.Use.FILTER, "amount > 1 FROM other", "klausa tambahan"),
        new Bad("X8", SqlExpr.Use.FILTER, "amount * 2", "bukan BOOLEAN"),
        new Bad("X9", SqlExpr.Use.FILTER, "amount + status > 1", "tipe salah"),
        new Bad("P1", SqlExpr.Use.FILTER, "card_number = 'x'", "randomized dibandingkan"),
        new Bad("P2", SqlExpr.Use.FILTER, "nik = '3201'", "deterministic vs literal"),
        new Bad("P3", SqlExpr.Use.FILTER, "OCTET_LENGTH(card_number) > 0", "fungsi atas ciphertext"),
        new Bad("P4", SqlExpr.Use.FILTER, "SUBSTRING(nik FROM 1 FOR 4) = 'x'", "fungsi atas ciphertext"),
        new Bad("P5", SqlExpr.Use.DERIVE, "card_number", "turunan utuh"),
        new Bad("P6", SqlExpr.Use.DERIVE, "UPPER(TRIM(card_number))", "turunan utuh"),
        new Bad("P7", SqlExpr.Use.MAP, "card_number IS NULL OR amount > (SELECT MAX(amount) FROM R)", "subquery ke tabel"),
        new Bad("P8", SqlExpr.Use.FILTER, "nik = '3201' OR TRUE", "pelanggaran yang disederhanakan Calcite"),
        new Bad("P9", SqlExpr.Use.FILTER, "CAST(nik AS VARCHAR) IS NULL", "fungsi atas ciphertext di dalam IS NULL"));

    static boolean same(Object sql, Object java) {
        if (sql instanceof Number a && java instanceof Number b && !(sql instanceof BigDecimal))
            return a.doubleValue() == b.doubleValue();
        if (sql instanceof BigDecimal a && java instanceof BigDecimal b) return a.compareTo(b) == 0;
        return Objects.equals(sql, java);
    }
}
