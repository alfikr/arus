package dev.arus.runtime.expr;

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.Schema;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

/**
 * The gate of the allow-list (spec §5.2): every allowed function, evaluated by Flink SQL (what a {@code sql} node
 * computes) and by the Arus evaluator over the same rows, must give the same value and the same type.
 *
 * Inputs avoid runtime errors (division by zero, invalid casts): there Arus deliberately differs (NULL instead of a
 * failed job, spec §5.2), which {@code ExprTest} covers.
 */
class FlinkParityTest {
    static final int N = 3000;

    static final List<Schema.Field> FIELDS = List.of(
            new Schema.Field("id", LogicalType.of(Kind.BIGINT), false),
            new Schema.Field("i", LogicalType.of(Kind.INT), true),
            new Schema.Field("l", LogicalType.of(Kind.BIGINT), true),
            new Schema.Field("d", LogicalType.of(Kind.DOUBLE), true),
            new Schema.Field("amt", LogicalType.decimal(12, 2), true),
            new Schema.Field("s", LogicalType.of(Kind.STRING), true),
            new Schema.Field("s2", LogicalType.of(Kind.STRING), true),
            new Schema.Field("b", LogicalType.of(Kind.BOOLEAN), true),
            new Schema.Field("dt", LogicalType.of(Kind.DATE), true),
            new Schema.Field("ts", LogicalType.temporal(Kind.TIMESTAMP, 3), true));

    static final List<String> CASES = List.of(
            // logic and comparison
            "i > 10 AND s = 'abc'", "b OR i IS NULL", "NOT b", "i BETWEEN 5 AND 50", "i NOT BETWEEN 5 AND 50",
            "s IN ('ab', 'abc', 'x')", "i NOT IN (1, 2, 3)", "s LIKE 'ab%'", "s NOT LIKE '%c'", "b IS TRUE",
            "b IS NOT FALSE", "s <> 'x'", "amt >= 100.5", "d < i",
            // arithmetic
            "i + l", "l - i * 3", "l / NULLIF(i, 0)", "i / 4", "d / 3", "MOD(l, 7)", "MOD(i, 3)", "-i", "ABS(i - 50)",
            "ABS(amt)", "amt * 2", "amt + 1.25", "amt - i", "amt * amt", "amt / 3", "d * 1.1", "ROUND(d, 2)",
            "ROUND(amt, 1)", "ROUND(amt, 0)", "FLOOR(d)", "CEIL(amt)", "FLOOR(amt)",
            // casts
            "CAST(i AS VARCHAR)", "CAST(l AS VARCHAR)", "CAST(d AS DECIMAL(10, 2))", "CAST(amt AS DOUBLE)",
            "CAST(amt AS DECIMAL(5, 1))", "CAST(amt AS DECIMAL(14, 4))", "CAST(i AS BIGINT)", "CAST(i AS DOUBLE)",
            "CAST(s2 AS DOUBLE)", "CAST(s2 AS DECIMAL(10, 3))", "CAST(dt AS VARCHAR)", "CAST(ts AS DATE)",
            "CAST(b AS VARCHAR)", "CAST(amt AS VARCHAR)", "CAST(i AS STRING)", "CAST(amt AS STRING)",
            "CAST(s AS VARCHAR(3))", "UPPER(CAST(s AS VARCHAR(4)))", "CAST(s AS VARCHAR(3)) || CAST(s2 AS VARCHAR(2))",
            // strings
            "UPPER(s)", "LOWER(s)", "TRIM(s)", "TRIM(LEADING ' ' FROM s)", "CHAR_LENGTH(s)", "SUBSTRING(s FROM 2 FOR 3)",
            "SUBSTRING(s FROM 2)", "s || '-' || CAST(i AS VARCHAR)", "POSITION('b' IN s)", "REPLACE(s, 'a', 'A')",
            "COALESCE(s, 'none')", "NULLIF(s, 'abc')",
            "CASE WHEN i > 50 THEN 'high' WHEN i > 10 THEN 'mid' ELSE 'lo' END",
            "CASE WHEN b THEN amt ELSE 0 END",
            // dates
            "EXTRACT(YEAR FROM dt)", "EXTRACT(MONTH FROM dt)", "EXTRACT(HOUR FROM ts)", "EXTRACT(DAY FROM ts)",
            "dt > DATE '2026-06-01'", "ts >= TIMESTAMP '2026-03-01 00:00:00'");

    static final String[] TEXTS = {"abc", "Abc ", "  abc", "ab", "x", "", "a b c", "ÀbC", "abcabc", "b"};

    static Object[] row(long id, Random r) {
        Object[] v = new Object[FIELDS.size()];
        v[0] = id;
        v[1] = r.nextInt(20) == 0 ? null : r.nextInt(141) - 20;
        v[2] = r.nextInt(20) == 0 ? null : (long) (r.nextDouble() * 2e12) - 1_000_000_000_000L;
        v[3] = r.nextInt(20) == 0 ? null : r.nextDouble() * 2000 - 1000;
        v[4] = r.nextInt(20) == 0 ? null : BigDecimal.valueOf(r.nextLong(-99_999_999_999L, 99_999_999_999L), 2);
        v[5] = r.nextInt(10) == 0 ? null : TEXTS[r.nextInt(TEXTS.length)];
        v[6] = r.nextInt(10) == 0 ? null : r.nextBoolean() ? String.format(java.util.Locale.ROOT, "%.4f", r.nextDouble() * 1000 - 500)
                : String.valueOf(r.nextInt(100000) - 50000);
        v[7] = r.nextInt(10) == 0 ? null : r.nextBoolean();
        v[8] = r.nextInt(20) == 0 ? null : LocalDate.of(2026, 1, 1).plusDays(r.nextInt(400));
        v[9] = r.nextInt(20) == 0 ? null : LocalDateTime.of(2026, 1, 1, 0, 0).plusNanos(r.nextLong(0, 400L * 86_400_000L) * 1_000_000L);
        return v;
    }

    @Test
    void allowListMatchesFlinkSql() throws Exception {
        Random r = new Random(7);
        List<Row> rows = new ArrayList<>(N);
        Map<Long, Object[]> arus = new HashMap<>();
        for (long id = 0; id < N; id++) {
            Object[] v = row(id, r);
            arus.put(id, v);
            rows.add(Row.of(v));
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.getConfig().setLocalTimeZone(ZoneId.of("UTC"));
        TypeInformation<?>[] types = {Types.LONG, Types.INT, Types.LONG, Types.DOUBLE, Types.BIG_DEC, Types.STRING,
                Types.STRING, Types.BOOLEAN, Types.LOCAL_DATE, Types.LOCAL_DATE_TIME};
        String[] names = FIELDS.stream().map(Schema.Field::name).toArray(String[]::new);
        tEnv.createTemporaryView("SRC", env.fromCollection(rows, new RowTypeInfo(types, names)));
        tEnv.executeSql("CREATE TEMPORARY VIEW R AS SELECT id, i, l, d, CAST(amt AS DECIMAL(12, 2)) AS amt, s, s2, b, "
                + "dt, CAST(ts AS TIMESTAMP(3)) AS ts FROM SRC");

        List<String> failures = new ArrayList<>();
        StringBuilder report = new StringBuilder();
        for (String sql : CASES) {
            Expr.Compiled c;
            try {
                c = Expr.compile(sql, FIELDS, Expr.Use.MAP);
            } catch (Expr.CompileError ce) {
                report.append(String.format("%-62s compile error: %s%n", sql, ce.getMessage()));
                failures.add(sql);
                continue;
            }
            Expr.Evaluator e = c.evaluator();
            // nullable wrapper: Flink types CAST(.. AS DECIMAL) NOT NULL yet yields NULL on overflow (spike finding 3)
            Table t;
            try {
                t = tEnv.sqlQuery("SELECT id, CASE WHEN id >= 0 THEN " + sql + " END FROM R");
            } catch (RuntimeException fe) {
                report.append(String.format("%-62s flink error: %s%n", sql, fe.getMessage().lines().findFirst().orElse("")));
                failures.add(sql);
                continue;
            }
            String flinkType = t.getResolvedSchema().getColumnDataTypes().get(1).getLogicalType().asSummaryString()
                    .replace(" NOT NULL", "");
            String arusType = flinkName(c.type);
            int mismatch = 0;
            String first = "";
            try (CloseableIterator<Row> it = t.execute().collect()) {
                while (it.hasNext()) {
                    Row row = it.next();
                    long id = (Long) row.getField(0);
                    Object f = row.getField(1), a;
                    try {
                        a = e.eval(arus.get(id));
                    } catch (Expr.EvalError err) {
                        a = "ERROR " + err.kind + " " + err.detail;
                    }
                    if (!same(f, a) && mismatch++ == 0) first = "id " + id + ": flink=" + show(f) + " arus=" + show(a);
                }
            }
            boolean typeOk = sameType(flinkType, arusType);
            report.append(String.format("%-62s %-16s %-16s %5d %s%n", sql, flinkType, typeOk ? "" : arusType, mismatch, first));
            if (mismatch > 0 || !typeOk) failures.add(sql);
        }
        System.out.println("expression                                                     flink type       arus type (if different)  mismatches\n" + report);
        assertEquals(List.of(), failures);
    }

    static boolean same(Object f, Object a) {
        if (f == null || a == null) return f == a;
        if (f instanceof BigDecimal x && a instanceof BigDecimal y) return x.compareTo(y) == 0 && x.scale() == y.scale();
        if (f instanceof Double x && a instanceof Double y) return Double.compare(x, y) == 0;
        return f.equals(a);
    }

    static String show(Object o) { return o == null ? "null" : o + " (" + o.getClass().getSimpleName() + ")"; }

    static String flinkName(LogicalType t) {
        return switch (t.kind()) {
            case STRING -> t.bounded() ? "VARCHAR(" + t.precision() + ")" : "STRING";
            case JSON -> "STRING";
            case BYTES -> "BYTES";
            case DECIMAL -> "DECIMAL(" + t.precision() + ", " + t.scale() + ")";
            case TIMESTAMP -> "TIMESTAMP(" + t.precision() + ")";
            case TIMESTAMP_LTZ -> "TIMESTAMP_LTZ(" + t.precision() + ")";
            case TIME -> "TIME(" + t.precision() + ")";
            default -> t.kind().name();
        };
    }

    /** Arus has one text type with an optional length: Flink's CHAR(n) and VARCHAR(n) are both STRING(n). */
    static boolean sameType(String flink, String arus) {
        if (arus.equals("STRING")) return flink.equals("STRING") || flink.equals("VARCHAR(2147483647)");
        if (arus.startsWith("VARCHAR(")) return flink.equals(arus) || flink.equals(arus.substring(3));
        return flink.equals(arus);
    }
}
