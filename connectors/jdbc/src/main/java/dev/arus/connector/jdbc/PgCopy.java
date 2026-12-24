package dev.arus.connector.jdbc;

import dev.arus.spi.LogicalType;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * {@code bulk_write: copy} on PostgreSQL: upserts of one table go with COPY into a temporary staging table, then one
 * {@code INSERT … SELECT … ON CONFLICT} moves them into the target, in the committer's transaction (roadmap M1.5
 * finding 17: binding 50 columns per row and waiting for each batch held the sink at about 10,000 rows a second).
 *
 * The staging columns have the types the driver gives the bound parameters of the row-by-row upsert (boolean, int4,
 * int8, float4, float8, numeric, varchar, bytea, date, time, timestamp, timestamptz), and the SELECT uses the same
 * expressions as its placeholders ({@code CAST(… AS jsonb)}), so the target converts the values exactly as it does for
 * the upsert. {@code arus_seq} numbers the rows; {@code DISTINCT ON} the key keeps the last change of a row, which is
 * what running the upserts in turn leaves.
 */
final class PgCopy {
    private PgCopy() {}

    static final String SEQ = "arus_seq";

    /** Statements for one table; {@code create} makes the staging table of the session. */
    record Plan(String stage, String create, String copy, String insert, String clear) implements Serializable {}

    /**
     * @param exprs per source field, the placeholder of the row-by-row upsert ({@code ?} or {@code CAST(? AS jsonb)});
     *              {@code extra} are columns after the fields with a literal value (the soft delete column's NULL)
     */
    static Plan plan(int index, String table, List<String> cols, List<String> exprs, LogicalType[] types, int[] key,
                     List<String> keyNames) {
        if (key.length == 0) return null;
        Dialect d = Dialect.POSTGRES;
        String stage = "arus_stage_" + index;
        String qualified = "pg_temp." + stage;
        List<String> stageCols = new ArrayList<>();
        for (int i = 0; i < types.length; i++) stageCols.add("c" + i + " " + stageType(types[i]));
        stageCols.add(SEQ + " bigint");
        String create = "CREATE TEMP TABLE IF NOT EXISTS " + stage + " (" + String.join(", ", stageCols) + ") ON COMMIT DELETE ROWS";
        String names = IntStream.range(0, types.length).mapToObj(i -> "c" + i).collect(Collectors.joining(", "));
        String copy = "COPY " + qualified + " (" + names + ", " + SEQ + ") FROM STDIN";
        List<String> select = new ArrayList<>();
        for (int i = 0; i < exprs.size(); i++)
            select.add(i < types.length ? exprs.get(i).replace("?", "s.c" + i) : exprs.get(i));
        String keys = IntStream.of(key).mapToObj(i -> "c" + i).collect(Collectors.joining(", "));
        // WHERE true: ON CONFLICT right after a FROM item could be read as a join condition
        String from = "SELECT " + String.join(", ", select) + " FROM (SELECT DISTINCT ON (" + keys + ") * FROM " + qualified
                + " ORDER BY " + keys + ", " + SEQ + " DESC) s WHERE true";
        return new Plan(stage, create, copy, d.upsertFrom(table, cols, from, keyNames), "TRUNCATE " + qualified);
    }

    /** The type pgjdbc gives a parameter bound as {@link JdbcCommitter#bind} binds it. */
    static String stageType(LogicalType t) {
        return switch (t.kind()) {
            case BOOLEAN -> "boolean";
            case INT -> "integer";
            case BIGINT -> "bigint";
            case FLOAT -> "real";
            case DOUBLE -> "double precision";
            case DECIMAL -> "numeric";
            case STRING, JSON -> "varchar";
            case BYTES -> "bytea";
            case DATE -> "date";
            case TIME -> "time";
            case TIMESTAMP -> "timestamp";
            case TIMESTAMP_LTZ -> "timestamptz";
        };
    }

    /** One row of COPY text format: the values, then the sequence number. */
    static void row(StringBuilder b, LogicalType[] types, Object[] values, long seq) {
        for (int i = 0; i < types.length; i++) {
            value(b, types[i], values[i]);
            b.append('\t');
        }
        b.append(seq).append('\n');
    }

    static void value(StringBuilder b, LogicalType t, Object v) {
        if (v == null) {
            b.append("\\N");
            return;
        }
        switch (t.kind()) {
            case BOOLEAN -> b.append((Boolean) v ? 't' : 'f');
            // Java's NaN, Infinity and exponent forms are PostgreSQL float input too
            case INT, BIGINT, FLOAT, DOUBLE -> b.append(v);
            case DECIMAL -> b.append(((BigDecimal) v).toPlainString());
            case STRING, JSON -> text(b, (String) v);
            case BYTES -> {
                b.append("\\\\x");   // bytea hex input \x…, its backslash escaped for COPY
                for (byte x : (byte[]) v) b.append(HEX[(x >> 4) & 0xf]).append(HEX[x & 0xf]);
            }
            case DATE -> date(b, (LocalDate) v);
            case TIME -> time(b, (LocalTime) v);
            case TIMESTAMP -> timestamp(b, (LocalDateTime) v, "");
            case TIMESTAMP_LTZ -> timestamp(b, LocalDateTime.ofInstant((Instant) v, ZoneOffset.UTC), "+00");
        }
    }

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private static void text(StringBuilder b, String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> b.append(c);
            }
        }
    }

    // pgjdbc sends LocalDate.MAX/MIN and LocalDateTime.MAX/MIN as infinity and -infinity
    private static void date(StringBuilder b, LocalDate d) {
        if (d.equals(LocalDate.MAX)) b.append("infinity");
        else if (d.equals(LocalDate.MIN)) b.append("-infinity");
        else {
            day(b, d);
            if (d.getYear() <= 0) b.append(" BC");
        }
    }

    private static void timestamp(StringBuilder b, LocalDateTime t, String zone) {
        if (t.equals(LocalDateTime.MAX)) b.append("infinity");
        else if (t.equals(LocalDateTime.MIN)) b.append("-infinity");
        else {
            day(b, t.toLocalDate());
            b.append(' ');
            time(b, t.toLocalTime());
            b.append(zone);
            if (t.getYear() <= 0) b.append(" BC");
        }
    }

    /** ISO date with the year of era: year 0 is 1 BC. */
    private static void day(StringBuilder b, LocalDate d) {
        int y = d.getYear() <= 0 ? 1 - d.getYear() : d.getYear();
        String ys = Integer.toString(y);
        for (int i = ys.length(); i < 4; i++) b.append('0');
        b.append(ys).append('-');
        two(b, d.getMonthValue());
        b.append('-');
        two(b, d.getDayOfMonth());
    }

    private static void time(StringBuilder b, LocalTime t) {
        two(b, t.getHour());
        b.append(':');
        two(b, t.getMinute());
        b.append(':');
        two(b, t.getSecond());
        if (t.getNano() != 0) {
            String n = Integer.toString(t.getNano());
            b.append('.');
            for (int i = n.length(); i < 9; i++) b.append('0');
            b.append(n);
        }
    }

    private static void two(StringBuilder b, int v) {
        if (v < 10) b.append('0');
        b.append(v);
    }
}
