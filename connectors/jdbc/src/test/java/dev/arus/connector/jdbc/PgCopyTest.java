package dev.arus.connector.jdbc;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.RecordDecryptor;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.Test;

class PgCopyTest {
    static final LogicalType[] TYPES = {
            LogicalType.of(Kind.BIGINT), LogicalType.of(Kind.STRING), LogicalType.of(Kind.BOOLEAN), LogicalType.of(Kind.INT),
            LogicalType.of(Kind.FLOAT), LogicalType.of(Kind.DOUBLE), LogicalType.decimal(20, 4), LogicalType.of(Kind.BYTES),
            LogicalType.of(Kind.DATE), LogicalType.temporal(Kind.TIME, 6), LogicalType.temporal(Kind.TIMESTAMP, 6),
            LogicalType.temporal(Kind.TIMESTAMP_LTZ, 6), LogicalType.of(Kind.JSON), LogicalType.string(36)};
    static final String COLS = "id bigint PRIMARY KEY, s text, b boolean, i integer, f real, d double precision, n numeric(20,4), "
            + "bin bytea, dt date, t time, ts timestamp, tz timestamptz, j jsonb, u uuid";
    static final List<String> NAMES = List.of("id", "s", "b", "i", "f", "d", "n", "bin", "dt", "t", "ts", "tz", "j", "u");

    static String encode(LogicalType t, Object v) {
        StringBuilder b = new StringBuilder();
        PgCopy.value(b, t, v);
        return b.toString();
    }

    @Test
    void encodesCopyText() {
        assertEquals("\\N", encode(TYPES[1], null));
        assertEquals("a\\\\b\\tc\\nd\\re", encode(TYPES[1], "a\\b\tc\nd\re"));
        assertEquals("\\\\x00ff10", encode(TYPES[7], new byte[]{0, (byte) 0xff, 0x10}));
        assertEquals("NaN", encode(TYPES[5], Double.NaN));
        assertEquals("-Infinity", encode(TYPES[4], Float.NEGATIVE_INFINITY));
        assertEquals("12345678901234567890.1234", encode(LogicalType.decimal(30, 4), new BigDecimal("12345678901234567890.1234")));
        assertEquals("0.00000001", encode(LogicalType.decimal(30, 8), new BigDecimal("1E-8")));
        assertEquals("0044-03-15 BC", encode(TYPES[8], LocalDate.of(-43, 3, 15)));
        assertEquals("infinity", encode(TYPES[8], LocalDate.MAX));
        assertEquals("12345-01-02", encode(TYPES[8], LocalDate.of(12345, 1, 2)));
        assertEquals("2024-02-29 00:00:00", encode(TYPES[10], LocalDateTime.of(2024, 2, 29, 0, 0)));
        assertEquals("2024-02-29 01:02:03.000004000+00", encode(TYPES[11], Instant.parse("2024-02-29T01:02:03.000004Z")));
        assertEquals("23:59:59.999999000", encode(TYPES[9], LocalTime.of(23, 59, 59, 999_999_000)));
        assertEquals("t", encode(TYPES[2], true));
    }

    @Test
    void stagesTheSameValuesTheUpsertBinds() {
        PgCopy.Plan p = PgCopy.plan(3, "\"public\".\"t\"", NAMES, NAMES.stream().map(n -> n.equals("j") ? "CAST(? AS jsonb)"
                : n.equals("u") ? "CAST(? AS uuid)" : "?").toList(), TYPES, new int[]{0}, List.of("id"));
        assertTrue(p.create().startsWith("CREATE TEMP TABLE IF NOT EXISTS arus_stage_3 (c0 bigint, c1 varchar"), p.create());
        assertTrue(p.insert().contains("CAST(s.c12 AS jsonb), CAST(s.c13 AS uuid) FROM (SELECT DISTINCT ON (c0) * FROM "
                + "pg_temp.arus_stage_3 ORDER BY c0, arus_seq DESC) s WHERE true ON CONFLICT (\"id\") DO UPDATE SET"), p.insert());
        assertNull(PgCopy.plan(0, "t", NAMES, NAMES, TYPES, new int[0], List.of()), "no key, no upsert to stage for");
    }

    static Object[] row(long id, int variant) {
        Object[] v = new Object[TYPES.length];
        v[0] = id;
        if (variant % 7 == 3) return v;   // all NULL but the key
        v[1] = switch (variant % 5) {
            case 0 -> "tab\tnew\nline\rback\\slash \"q\" 'q' ünï 中文 😀";
            case 1 -> "";
            case 2 -> "\\N";
            default -> "plain " + id + " v" + variant;
        };
        v[2] = variant % 2 == 0;
        v[3] = variant % 3 == 0 ? Integer.MIN_VALUE : (int) id * 7;
        v[4] = variant % 11 == 0 ? Float.NaN : variant % 13 == 0 ? Float.POSITIVE_INFINITY : 1.1f * id;
        v[5] = variant % 17 == 0 ? Double.NEGATIVE_INFINITY : 1e300 / (id + 1);
        v[6] = new BigDecimal(id).movePointLeft(4).add(new BigDecimal("1234567890123456"));
        v[7] = new byte[]{(byte) id, 0, (byte) 0xff, '\\', '\t', '\n'};
        v[8] = variant % 19 == 0 ? LocalDate.of(-43, 3, 15) : variant % 23 == 0 ? LocalDate.MAX : LocalDate.of(2000, 1, 1).plusDays(id);
        v[9] = LocalTime.of((int) (id % 24), 0).plusNanos(123_456_000L * (variant % 3));
        v[10] = variant % 29 == 0 ? LocalDateTime.MIN : LocalDateTime.of(1999, 12, 31, 23, 59, 59).plusSeconds(id * 1001);
        v[11] = Instant.parse("2020-01-01T00:00:00Z").plusMillis(id * 123_457L).plusNanos(variant % 2 == 0 ? 1_000 : 0);
        v[12] = variant % 3 == 0 ? "{\"a\": [1, 2, {\"b\": \"x\\ty\\n\"}], \"c\": null}" : "[" + id + "]";
        v[13] = new UUID(id, variant).toString();
        return v;
    }

    static ArusRecord rec(ArusRecord.Op op, Object[] values) {
        return new ArusRecord("public.t", op, values, null, "public.t:" + values[0], ArusRecord.NO_TIME, "0000000000000010",
                ArusRecord.NO_TIME, op == ArusRecord.Op.READ);
    }

    /** The same changes through COPY and row by row leave the same rows, in upsert and in ordered. */
    @Test
    void copyLeavesWhatRowByRowLeaves() throws Exception {
        String password = System.getenv("E2E_DB_PASSWORD");
        assumeTrue(password != null, "needs the test kit's PostgreSQL (testkit/docker-compose.yml) and E2E_DB_PASSWORD");
        String url = "jdbc:postgresql://127.0.0.1:55510/arus";
        Map<String, Object> conn = Map.of("url", url, "username", "arus", "password", password);
        try (Connection c = open(url, password); Statement st = c.createStatement()) {
            for (String t : List.of("copy_a", "copy_b")) {
                st.execute("DROP TABLE IF EXISTS " + t);
                st.execute("CREATE TABLE " + t + " (" + COLS + ")");
            }
            st.execute("INSERT INTO copy_a (id, s) SELECT g, 'old' FROM generate_series(1, 50) g");
            st.execute("INSERT INTO copy_b (id, s) SELECT g, 'old' FROM generate_series(1, 50) g");
        }
        // upsert: one change per row; snapshot rows, then a second checkpoint of updates and deletes
        List<ArusRecord> first = new ArrayList<>(), second = new ArrayList<>();
        for (int i = 1; i <= 1200; i++) first.add(rec(ArusRecord.Op.READ, row(i, i)));
        for (int i = 1; i <= 600; i++)
            second.add(i % 4 == 0 ? rec(ArusRecord.Op.DELETE, new Object[]{(long) i * 2, null, null, null, null, null, null, null,
                    null, null, null, null, null, null}) : rec(ArusRecord.Op.UPDATE, row(i * 2L, i + 1)));
        // ordered: the same rows changed several times in a row, then a delete in between and more upserts
        List<ArusRecord> ordered = new ArrayList<>();
        for (int round = 0; round < 3; round++)
            for (int i = 1; i <= 300; i++) ordered.add(rec(ArusRecord.Op.UPDATE, row(5000 + i, round * 1000 + i)));
        ordered.add(rec(ArusRecord.Op.DELETE, new Object[]{5299L, null, null, null, null, null, null, null, null, null, null, null,
                null, null}));
        for (int i = 1; i <= 250; i++) ordered.add(rec(ArusRecord.Op.UPDATE, row(5000 + i, 7 + i)));
        // a handful: fewer than COPY_MIN go row by row on the same plan
        List<ArusRecord> few = List.of(rec(ArusRecord.Op.UPDATE, row(1, 99)), rec(ArusRecord.Op.UPDATE, row(9999, 98)));

        for (String t : List.of("copy_a", "copy_b")) {
            TablePlan plan = plan(t, t.equals("copy_a"));
            var metrics = new UnregisteredMetricsGroup();
            try (JdbcCommitter committer = new JdbcCommitter(conn, List.of(plan), 500, RecordDecryptor.NONE, null, null, metrics)) {
                committer.apply(new Changes(first));
                committer.apply(new Changes(second));
                committer.apply(new Changes("o-1", ordered));
                committer.apply(new Changes(few));
                if (plan.copy() == null) assertEquals(0, committer.copied.getCount());
                else assertEquals(1200 + 450 + 300 * 3 + 250, committer.copied.getCount(), "upserts that went with COPY");
            }
        }
        try (Connection c = open(url, password); Statement st = c.createStatement()) {
            assertEquals(count(st, "SELECT count(*) FROM copy_b"), count(st, "SELECT count(*) FROM copy_a"));
            assertEquals(0, count(st, "SELECT count(*) FROM ((TABLE copy_a EXCEPT TABLE copy_b) UNION ALL (TABLE copy_b EXCEPT TABLE copy_a)) x"),
                    "COPY and row by row differ");
            assertEquals(0, count(st, "SELECT count(*) FROM copy_a WHERE id = 5299"), "deleted between upserts");
            assertEquals(1, count(st, "SELECT count(*) FROM copy_a WHERE id = 5002 AND u = '" + new UUID(5002, 9) + "'"),
                    "the last change of a row wins");
            assertTrue(count(st, "SELECT count(*) FROM copy_a WHERE dt = 'infinity' OR ts = '-infinity' OR dt < '0001-01-01'") > 0);
            assertEquals(0, count(st, "SELECT count(*) FROM pg_tables WHERE tablename LIKE 'arus_stage%' AND schemaname NOT LIKE 'pg_temp%'"));
        }
    }

    static TablePlan plan(String table, boolean copy) {
        List<String> ph = NAMES.stream().map(n -> n.equals("j") ? "CAST(? AS jsonb)" : n.equals("u") ? "CAST(? AS uuid)" : "?").toList();
        String t = Dialect.POSTGRES.table("public." + table);
        return new TablePlan("public.t", "public." + table, Dialect.POSTGRES.upsert(t, NAMES, ph, List.of("id")),
                "DELETE FROM " + t + " WHERE \"id\" = ?", null, null, TYPES, new int[]{0},
                copy ? PgCopy.plan(0, t, NAMES, ph, TYPES, new int[]{0}, List.of("id")) : null);
    }

    static Connection open(String url, String password) throws Exception {
        Connection c = Dialect.connect(url, "arus", password);
        c.setAutoCommit(true);
        return c;
    }

    static long count(Statement st, String sql) throws Exception {
        try (ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
