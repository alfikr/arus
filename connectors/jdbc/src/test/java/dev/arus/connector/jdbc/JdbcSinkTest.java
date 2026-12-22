package dev.arus.connector.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.Schema;
import java.io.IOException;
import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.Test;

class JdbcSinkTest {
    static Schema schema(boolean withNote) {
        Schema.Builder b = Schema.builder().table("public.t")
                .field("id", LogicalType.of(Kind.BIGINT), false)
                .field("name", LogicalType.string(20), true);
        if (withNote) b.field("note", LogicalType.of(Kind.STRING), true);
        return b.primaryKey("id").build();
    }

    static ArusRecord rec(Object... values) {
        return new ArusRecord("public.t", ArusRecord.Op.UPDATE, values, null, "public.t:" + values[0], ArusRecord.NO_TIME,
                "0000000000000010", 5L, false);
    }

    @Test
    void committableWrittenBeforeAColumnWasAddedIsReadWithIt() throws IOException {
        byte[] old = new Changes.Serializer(schema(false)).serialize(new Changes(List.of(rec(1L, "a"))));
        Changes c = new Changes.Serializer(schema(true)).deserialize(3, old);
        assertArrayEquals(new Object[]{1L, "a", null}, c.records().get(0).values());
        assertEquals(5L, c.records().get(0).committedAt());

        // and a column the pipeline no longer writes is left out
        byte[] wide = new Changes.Serializer(schema(true)).serialize(new Changes(List.of(rec(2L, "b", "n"))));
        assertArrayEquals(new Object[]{2L, "b"}, new Changes.Serializer(schema(false)).deserialize(3, wide).records().get(0).values());

        Schema retyped = Schema.builder().table("public.t").field("id", LogicalType.of(Kind.BIGINT), false)
                .field("name", LogicalType.of(Kind.INT), true).primaryKey("id").build();
        assertThrows(IOException.class, () -> new Changes.Serializer(retyped).deserialize(3, old));
    }

    @Test
    void orderedWriterKeepsEveryChangeInOrderWithAnId() throws Exception {
        TablePlan plan = new TablePlan("public.t", "public.t", "u", "d", null,
                new LogicalType[]{LogicalType.of(Kind.BIGINT), LogicalType.string(20)}, new int[]{0});
        JdbcWriter ordered = new JdbcWriter(List.of(plan), true), upsert = new JdbcWriter(List.of(plan), false);
        for (JdbcWriter w : List.of(ordered, upsert)) {
            w.write(rec(1L, "tmp"), null);
            w.write(rec(2L, "x"), null);
            w.write(rec(1L, "y"), null);
        }
        Changes o = ordered.prepareCommit().iterator().next(), u = upsert.prepareCommit().iterator().next();
        assertEquals(List.of("tmp", "x", "y"), o.records().stream().map(r -> r.value(1)).toList());
        assertNotNull(o.id());
        assertEquals(List.of("y", "x"), u.records().stream().map(r -> r.value(1)).toList());
        assertNull(u.id());
        assertTrue(ordered.prepareCommit().isEmpty());

        // the id survives the checkpoint; a version 2 committable has none
        Changes.Serializer ser = new Changes.Serializer(schema(false));
        assertEquals(o.id(), ser.deserialize(3, ser.serialize(o)).id());
        assertNull(ser.deserialize(3, ser.serialize(u)).id());
    }

    @Test
    void truncateDropsTheTablesPendingRowsAndPrecedesTheRest() throws Exception {
        TablePlan plan = new TablePlan("public.t", "public.t", "u", "d", null, "DELETE FROM t",
                new LogicalType[]{LogicalType.of(Kind.BIGINT), LogicalType.string(20)}, new int[]{0});
        ArusRecord truncate = new ArusRecord("public.t", ArusRecord.Op.TRUNCATE, new Object[2], null, "public.t",
                ArusRecord.NO_TIME, "0000000000000011", 6L, false);
        JdbcWriter w = new JdbcWriter(List.of(plan), false, "delete");
        w.write(rec(1L, "a"), null);
        w.write(rec(2L, "b"), null);
        w.write(truncate, null);
        w.write(rec(2L, "c"), null);
        List<ArusRecord> out = w.prepareCommit().iterator().next().records();
        assertEquals(List.of(ArusRecord.Op.TRUNCATE, ArusRecord.Op.UPDATE), out.stream().map(ArusRecord::op).toList());
        assertEquals("c", out.get(1).value(1));

        JdbcWriter ignore = new JdbcWriter(List.of(plan), false, "ignore");
        ignore.write(truncate, null);
        assertTrue(ignore.prepareCommit().isEmpty());
        JdbcWriter fail = new JdbcWriter(List.of(plan), true, "fail");
        dev.arus.spi.PipelineStop stop = assertThrows(dev.arus.spi.PipelineStop.class, () -> fail.write(truncate, null));
        assertEquals(dev.arus.spi.PipelineStop.Status.TRUNCATED, stop.status());
    }

    @Test
    void errorsNameTheReasonButNotTheValues() {
        SQLException pg = new SQLException("null value in column \"name\" violates not-null constraint. "
                + "Detail: Failing row contains (1, 4111111111111111).", "23502");
        String d = SqlErrors.describe(new BatchUpdateException("batch failed", "23502", new int[0], pg));
        assertTrue(d.contains("23502") && d.contains("not_null_violation"), d);
        assertFalse(d.contains("4111"), d);

        SQLException mysql = new SQLException("Duplicate entry 'alice@example.com' for key 'PRIMARY'", "23000", 1062);
        assertEquals("unique_violation", SqlErrors.reason(mysql));
        assertFalse(SqlErrors.describe(mysql).contains("alice"));

        SQLException conn = new SQLException("Connection refused", "08001");
        assertTrue(SqlErrors.describe(conn).contains("Connection refused"));
    }

    @Test
    void columnTypesForEvolve() {
        assertEquals("varchar(20)", Dialect.POSTGRES.ddlType(LogicalType.string(20)));
        assertEquals("text", Dialect.POSTGRES.ddlType(LogicalType.of(Kind.STRING)));
        assertEquals("longtext", Dialect.MYSQL.ddlType(LogicalType.of(Kind.STRING)));
        assertEquals("numeric(12, 2)", Dialect.POSTGRES.ddlType(LogicalType.decimal(12, 2)));
        assertNull(Dialect.MYSQL.ddlType(LogicalType.temporal(Kind.TIMESTAMP, 9)));
        // every column type it creates reads back as a type the values fit
        for (LogicalType t : List.of(LogicalType.string(20), LogicalType.of(Kind.STRING), LogicalType.decimal(12, 2),
                LogicalType.temporal(Kind.TIMESTAMP_LTZ, 6), LogicalType.of(Kind.BIGINT), LogicalType.of(Kind.JSON))) {
            String ddl = Dialect.POSTGRES.ddlType(t);
            String base = ddl.replaceAll("\\(.*", "");
            Integer p = ddl.contains("(") ? Integer.valueOf(ddl.replaceAll(".*\\((\\d+).*", "$1")) : null;
            Integer s = ddl.contains(",") ? Integer.valueOf(ddl.replaceAll(".*, (\\d+)\\).*", "$1")) : null;
            String udt = switch (base) {
                case "varchar" -> "varchar"; case "text" -> "text"; case "numeric" -> "numeric";
                case "timestamptz" -> "timestamptz"; case "bigint" -> "int8"; case "jsonb" -> "jsonb"; default -> base;
            };
            LogicalType back = Dialect.POSTGRES.map(udt, p, s, base.startsWith("timestamp") ? p : null, ddl,
                    base.equals("varchar") ? p : null);
            assertNotNull(back, ddl);
            assertTrue(t.fitsInto(back), t + " → " + ddl + " → " + back);
        }
    }
}
