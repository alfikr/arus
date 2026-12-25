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
import java.util.Set;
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

    /** Keeps what would go to the spill table. */
    static final class MemorySpill implements SpillWriter {
        final java.util.Map<String, List<ArusRecord>> batches = new java.util.LinkedHashMap<>();

        @Override
        public Spill.Batch spill(List<ArusRecord> changes) {
            String id = "b" + batches.size();
            batches.put(id, List.copyOf(changes));
            return new Spill.Batch(id, changes.size());
        }
    }

    static TablePlan plan() {
        return new TablePlan("public.t", "public.t", "u", "d", null,
                new LogicalType[]{LogicalType.of(Kind.BIGINT), LogicalType.string(20)}, new int[]{0});
    }

    @Test
    void aFullBufferIsSpilledAndTheCommittableNamesItsBatchesInOrder() throws Exception {
        MemorySpill spill = new MemorySpill();
        org.apache.flink.metrics.SimpleCounter spilled = new org.apache.flink.metrics.SimpleCounter();
        JdbcWriter w = new JdbcWriter(List.of(plan()), false, "fail", 3, spill, spilled);
        w.write(rec(1L, "a"), null);
        w.write(rec(2L, "b"), null);
        w.write(rec(1L, "a2"), null);      // same row: still two in the buffer
        assertEquals(2, w.buffered());
        w.write(rec(3L, "c"), null);       // three: spilled
        assertEquals(0, w.buffered());
        w.write(rec(1L, "a3"), null);      // a later change of a spilled row
        for (long id = 4; id <= 6; id++) w.write(rec(id, "x"), null);
        w.write(rec(7L, "y"), null);
        Changes c = w.prepareCommit().iterator().next();
        assertEquals(List.of(new Spill.Batch("b0", 3), new Spill.Batch("b1", 3)), c.spilled());
        assertEquals(List.of("a2", "b", "c"), spill.batches.get("b0").stream().map(r -> r.value(1)).toList());
        assertEquals(List.of("a3", "x", "x"), spill.batches.get("b1").stream().map(r -> r.value(1)).toList());
        assertEquals(List.of("x", "y"), c.records().stream().map(r -> r.value(1)).toList());
        assertEquals(8, c.size());
        assertEquals(6, spilled.getCount());
        assertTrue(w.prepareCommit().isEmpty(), "the batches belong to one committable");

        // ordered: every change, spilled in arrival order
        MemorySpill os = new MemorySpill();
        JdbcWriter o = new JdbcWriter(List.of(plan()), true, "fail", 2, os, new org.apache.flink.metrics.SimpleCounter());
        o.write(rec(1L, "a"), null);
        o.write(rec(1L, "b"), null);
        o.write(rec(1L, "c"), null);
        Changes oc = o.prepareCommit().iterator().next();
        assertNotNull(oc.id());
        assertEquals(List.of("a", "b"), os.batches.get("b0").stream().map(r -> r.value(1)).toList());
        assertEquals(List.of("c"), oc.records().stream().map(r -> r.value(1)).toList());

        // a batch only: still a committable
        JdbcWriter only = new JdbcWriter(List.of(plan()), false, "fail", 1, new MemorySpill(), new org.apache.flink.metrics.SimpleCounter());
        only.write(rec(1L, "a"), null);
        assertEquals(1, only.prepareCommit().iterator().next().spilled().size());
    }

    @Test
    void spilledBatchesSurviveTheCheckpointAndAreReadInTheCurrentSchema() throws IOException {
        Changes.Serializer old = new Changes.Serializer(schema(false)), now = new Changes.Serializer(schema(true));
        Changes c = new Changes(null, List.of(rec(1L, "a")), List.of(new Spill.Batch("b0", 4), new Spill.Batch("b1", 2)), null);
        Changes same = old.deserialize(4, old.serialize(c));
        assertEquals(c.spilled(), same.spilled());
        assertNull(same.written());
        byte[] row = old.write(rec(9L, "z"));
        assertArrayEquals(new Object[]{9L, "z"}, old.read(row, same.written()).values());

        // a column added since: the committable carries the schema its batches were written with
        Changes evolved = now.deserialize(4, old.serialize(c));
        assertEquals(schema(false), evolved.written());
        assertArrayEquals(new Object[]{9L, "z", null}, now.read(row, evolved.written()).values());

        // version 3 had no batches: the same bytes without the count at the end
        byte[] v4 = old.serialize(new Changes(List.of(rec(1L, "a"))));
        Changes v3 = old.deserialize(3, java.util.Arrays.copyOf(v4, v4.length - 4));
        assertTrue(v3.spilled().isEmpty());
        assertEquals("a", v3.records().get(0).value(1));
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

    @Test
    void sqlServerDialect() {
        Dialect d = Dialect.SQLSERVER;
        assertEquals(d, Dialect.of("jdbc:sqlserver://h:1433;databaseName=x"));
        assertEquals("[a]]b]", d.quote("a]b"));
        assertEquals("MERGE INTO [dbo].[t] WITH (HOLDLOCK) AS t USING (VALUES (?, ?)) AS s ([id], [name]) ON t.[id] = s.[id] "
                        + "WHEN MATCHED THEN UPDATE SET t.[name] = s.[name] WHEN NOT MATCHED THEN INSERT ([id], [name]) "
                        + "VALUES (s.[id], s.[name]);",
                d.upsert(d.table("dbo.t"), List.of("id", "name"), List.of("?", "?"), List.of("id")));
        // only key columns: nothing to update
        assertFalse(d.upsert("[t]", List.of("id"), List.of("?"), List.of("id")).contains("WHEN MATCHED"));
        assertEquals("IF OBJECT_ID(N'[arus_commits]', N'U') IS NULL CREATE TABLE [arus_commits] (x int)",
                d.createIfAbsent("arus_commits", "x int"));
        assertTrue(Spill.of(d, "arus_spill").select().endsWith("ORDER BY [seq] OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY"));
        assertEquals("ALTER TABLE [t] ADD [c] int", d.addColumn("[t]", "[c]", "int"));

        // lengths count what is certain: nvarchar(n) holds n UTF-16 units, varchar only with a UTF-8 collation
        assertEquals(LogicalType.string(10), d.map("nvarchar", null, null, null, "sql_latin1_general_cp1_ci_as", 20));
        assertEquals(LogicalType.of(Kind.STRING), d.map("nvarchar", null, null, null, "", -1));
        assertNull(d.map("varchar", null, null, null, "sql_latin1_general_cp1_ci_as", 40));
        assertEquals(LogicalType.string(10), d.map("varchar", null, null, null, "latin1_general_100_ci_as_sc_utf8", 40));
        assertEquals(LogicalType.temporal(Kind.TIMESTAMP, 2), d.map("datetime", null, null, 3, "", null));
        assertEquals(LogicalType.of(Kind.FLOAT), d.map("float", 24, null, null, "", null));
        assertEquals(LogicalType.of(Kind.DOUBLE), d.map("float", 53, null, null, "", null));
        assertEquals(LogicalType.decimal(19, 4), d.map("money", 19, 4, null, "", null));

        for (LogicalType t : List.of(LogicalType.string(20), LogicalType.string(3000), LogicalType.of(Kind.STRING),
                LogicalType.decimal(12, 2), LogicalType.temporal(Kind.TIMESTAMP_LTZ, 6), LogicalType.temporal(Kind.TIME, 3),
                LogicalType.temporal(Kind.TIMESTAMP, 7), LogicalType.of(Kind.BIGINT), LogicalType.of(Kind.JSON),
                LogicalType.of(Kind.BOOLEAN), LogicalType.of(Kind.BYTES), LogicalType.of(Kind.DOUBLE))) {
            String ddl = d.ddlType(t);
            String base = ddl.replaceAll("\\(.*", "");
            boolean max = ddl.contains("(max)");
            Integer p = ddl.contains("(") && !max ? Integer.valueOf(ddl.replaceAll(".*\\((\\d+).*", "$1")) : null;
            Integer sc = ddl.contains(",") ? Integer.valueOf(ddl.replaceAll(".*, (\\d+)\\).*", "$1")) : null;
            boolean temporal = Set.of("time", "datetime2", "datetimeoffset").contains(base);
            LogicalType back = d.map(base, temporal ? null : base.equals("float") ? Integer.valueOf(53) : p, sc, temporal ? p : null, "",
                    base.equals("nvarchar") ? (max ? -1 : p) : null);
            assertNotNull(back, ddl);
            assertTrue(t.fitsInto(back), t + " → " + ddl + " → " + back);
        }
        assertNull(d.ddlType(LogicalType.temporal(Kind.TIMESTAMP, 9)));
        assertEquals("jdbc:sqlserver://h;user=a;password=***", Dialect.masked("jdbc:sqlserver://h;user=a;password=s3cret"));
    }
}
