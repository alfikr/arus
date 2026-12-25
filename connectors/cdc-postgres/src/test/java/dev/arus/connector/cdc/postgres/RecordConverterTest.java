package dev.arus.connector.cdc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import dev.arus.connector.cdc.common.ColumnTypes;
import dev.arus.connector.cdc.common.RecordConverter;
import dev.arus.spi.ArusRecord;
import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import dev.arus.spi.PipelineStop;
import dev.arus.spi.Schema;
import dev.arus.spi.SchemaChange;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.function.Consumer;
import org.apache.flink.util.Collector;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

/** Schema changes as they reach the converter: each Debezium event carries the table schema it was written with. */
class RecordConverterTest {
    static final Schema PORT = Schema.builder().table("public.t")
            .field("id", LogicalType.of(Kind.BIGINT), false)
            .field("name", LogicalType.string(20), true)
            .primaryKey("id").build();
    static final long BUILD_LSN = 1_000;

    static org.apache.kafka.connect.data.Schema row(Consumer<SchemaBuilder> extra, boolean withName, int nameLength) {
        SchemaBuilder b = SchemaBuilder.struct().name("t.Value").field("id", org.apache.kafka.connect.data.Schema.INT64_SCHEMA);
        if (withName) b.field("name", SchemaBuilder.string().optional()
                .parameter(ColumnTypes.LENGTH, String.valueOf(nameLength)).build());
        extra.accept(b);
        return b.optional().build();
    }

    static SourceRecord event(org.apache.kafka.connect.data.Schema rowSchema, String op, long lsn, Consumer<Struct> values) {
        org.apache.kafka.connect.data.Schema source = SchemaBuilder.struct().field("schema", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                .field("table", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                .field("lsn", org.apache.kafka.connect.data.Schema.OPTIONAL_INT64_SCHEMA)
                .field("ts_ms", org.apache.kafka.connect.data.Schema.OPTIONAL_INT64_SCHEMA).build();
        org.apache.kafka.connect.data.Schema env = SchemaBuilder.struct().field("op", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                .field("source", source).field("before", rowSchema).field("after", rowSchema).build();
        Struct r = new Struct(rowSchema).put("id",
                rowSchema.field("id").schema().type() == org.apache.kafka.connect.data.Schema.Type.INT64 ? (Object) 7L : "7");
        values.accept(r);
        Struct v = new Struct(env).put("op", op)
                .put("source", new Struct(source).put("schema", "public").put("table", "t").put("lsn", lsn).put("ts_ms", 1L))
                .put(op.equals("d") ? "before" : "after", r);
        return new SourceRecord(null, null, "t", null, null, env, v);
    }

    static List<ArusRecord> convert(SchemaChange policy, SourceRecord e) throws Exception {
        RecordConverter c = new RecordConverter(PORT, EnumSet.allOf(ArusRecord.Op.class), "test", policy,
                new PostgresCdcPlugin.LsnPositions(), PostgresCdcPlugin.LsnPositions.format(BUILD_LSN));
        List<ArusRecord> out = new ArrayList<>();
        c.deserialize(e, new Collector<>() {
            @Override public void collect(ArusRecord r) { out.add(r); }
            @Override public void close() {}
        });
        return out;
    }

    static PipelineStop stop(SchemaChange policy, SourceRecord e) {
        return assertThrows(PipelineStop.class, () -> convert(policy, e));
    }

    @Test
    void unchangedSchemaPasses() throws Exception {
        var out = convert(SchemaChange.FAIL, event(row(b -> {}, true, 20), "c", 2_000, r -> r.put("name", "a")));
        assertEquals("a", out.get(0).values()[1]);
    }

    @Test
    void newColumnFollowsThePolicy() throws Exception {
        var rs = row(b -> b.field("note", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA), true, 20);
        var e = event(rs, "u", 2_000, r -> r.put("name", "a").put("note", "secret note"));
        PipelineStop fail = stop(SchemaChange.FAIL, e);
        assertEquals(PipelineStop.Status.SCHEMA_CHANGED, fail.status());
        assertTrue(fail.getMessage().contains("note") && !fail.getMessage().contains("secret"), fail.getMessage());

        var ignored = convert(SchemaChange.IGNORE, e);
        assertEquals(2, ignored.get(0).values().length);

        PipelineStop evolve = stop(SchemaChange.EVOLVE, e);
        assertEquals(PipelineStop.Status.SCHEMA_EVOLVED, evolve.status());
        assertEquals("public.t", evolve.table());
        assertEquals(List.of(new Schema.Field("note", LogicalType.of(Kind.STRING), true)), evolve.added());

        var notNull = event(row(b -> b.field("rank", org.apache.kafka.connect.data.Schema.INT32_SCHEMA), true, 20), "c", 2_000,
                r -> r.put("rank", 1));
        assertEquals(PipelineStop.Status.SCHEMA_CHANGED, stop(SchemaChange.EVOLVE, notNull).status());
    }

    @Test
    void missingColumnIsADropUnlessTheEventPredatesTheBuild() throws Exception {
        var rs = row(b -> {}, false, 0);
        assertEquals(PipelineStop.Status.SCHEMA_CHANGED, stop(SchemaChange.IGNORE, event(rs, "c", 2_000, r -> {})).status());
        assertEquals(PipelineStop.Status.SCHEMA_CHANGED, stop(SchemaChange.EVOLVE, event(rs, "r", 0, r -> {})).status());
        // replay after restore: written before the column was added and before the job was built
        var old = convert(SchemaChange.FAIL, event(rs, "u", 500, r -> {}));
        assertNull(old.get(0).values()[1]);
        // and a column dropped since then is simply not read
        var dropped = convert(SchemaChange.FAIL, event(row(b -> b.field("gone", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA),
                true, 20), "u", 500, r -> r.put("gone", "x")));
        assertEquals(2, dropped.get(0).values().length);
    }

    @Test
    void typesThatNoLongerFitStop() throws Exception {
        // varchar(20) → varchar(50): values can be longer than the port and the target allow
        PipelineStop s = stop(SchemaChange.EVOLVE, event(row(b -> {}, true, 50), "c", 2_000, r -> r.put("name", "a")));
        assertTrue(s.getMessage().contains("[name]") && s.getMessage().contains("changed type"), s.getMessage());
        // narrower is fine: varchar(10) events replayed into a varchar(20) port
        assertEquals(1, convert(SchemaChange.FAIL, event(row(b -> {}, true, 10), "c", 2_000, r -> r.put("name", "a"))).size());
        // bigint → int would be fine, int → bigint not: here the port is bigint and the event says text
        var retyped = SchemaBuilder.struct().field("id", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
                .field("name", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA).optional().build();
        assertEquals(PipelineStop.Status.SCHEMA_CHANGED, stop(SchemaChange.FAIL, event(retyped, "c", 2_000, r -> {})).status());
    }

    @Test
    void temporalPrecisionClasses() {
        var micros = SchemaBuilder.int64().name("io.debezium.time.MicroTimestamp").build();
        var millis = SchemaBuilder.int64().name("io.debezium.time.Timestamp").build();
        assertTrue(ColumnTypes.fits(millis, LogicalType.temporal(Kind.TIMESTAMP, 0)));
        assertTrue(ColumnTypes.fits(micros, LogicalType.temporal(Kind.TIMESTAMP, 6)));
        assertFalse(ColumnTypes.fits(micros, LogicalType.temporal(Kind.TIMESTAMP, 3)));
        var dec = SchemaBuilder.bytes().name("org.apache.kafka.connect.data.Decimal").parameter("scale", "2")
                .parameter("connect.decimal.precision", "14").build();
        assertTrue(ColumnTypes.fits(dec, LogicalType.decimal(14, 2)));
        assertFalse(ColumnTypes.fits(dec, LogicalType.decimal(12, 2)));
    }
}
