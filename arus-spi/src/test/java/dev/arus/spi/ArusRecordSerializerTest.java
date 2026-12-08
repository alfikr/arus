package dev.arus.spi;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import org.apache.flink.api.common.typeutils.TypeSerializerSchemaCompatibility;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.Test;

class ArusRecordSerializerTest {
    static final Schema SCHEMA = Schema.builder()
            .table("public.orders")
            .field("id", LogicalType.of(LogicalType.Kind.BIGINT), false)
            .field("amount", LogicalType.decimal(12, 2), true)
            .field("note", LogicalType.of(LogicalType.Kind.STRING), true)
            .field("paid", LogicalType.of(LogicalType.Kind.BOOLEAN), true)
            .field("day", LogicalType.of(LogicalType.Kind.DATE), true)
            .field("at", LogicalType.of(LogicalType.Kind.TIME), true)
            .field("created", LogicalType.of(LogicalType.Kind.TIMESTAMP), true)
            .field("updated", LogicalType.of(LogicalType.Kind.TIMESTAMP_LTZ), true)
            .field("blob", LogicalType.of(LogicalType.Kind.BYTES), true)
            .field("ratio", LogicalType.of(LogicalType.Kind.DOUBLE), true)
            .primaryKey("id")
            .table("public.items")
            .field("order_id", LogicalType.of(LogicalType.Kind.BIGINT), false)
            .field("qty", LogicalType.of(LogicalType.Kind.INT), false)
            .build();

    static ArusRecord roundTrip(ArusRecordSerializer s, ArusRecord r) throws Exception {
        DataOutputSerializer out = new DataOutputSerializer(64);
        s.serialize(r, out);
        return s.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
    }

    @Test
    void roundTripsEveryType() throws Exception {
        ArusRecordSerializer s = new ArusRecordSerializer(SCHEMA);
        Object[] row = {7L, new BigDecimal("1234567890.25"), "é ✓ " + "x".repeat(70_000), true, LocalDate.of(2026, 12, 8),
                LocalTime.of(10, 11, 12, 123_456_000), LocalDateTime.of(2026, 1, 2, 3, 4, 5, 6000),
                Instant.parse("2026-12-08T01:02:03.456789Z"), new byte[] {1, 2, 3}, 0.5};
        Object[] before = {7L, null, null, null, null, null, null, null, null, null};
        ArusRecord r = new ArusRecord("public.orders", ArusRecord.Op.UPDATE, row, before, "rid-1", 99L, "0/16B3748", 1234L, false);
        assertEquals(r, roundTrip(s, r));
        ArusRecord m = new ArusRecord("public.items", ArusRecord.Op.READ, new Object[] {7L, 3}, null, "rid-2",
                ArusRecord.NO_TIME, null, ArusRecord.NO_TIME, true);
        assertEquals(m, roundTrip(s, m));
    }

    @Test
    void wrongJavaTypeNamesTheField() {
        ArusRecordSerializer s = new ArusRecordSerializer(SCHEMA);
        ArusRecord r = new ArusRecord("public.items", ArusRecord.Op.CREATE, new Object[] {7L, "3"}, null, "x",
                ArusRecord.NO_TIME, null, ArusRecord.NO_TIME, false);
        Exception e = assertThrows(Exception.class, () -> roundTrip(s, r));
        assertTrue(e.getMessage().contains("qty"), e.getMessage());
    }

    @Test
    void snapshotRestoresAndDetectsSchemaChange() throws Exception {
        ArusRecordSerializer s = new ArusRecordSerializer(SCHEMA);
        DataOutputSerializer out = new DataOutputSerializer(64);
        TypeSerializerSnapshot.writeVersionedSnapshot(out, s.snapshotConfiguration());
        TypeSerializerSnapshot<ArusRecord> read = TypeSerializerSnapshot.readVersionedSnapshot(
                new DataInputDeserializer(out.getCopyOfBuffer()), getClass().getClassLoader());
        assertEquals(s, read.restoreSerializer());
        assertTrue(s.snapshotConfiguration().resolveSchemaCompatibility(read).isCompatibleAsIs());
        Schema other = Schema.builder().table("public.items")
                .field("order_id", LogicalType.of(LogicalType.Kind.BIGINT), false).build();
        TypeSerializerSchemaCompatibility<ArusRecord> c =
                new ArusRecordSerializer(other).snapshotConfiguration().resolveSchemaCompatibility(read);
        assertTrue(c.isIncompatible());
    }

    @Test
    void lossyTypeMappingsAreRefused() {
        assertTrue(LogicalType.decimal(10, 2).fitsInto(LogicalType.decimal(12, 2)));
        assertFalse(LogicalType.decimal(12, 2).fitsInto(LogicalType.decimal(12, 1)));
        assertFalse(LogicalType.decimal(38, 10).fitsInto(LogicalType.of(LogicalType.Kind.DOUBLE)));
        assertTrue(LogicalType.of(LogicalType.Kind.INT).fitsInto(LogicalType.of(LogicalType.Kind.BIGINT)));
        assertFalse(LogicalType.of(LogicalType.Kind.TIMESTAMP_LTZ).fitsInto(LogicalType.of(LogicalType.Kind.TIMESTAMP)));
    }
}
