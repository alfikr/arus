package dev.arus.spi;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSchemaCompatibility;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;

/**
 * Serializer for {@link ArusRecord} driven by the port {@link Schema}: no reflection, no Kryo.
 *
 * Layout: table index, op, flags (has before / has event time / has committed_at / snapshot / has position),
 * record id, optional longs and position, then the values (a null bitmap followed by each non-null value
 * by its logical type) and the same for {@code before}.
 */
public final class ArusRecordSerializer extends TypeSerializer<ArusRecord> {
    private static final long serialVersionUID = 1L;

    private final Schema schema;

    public ArusRecordSerializer(Schema schema) { this.schema = schema; }

    public Schema schema() { return schema; }

    @Override public boolean isImmutableType() { return true; }
    @Override public TypeSerializer<ArusRecord> duplicate() { return this; }
    @Override public ArusRecord createInstance() { return null; }
    @Override public ArusRecord copy(ArusRecord from) { return from; }
    @Override public ArusRecord copy(ArusRecord from, ArusRecord reuse) { return from; }
    @Override public int getLength() { return -1; }

    @Override
    public void serialize(ArusRecord r, DataOutputView out) throws IOException {
        int t = schema.tableIndex(r.table());
        Schema.Table table = schema.tables().get(t);
        out.writeShort(t);
        out.writeByte(r.op().code);
        int flags = (r.before() != null ? 1 : 0) | (r.eventTime() != ArusRecord.NO_TIME ? 2 : 0)
                | (r.committedAt() != ArusRecord.NO_TIME ? 4 : 0) | (r.snapshot() ? 8 : 0)
                | (r.position() != null ? 16 : 0);
        out.writeByte(flags);
        out.writeUTF(r.recordId());
        if ((flags & 2) != 0) out.writeLong(r.eventTime());
        if ((flags & 4) != 0) out.writeLong(r.committedAt());
        if ((flags & 16) != 0) out.writeUTF(r.position());
        writeRow(table, r.values(), out);
        if (r.before() != null) writeRow(table, r.before(), out);
    }

    @Override
    public ArusRecord deserialize(DataInputView in) throws IOException {
        Schema.Table table = schema.tables().get(in.readShort());
        ArusRecord.Op op = ArusRecord.Op.of((char) in.readByte());
        int flags = in.readByte();
        String id = in.readUTF();
        long et = (flags & 2) != 0 ? in.readLong() : ArusRecord.NO_TIME;
        long ct = (flags & 4) != 0 ? in.readLong() : ArusRecord.NO_TIME;
        String pos = (flags & 16) != 0 ? in.readUTF() : null;
        Object[] values = readRow(table, in);
        Object[] before = (flags & 1) != 0 ? readRow(table, in) : null;
        return new ArusRecord(table.name(), op, values, before, id, et, pos, ct, (flags & 8) != 0);
    }

    @Override public ArusRecord deserialize(ArusRecord reuse, DataInputView in) throws IOException { return deserialize(in); }

    @Override
    public void copy(DataInputView in, DataOutputView out) throws IOException { serialize(deserialize(in), out); }

    private static void writeRow(Schema.Table table, Object[] row, DataOutputView out) throws IOException {
        int n = table.fields().size();
        if (row.length != n)
            throw new IOException("table " + table.name() + " has " + n + " fields, record has " + row.length);
        byte[] nulls = new byte[(n + 7) >>> 3];
        for (int i = 0; i < n; i++) if (row[i] == null) nulls[i >>> 3] |= (byte) (1 << (i & 7));
        out.write(nulls);
        for (int i = 0; i < n; i++) if (row[i] != null) writeValue(table.fields().get(i), row[i], out);
    }

    private static Object[] readRow(Schema.Table table, DataInputView in) throws IOException {
        int n = table.fields().size();
        byte[] nulls = new byte[(n + 7) >>> 3];
        in.readFully(nulls);
        Object[] row = new Object[n];
        for (int i = 0; i < n; i++)
            if ((nulls[i >>> 3] & (1 << (i & 7))) == 0) row[i] = readValue(table.fields().get(i).type(), in);
        return row;
    }

    private static void writeValue(Schema.Field f, Object v, DataOutputView out) throws IOException {
        try {
            switch (f.type().kind()) {
                case BOOLEAN -> out.writeBoolean((Boolean) v);
                case INT -> out.writeInt((Integer) v);
                case BIGINT -> out.writeLong((Long) v);
                case FLOAT -> out.writeFloat((Float) v);
                case DOUBLE -> out.writeDouble((Double) v);
                case DECIMAL -> {
                    BigDecimal d = (BigDecimal) v;
                    byte[] b = d.unscaledValue().toByteArray();
                    out.writeInt(d.scale());
                    out.writeInt(b.length);
                    out.write(b);
                }
                case STRING, JSON -> writeString((String) v, out);
                case BYTES -> {
                    byte[] b = (byte[]) v;
                    out.writeInt(b.length);
                    out.write(b);
                }
                case DATE -> out.writeLong(((LocalDate) v).toEpochDay());
                case TIME -> out.writeLong(((LocalTime) v).toNanoOfDay());
                case TIMESTAMP -> {
                    LocalDateTime t = (LocalDateTime) v;
                    out.writeLong(t.toLocalDate().toEpochDay());
                    out.writeLong(t.toLocalTime().toNanoOfDay());
                }
                case TIMESTAMP_LTZ -> {
                    Instant t = (Instant) v;
                    out.writeLong(t.getEpochSecond());
                    out.writeInt(t.getNano());
                }
            }
        } catch (ClassCastException e) {
            throw new IOException("field " + f.name() + " is " + f.type() + " but the record holds "
                    + v.getClass().getSimpleName(), e);
        }
    }

    private static Object readValue(LogicalType type, DataInputView in) throws IOException {
        return switch (type.kind()) {
            case BOOLEAN -> in.readBoolean();
            case INT -> in.readInt();
            case BIGINT -> in.readLong();
            case FLOAT -> in.readFloat();
            case DOUBLE -> in.readDouble();
            case DECIMAL -> {
                int scale = in.readInt();
                byte[] b = new byte[in.readInt()];
                in.readFully(b);
                yield new BigDecimal(new BigInteger(b), scale);
            }
            case STRING, JSON -> readString(in);
            case BYTES -> {
                byte[] b = new byte[in.readInt()];
                in.readFully(b);
                yield b;
            }
            case DATE -> LocalDate.ofEpochDay(in.readLong());
            case TIME -> LocalTime.ofNanoOfDay(in.readLong());
            case TIMESTAMP -> LocalDateTime.of(LocalDate.ofEpochDay(in.readLong()), LocalTime.ofNanoOfDay(in.readLong()));
            case TIMESTAMP_LTZ -> Instant.ofEpochSecond(in.readLong(), in.readInt());
        };
    }

    /** writeUTF caps at 64 KiB; text columns do not. */
    private static void writeString(String s, DataOutputView out) throws IOException {
        byte[] b = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    private static String readString(DataInputView in) throws IOException {
        byte[] b = new byte[in.readInt()];
        in.readFully(b);
        return new String(b, java.nio.charset.StandardCharsets.UTF_8);
    }

    @Override public boolean equals(Object o) { return o instanceof ArusRecordSerializer s && s.schema.equals(schema); }
    @Override public int hashCode() { return schema.hashCode(); }

    @Override public TypeSerializerSnapshot<ArusRecord> snapshotConfiguration() { return new Snapshot(schema); }

    /** Restores the serializer from the schema it was written with; any schema change is incompatible for now. */
    public static final class Snapshot implements TypeSerializerSnapshot<ArusRecord> {
        private Schema schema;

        public Snapshot() {}

        Snapshot(Schema schema) { this.schema = schema; }

        @Override public int getCurrentVersion() { return 1; }

        @Override public void writeSnapshot(DataOutputView out) throws IOException { SchemaIO.write(schema, out); }

        @Override
        public void readSnapshot(int version, DataInputView in, ClassLoader cl) throws IOException {
            schema = SchemaIO.read(in);
        }

        @Override public TypeSerializer<ArusRecord> restoreSerializer() { return new ArusRecordSerializer(schema); }

        @Override
        public TypeSerializerSchemaCompatibility<ArusRecord> resolveSchemaCompatibility(
                TypeSerializerSnapshot<ArusRecord> oldSnapshot) {
            if (!(oldSnapshot instanceof Snapshot old)) return TypeSerializerSchemaCompatibility.incompatible();
            return old.schema.equals(schema)
                    ? TypeSerializerSchemaCompatibility.compatibleAsIs()
                    : TypeSerializerSchemaCompatibility.incompatible();
        }
    }

    @Override public String toString() { return "ArusRecordSerializer" + Arrays.toString(schema.tables().stream().map(Schema.Table::name).toArray()); }
}
