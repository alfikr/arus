package dev.arus.spi;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Binary form of a {@link Schema}, stored in serializer snapshots and in sink committables, so a restore can check
 * compatibility and read records written with an earlier schema.
 */
public final class SchemaIO {
    private SchemaIO() {}

    public static void write(Schema s, DataOutput out) throws IOException {
        out.writeInt(s.tables().size());
        for (Schema.Table t : s.tables()) {
            out.writeUTF(t.name());
            out.writeInt(t.fields().size());
            for (Schema.Field f : t.fields()) {
                out.writeUTF(f.name());
                out.writeUTF(f.type().kind().name());
                out.writeInt(f.type().precision());
                out.writeInt(f.type().scale());
                out.writeBoolean(f.nullable());
                Protection pr = f.protection();
                out.writeByte(pr == null ? -1 : pr.mode().ordinal());
                if (pr != null) writeType(pr.plainType(), out);
            }
            out.writeInt(t.primaryKey().size());
            for (String k : t.primaryKey()) out.writeUTF(k);
        }
    }

    public static Schema read(DataInput in) throws IOException {
        int nt = in.readInt();
        List<Schema.Table> tables = new ArrayList<>(nt);
        for (int i = 0; i < nt; i++) {
            String name = in.readUTF();
            int nf = in.readInt();
            List<Schema.Field> fields = new ArrayList<>(nf);
            for (int j = 0; j < nf; j++) {
                String fname = in.readUTF();
                LogicalType.Kind kind = LogicalType.Kind.valueOf(in.readUTF());
                int p = in.readInt(), sc = in.readInt();
                boolean nullable = in.readBoolean();
                LogicalType type = type(kind, p, sc);
                int mode = in.readByte();
                Protection pr = mode < 0 ? null : new Protection(Protection.Mode.values()[mode], readType(in));
                fields.add(new Schema.Field(fname, type, nullable, pr));
            }
            int nk = in.readInt();
            List<String> pk = new ArrayList<>(nk);
            for (int j = 0; j < nk; j++) pk.add(in.readUTF());
            tables.add(new Schema.Table(name, fields, pk));
        }
        return new Schema(tables);
    }

    private static void writeType(LogicalType t, DataOutput out) throws IOException {
        out.writeUTF(t.kind().name());
        out.writeInt(t.precision());
        out.writeInt(t.scale());
    }

    private static LogicalType readType(DataInput in) throws IOException {
        LogicalType.Kind kind = LogicalType.Kind.valueOf(in.readUTF());
        return type(kind, in.readInt(), in.readInt());
    }

    private static LogicalType type(LogicalType.Kind kind, int p, int sc) {
        return switch (kind) {
            case DECIMAL -> LogicalType.decimal(p, sc);
            case TIME, TIMESTAMP, TIMESTAMP_LTZ -> LogicalType.temporal(kind, p);
            case STRING -> LogicalType.string(p);
            default -> LogicalType.of(kind);
        };
    }
}
