package dev.arus.spi;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Binary form of a {@link Schema}, stored in serializer snapshots so a restore can check compatibility. */
final class SchemaIO {
    private SchemaIO() {}

    static void write(Schema s, DataOutput out) throws IOException {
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
            }
            out.writeInt(t.primaryKey().size());
            for (String k : t.primaryKey()) out.writeUTF(k);
        }
    }

    static Schema read(DataInput in) throws IOException {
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
                LogicalType type = switch (kind) {
                    case DECIMAL -> LogicalType.decimal(p, sc);
                    case TIME, TIMESTAMP, TIMESTAMP_LTZ -> LogicalType.temporal(kind, p);
                    default -> LogicalType.of(kind);
                };
                fields.add(new Schema.Field(fname, type, nullable));
            }
            int nk = in.readInt();
            List<String> pk = new ArrayList<>(nk);
            for (int j = 0; j < nk; j++) pk.add(in.readUTF());
            tables.add(new Schema.Table(name, fields, pk));
        }
        return new Schema(tables);
    }
}
