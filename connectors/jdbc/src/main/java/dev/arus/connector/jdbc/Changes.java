package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.ArusRecordSerializer;
import dev.arus.spi.Schema;
import dev.arus.spi.SchemaIO;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

/**
 * The changes of one writer in one checkpoint interval. Under {@code write_mode: upsert} at most one per row and no
 * id; under {@code write_mode: ordered} every change in source order, with an id the committer records in the target
 * so that a committable committed again after a restore is not applied twice.
 */
record Changes(String id, List<ArusRecord> records) {

    Changes(List<ArusRecord> records) { this(null, records); }

    /**
     * Stored in the checkpoint with the schema they were written with (version 2). A committable can outlive the job
     * that wrote it: after {@code schema_change: evolve} or a new pipeline version the job restores with another port
     * schema and commits the old committables again. Those records are read with their own schema and then mapped to
     * the current one by column name; a column added since is NULL. Version 3 adds the id.
     */
    static final class Serializer implements SimpleVersionedSerializer<Changes> {
        private final Schema schema;
        private final ArusRecordSerializer records;

        Serializer(Schema schema) {
            this.schema = schema;
            this.records = new ArusRecordSerializer(schema);
        }

        @Override public int getVersion() { return 3; }

        @Override
        public byte[] serialize(Changes c) throws IOException {
            DataOutputSerializer out = new DataOutputSerializer(512 + c.records().size() * 64);
            SchemaIO.write(schema, out);
            out.writeBoolean(c.id() != null);
            if (c.id() != null) out.writeUTF(c.id());
            out.writeInt(c.records().size());
            for (ArusRecord r : c.records()) records.serialize(r, out);
            return out.getCopyOfBuffer();
        }

        @Override
        public Changes deserialize(int version, byte[] bytes) throws IOException {
            DataInputDeserializer in = new DataInputDeserializer(bytes);
            Schema written = switch (version) {
                case 1 -> schema;
                case 2, 3 -> SchemaIO.read(in);
                default -> throw new IOException("unknown committable version " + version);
            };
            String id = version >= 3 && in.readBoolean() ? in.readUTF() : null;
            ArusRecordSerializer reader = written.equals(schema) ? records : new ArusRecordSerializer(written);
            int n = in.readInt();
            List<ArusRecord> list = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                ArusRecord r = reader.deserialize(in);
                list.add(written.equals(schema) ? r : reshape(r, written.table(r.table())));
            }
            return new Changes(id, list);
        }

        private ArusRecord reshape(ArusRecord r, Schema.Table from) throws IOException {
            Schema.Table to = schema.table(r.table());
            if (to == null) throw new IOException("a committable holds changes of table " + r.table()
                    + ", which the pipeline no longer writes");
            int[] map = new int[to.fields().size()];
            for (int i = 0; i < map.length; i++) {
                Schema.Field f = to.fields().get(i);
                map[i] = from.indexOf(f.name());
                if (map[i] >= 0 && from.fields().get(map[i]).type().kind() != f.type().kind())
                    throw new IOException("a committable holds " + r.table() + "." + f.name() + " as "
                            + from.fields().get(map[i]).type() + ", the pipeline now writes " + f.type());
            }
            return new ArusRecord(r.table(), r.op(), project(r.values(), map), r.before() == null ? null : project(r.before(), map),
                    r.recordId(), r.eventTime(), r.position(), r.committedAt(), r.snapshot());
        }

        private static Object[] project(Object[] row, int[] map) {
            Object[] out = new Object[map.length];
            for (int i = 0; i < map.length; i++) if (map[i] >= 0) out[i] = row[map[i]];
            return out;
        }
    }
}
