package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.ArusRecordSerializer;
import dev.arus.spi.Schema;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

/** The changes of one writer in one checkpoint interval, at most one per row. */
record Changes(List<ArusRecord> records) {

    /** Stored in the checkpoint with the port schema's record serializer. */
    static final class Serializer implements SimpleVersionedSerializer<Changes> {
        private final ArusRecordSerializer records;

        Serializer(Schema schema) { this.records = new ArusRecordSerializer(schema); }

        @Override public int getVersion() { return 1; }

        @Override
        public byte[] serialize(Changes c) throws IOException {
            DataOutputSerializer out = new DataOutputSerializer(256 + c.records().size() * 64);
            out.writeInt(c.records().size());
            for (ArusRecord r : c.records()) records.serialize(r, out);
            return out.getCopyOfBuffer();
        }

        @Override
        public Changes deserialize(int version, byte[] bytes) throws IOException {
            if (version != 1) throw new IOException("unknown committable version " + version);
            DataInputDeserializer in = new DataInputDeserializer(bytes);
            int n = in.readInt();
            List<ArusRecord> list = new ArrayList<>(n);
            for (int i = 0; i < n; i++) list.add(records.deserialize(in));
            return new Changes(list);
        }
    }
}
