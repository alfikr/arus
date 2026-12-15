package dev.arus.testkit.capture;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.Schema;
import java.io.BufferedWriter;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.CommittingSinkWriter;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.SupportsCommitter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;

final class CaptureSink implements Sink<ArusRecord>, SupportsCommitter<CaptureSink.Mark> {
    private static final long serialVersionUID = 1L;

    /** The file of one writer and its last line at a checkpoint. */
    record Mark(String file, long upTo) {}

    private final String dir;
    private final Schema schema;

    CaptureSink(String dir, Schema schema) {
        this.dir = dir;
        this.schema = schema;
    }

    @Override
    public SinkWriter<ArusRecord> createWriter(WriterInitContext context) throws IOException {
        return new Writer(context.getTaskInfo().getIndexOfThisSubtask());
    }

    @Override
    @SuppressWarnings("deprecation")
    public SinkWriter<ArusRecord> createWriter(InitContext context) throws IOException {
        return new Writer(context.getTaskInfo().getIndexOfThisSubtask());
    }

    @Override public Committer<Mark> createCommitter(CommitterInitContext context) { return new MarkCommitter(); }

    @Override public SimpleVersionedSerializer<Mark> getCommittableSerializer() { return new MarkSerializer(); }

    final class Writer implements CommittingSinkWriter<ArusRecord, Mark> {
        private final String name;
        private final BufferedWriter out;
        private long seq;

        Writer(int subtask) throws IOException {
            name = System.currentTimeMillis() + "-" + subtask + "-" + UUID.randomUUID().toString().substring(0, 8) + ".jsonl";
            out = Files.newBufferedWriter(Path.of(dir, name), StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
        }

        @Override
        public void write(ArusRecord r, Context context) throws IOException {
            Schema.Table t = schema.table(r.table());
            StringBuilder b = new StringBuilder(256).append("{\"seq\":").append(++seq)
                    .append(",\"table\":").append(json(r.table()))
                    .append(",\"op\":\"").append(r.op().code).append('"')
                    .append(",\"id\":").append(json(r.recordId()))
                    .append(",\"pos\":").append(json(r.position()))
                    .append(",\"snap\":").append(r.snapshot())
                    .append(",\"key\":[");
            for (int k = 0; k < t.primaryKey().size(); k++)
                b.append(k == 0 ? "" : ",").append(json(text(r.value(t.indexOf(t.primaryKey().get(k))))));
            b.append("],\"row\":{");
            for (int i = 0; i < t.fields().size(); i++)
                b.append(i == 0 ? "" : ",").append(json(t.fields().get(i).name())).append(':').append(json(text(r.value(i))));
            out.write(b.append("}}\n").toString());
        }

        @Override public void flush(boolean endOfInput) throws IOException { out.flush(); }

        @Override
        public Collection<Mark> prepareCommit() throws IOException {
            out.flush();
            return seq == 0 ? List.of() : List.of(new Mark(name, seq));
        }

        @Override public void close() throws IOException { out.close(); }
    }

    final class MarkCommitter implements Committer<Mark> {
        @Override
        public void commit(Collection<CommitRequest<Mark>> requests) throws IOException {
            Path f = Path.of(dir, "committed.jsonl");
            try (FileChannel ch = FileChannel.open(f, StandardOpenOption.CREATE, StandardOpenOption.APPEND,
                    StandardOpenOption.WRITE)) {
                for (CommitRequest<Mark> r : requests) {
                    String line = "{\"file\":" + json(r.getCommittable().file()) + ",\"upTo\":" + r.getCommittable().upTo() + "}\n";
                    ch.write(java.nio.ByteBuffer.wrap(line.getBytes(StandardCharsets.UTF_8)));
                }
                ch.force(true);
            }
        }

        @Override public void close() {}
    }

    static final class MarkSerializer implements SimpleVersionedSerializer<Mark> {
        @Override public int getVersion() { return 1; }

        @Override
        public byte[] serialize(Mark m) throws IOException {
            ByteArrayOutputStream b = new ByteArrayOutputStream();
            DataOutputStream o = new DataOutputStream(b);
            o.writeUTF(m.file());
            o.writeLong(m.upTo());
            return b.toByteArray();
        }

        @Override
        public Mark deserialize(int version, byte[] bytes) throws IOException {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            return new Mark(in.readUTF(), in.readLong());
        }
    }

    /** Canonical text of a value: numbers plain, temporals ISO-8601, bytes hex, null as null. */
    static String text(Object v) {
        if (v == null) return null;
        if (v instanceof BigDecimal d) return d.toPlainString();
        if (v instanceof byte[] b) return HexFormat.of().formatHex(b);
        return v.toString();
    }

    static String json(String s) {
        if (s == null) return "null";
        StringBuilder b = new StringBuilder(s.length() + 2).append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> {
                    if (c < 0x20) b.append(String.format("\\u%04x", (int) c));
                    else b.append(c);
                }
            }
        }
        return b.append('"').toString();
    }
}
