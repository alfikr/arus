package dev.arus.testkit.generate;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.ArusRecordTypeInfo;
import dev.arus.spi.Schema;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;

/** FLIP-27 source over one split whose state is the index of the next change. */
final class GenerateSource implements Source<ArusRecord, GenerateSource.Split, List<GenerateSource.Split>>,
        ResultTypeQueryable<ArusRecord> {
    private static final long serialVersionUID = 1L;

    record Split(long next) implements SourceSplit {
        @Override public String splitId() { return "changes"; }
    }

    private final long seed;
    private final int keys;
    private final long changes;
    private final int rate;
    private final Schema schema;

    GenerateSource(long seed, int keys, long changes, int rate, Schema schema) {
        this.seed = seed;
        this.keys = keys;
        this.changes = changes;
        this.rate = rate;
        this.schema = schema;
    }

    @Override public Boundedness getBoundedness() { return Boundedness.BOUNDED; }

    @Override public TypeInformation<ArusRecord> getProducedType() { return new ArusRecordTypeInfo(schema); }

    @Override
    public SplitEnumerator<Split, List<Split>> createEnumerator(SplitEnumeratorContext<Split> ctx) {
        return new Enumerator(ctx, new ArrayList<>(List.of(new Split(0))));
    }

    @Override
    public SplitEnumerator<Split, List<Split>> restoreEnumerator(SplitEnumeratorContext<Split> ctx, List<Split> pending) {
        return new Enumerator(ctx, new ArrayList<>(pending));
    }

    @Override public SimpleVersionedSerializer<Split> getSplitSerializer() { return new SplitSerializer(); }

    @Override
    public SimpleVersionedSerializer<List<Split>> getEnumeratorCheckpointSerializer() { return new PendingSerializer(); }

    @Override
    public SourceReader<ArusRecord, Split> createReader(SourceReaderContext ctx) { return new Reader(ctx); }

    /** Hands the one split to the first reader that asks; a split given back after a failure goes out again. */
    static final class Enumerator implements SplitEnumerator<Split, List<Split>> {
        private final SplitEnumeratorContext<Split> ctx;
        private final List<Split> pending;

        Enumerator(SplitEnumeratorContext<Split> ctx, List<Split> pending) {
            this.ctx = ctx;
            this.pending = pending;
        }

        @Override public void start() {}

        @Override
        public void handleSplitRequest(int subtask, String host) {
            if (!pending.isEmpty()) ctx.assignSplit(pending.remove(0), subtask);
            ctx.signalNoMoreSplits(subtask);
        }

        @Override public void addSplitsBack(List<Split> splits, int subtask) { pending.addAll(splits); }

        @Override public void addReader(int subtask) {}

        @Override public List<Split> snapshotState(long checkpointId) { return new ArrayList<>(pending); }

        @Override public void close() {}
    }

    final class Reader implements SourceReader<ArusRecord, Split> {
        private final SourceReaderContext ctx;
        private Split split;
        private long next;
        private boolean noMore;
        private CompletableFuture<Void> available = new CompletableFuture<>();
        private final Workload workload = new Workload(seed, keys);
        private long windowStart = System.nanoTime(), inWindow;

        Reader(SourceReaderContext ctx) { this.ctx = ctx; }

        @Override public void start() { ctx.sendSplitRequest(); }

        @Override
        public InputStatus pollNext(ReaderOutput<ArusRecord> out) throws InterruptedException {
            if (split == null || next >= changes) {
                if (noMore) return InputStatus.END_OF_INPUT;
                if (available.isDone()) available = new CompletableFuture<>();
                return InputStatus.NOTHING_AVAILABLE;
            }
            // rate limit in 100 ms windows; a short sleep is fine for a test source
            long now = System.nanoTime();
            if (now - windowStart >= 100_000_000L) {
                windowStart = now;
                inWindow = 0;
            }
            if (inWindow >= Math.max(1, rate / 10)) {
                Thread.sleep(Math.max(1, (100_000_000L - (now - windowStart)) / 1_000_000L));
                return InputStatus.MORE_AVAILABLE;
            }
            inWindow++;
            Workload.Change c = workload.change(next++);
            ArusRecord.Op op = switch (c.op()) {
                case INSERT -> ArusRecord.Op.CREATE;
                case UPDATE -> ArusRecord.Op.UPDATE;
                case DELETE -> ArusRecord.Op.DELETE;
            };
            out.collect(new ArusRecord(Workload.TABLE, op, c.row(), null, "gen-" + c.index(), ArusRecord.NO_TIME,
                    String.format("%016d", c.index()), ArusRecord.NO_TIME, false));
            return next < changes ? InputStatus.MORE_AVAILABLE : (noMore ? InputStatus.END_OF_INPUT : InputStatus.NOTHING_AVAILABLE);
        }

        @Override public List<Split> snapshotState(long checkpointId) { return split == null ? List.of() : List.of(new Split(next)); }

        @Override public CompletableFuture<Void> isAvailable() { return available; }

        @Override
        public void addSplits(List<Split> splits) {
            split = splits.get(0);
            next = split.next();
            available.complete(null);
        }

        @Override
        public void notifyNoMoreSplits() {
            noMore = true;
            available.complete(null);
        }

        @Override public void close() {}
    }

    static final class SplitSerializer implements SimpleVersionedSerializer<Split> {
        @Override public int getVersion() { return 1; }

        @Override
        public byte[] serialize(Split s) throws IOException {
            ByteArrayOutputStream b = new ByteArrayOutputStream();
            new DataOutputStream(b).writeLong(s.next());
            return b.toByteArray();
        }

        @Override
        public Split deserialize(int version, byte[] bytes) throws IOException {
            return new Split(new DataInputStream(new ByteArrayInputStream(bytes)).readLong());
        }
    }

    static final class PendingSerializer implements SimpleVersionedSerializer<List<Split>> {
        @Override public int getVersion() { return 1; }

        @Override
        public byte[] serialize(List<Split> l) throws IOException {
            ByteArrayOutputStream b = new ByteArrayOutputStream();
            DataOutputStream o = new DataOutputStream(b);
            o.writeInt(l.size());
            for (Split s : l) o.writeLong(s.next());
            return b.toByteArray();
        }

        @Override
        public List<Split> deserialize(int version, byte[] bytes) throws IOException {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            int n = in.readInt();
            List<Split> l = new ArrayList<>(n);
            for (int i = 0; i < n; i++) l.add(new Split(in.readLong()));
            return l;
        }
    }
}
