package dev.arus.connector.cdc.common;

import static org.junit.jupiter.api.Assertions.*;

import dev.arus.spi.ArusRecord;
import io.debezium.relational.TableId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.base.source.meta.split.SnapshotSplit;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitBase;
import org.apache.flink.core.io.InputStatus;
import org.junit.jupiter.api.Test;

class WholeChunkReaderTest {
    static final Offset HW = new Offset() {
        @Override public int compareTo(Offset o) { return 0; }
    };

    static SnapshotSplit split(int chunk, boolean read) {
        return new SnapshotSplit(new TableId(null, "public", "t"), chunk, null, null, null,
                read ? HW : null, Map.of());
    }

    static ArusRecord row(long id, boolean snapshot) {
        return new ArusRecord("public.t", snapshot ? ArusRecord.Op.READ : ArusRecord.Op.CREATE, new Object[]{id}, null,
                String.valueOf(id), ArusRecord.NO_TIME, null, ArusRecord.NO_TIME, snapshot);
    }

    /** Emits one scripted step per call, through a split output as SourceReaderBase does. */
    static final class Scripted implements SourceReader<ArusRecord, SourceSplitBase> {
        final List<Runnable> steps = new ArrayList<>();
        final List<SourceSplitBase> state = new ArrayList<>();
        ReaderOutput<ArusRecord> out;
        SourceOutput<ArusRecord> splitOut;
        int next;

        void emit(ArusRecord r) { steps.add(() -> splitOut.collect(r)); }

        void read(int chunk) {   // the high watermark: no row, the split counts as read
            steps.add(() -> {
                state.replaceAll(s -> s.splitId().equals(split(chunk, false).splitId()) ? split(chunk, true) : s);
                out.releaseOutputForSplit(split(chunk, true).splitId());
            });
        }

        @Override
        public InputStatus pollNext(ReaderOutput<ArusRecord> output) {
            out = output;
            if (splitOut == null) splitOut = output.createOutputForSplit("s");
            if (next >= steps.size()) return InputStatus.NOTHING_AVAILABLE;
            steps.get(next++).run();
            return InputStatus.MORE_AVAILABLE;
        }

        @Override public List<SourceSplitBase> snapshotState(long id) { return new ArrayList<>(state); }

        @Override public void start() {}

        @Override public CompletableFuture<Void> isAvailable() { return CompletableFuture.completedFuture(null); }

        @Override public void addSplits(List<SourceSplitBase> splits) {}

        @Override public void notifyNoMoreSplits() {}

        @Override public void handleSourceEvents(SourceEvent e) {}

        @Override public void close() {}

        @Override public void notifyCheckpointComplete(long id) {}

        @Override public void pauseOrResumeSplits(Collection<String> p, Collection<String> r) {}
    }

    static final class Out implements ReaderOutput<ArusRecord> {
        final List<Long> rows = new ArrayList<>();
        final List<String> released = new ArrayList<>();

        @Override public void collect(ArusRecord r) { rows.add((Long) r.values()[0]); }

        @Override public void collect(ArusRecord r, long ts) { collect(r); }

        @Override public void emitWatermark(Watermark w) {}

        @Override public void markIdle() {}

        @Override public void markActive() {}

        @Override
        public SourceOutput<ArusRecord> createOutputForSplit(String id) {
            Out self = this;
            return new SourceOutput<>() {
                @Override public void collect(ArusRecord r) { self.collect(r); }

                @Override public void collect(ArusRecord r, long ts) { self.collect(r); }

                @Override public void emitWatermark(Watermark w) {}

                @Override public void markIdle() {}

                @Override public void markActive() {}
            };
        }

        @Override public void releaseOutputForSplit(String id) { released.add(id + "@" + rows.size()); }
    }

    @Test
    void chunkRowsGoOutInTheCallThatFinishesTheChunk() throws Exception {
        Scripted s = new Scripted();
        s.state.add(split(0, false));
        s.state.add(split(1, false));   // assigned, not started
        s.emit(row(1, true));
        s.emit(row(2, true));
        s.emit(row(3, true));
        s.read(0);
        s.emit(row(10, false));
        WholeChunkReader<SourceSplitBase> r = new WholeChunkReader<>(s);
        Out out = new Out();
        r.pollNext(out);
        r.pollNext(out);
        assertEquals(List.of(), out.rows);
        // a checkpoint now keeps chunk 0 as not read, and none of its rows went out
        List<SourceSplitBase> mid = r.snapshotState(1);
        assertFalse(((SnapshotSplit) mid.get(0)).isSnapshotReadFinished());
        r.pollNext(out);
        assertEquals(List.of(), out.rows);
        r.pollNext(out);   // the high watermark: all rows at once, the split output released after them
        assertEquals(List.of(1L, 2L, 3L), out.rows);
        assertEquals(List.of(split(0, true).splitId() + "@3"), out.released);
        assertTrue(((SnapshotSplit) r.snapshotState(2).get(0)).isSnapshotReadFinished());
        r.pollNext(out);   // stream rows pass at once
        assertEquals(List.of(1L, 2L, 3L, 10L), out.rows);
    }

    @Test
    void aCheckpointThatWouldDropHeldRowsFails() throws Exception {
        Scripted s = new Scripted();
        s.state.add(split(0, false));
        s.emit(row(1, true));
        WholeChunkReader<SourceSplitBase> r = new WholeChunkReader<>(s);
        Out out = new Out();
        r.pollNext(out);
        s.state.set(0, split(0, true));   // marked read behind the wrapper's back, in a call that emitted a row
        assertThrows(IllegalStateException.class, () -> r.snapshotState(1));
    }

    @Test
    void rowsOfNoTrackedChunkPassAtOnce() throws Exception {
        Scripted s = new Scripted();
        s.emit(row(1, true));
        WholeChunkReader<SourceSplitBase> r = new WholeChunkReader<>(s);
        Out out = new Out();
        r.pollNext(out);
        assertEquals(List.of(1L), out.rows);
    }

    @Test
    void aFailureTheSourceNamesStopsThePipelineAndOthersPassUnchanged() throws Exception {
        Scripted s = new Scripted();
        RuntimeException fetcher = new RuntimeException("One or more fetchers have encountered exception",
                new IllegalStateException("decoding failed"));
        s.steps.add(() -> { throw fetcher; });
        s.steps.add(() -> { throw new RuntimeException("other"); });
        dev.arus.spi.PipelineStop lost = new dev.arus.spi.PipelineStop(dev.arus.spi.PipelineStop.Status.SOURCE_LOST, null, "gone");
        WholeChunkReader<SourceSplitBase> r = new WholeChunkReader<>(s, f -> f == fetcher ? lost : null);
        Out out = new Out();
        assertSame(lost, assertThrows(dev.arus.spi.PipelineStop.class, () -> r.pollNext(out)));
        assertEquals("other", assertThrows(RuntimeException.class, () -> r.pollNext(out)).getMessage());
    }
}
