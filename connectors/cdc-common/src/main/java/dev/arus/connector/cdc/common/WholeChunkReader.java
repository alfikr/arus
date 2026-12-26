package dev.arus.connector.cdc.common;

import dev.arus.spi.ArusRecord;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.cdc.connectors.base.source.meta.split.SnapshotSplit;
import org.apache.flink.core.io.InputStatus;

/**
 * Hands on the rows of a snapshot chunk all at once, in the call in which the chunk counts as read in the reader's
 * state, so no checkpoint falls among them (roadmap M1.5 finding 22).
 *
 * Without it a checkpoint can fall while Flink CDC emits a chunk's rows: the rows before it are committed at the sink,
 * and the checkpoint holds the chunk as not read (its high watermark not yet seen). After a restore Flink CDC reads the
 * chunk again, with new watermarks. A row deleted between the two reads is not in the second one, and its delete is
 * not replayed: the stream starts at the oldest chunk's watermark, which may be the new one (PostgreSQL, the chunk read
 * first), and the stream reader drops changes below the chunk's watermark (SQL Server). The row stays at the target.
 *
 * Checkpoints fall between calls of {@link #pollNext}. Snapshot rows are kept here until the reader's state counts
 * the chunk they come from as read ({@link SnapshotSplit#isSnapshotReadFinished()}): from then on a checkpoint
 * keeps the chunk as read, and the rows go out in that same call. A checkpoint before that keeps the chunk as not
 * read, and the rows kept here are dropped with the task. The chunk is read again after the restore.
 *
 * Costs: a chunk's rows are held twice, once in Flink CDC's fetcher and once here (at most {@code chunk_size} rows
 * per reader), and they reach the sink a little later. The state is the source's own, so checkpoints are unchanged.
 *
 * A failure of the source's fetchers comes out of {@link #pollNext}; one that {@link SourceFailures} names a
 * {@link dev.arus.spi.PipelineStop} is thrown as that stop, which Flink does not restart.
 */
final class WholeChunkReader<S extends SourceSplit> implements SourceReader<ArusRecord, S> {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(WholeChunkReader.class);
    private final SourceReader<ArusRecord, S> reader;
    private final List<Held> held = new ArrayList<>();
    /** Chunks not read yet when the first held row came; a row is from the first of them to count as read. */
    private Set<String> unreadAtStart;
    private final Set<String> releaseAfterFlush = new HashSet<>();
    private final Holding output = new Holding();
    private int collected;
    private final SourceFailures failures;

    private record Held(SourceOutput<ArusRecord> to, ArusRecord record, long timestamp, boolean timed) {}

    WholeChunkReader(SourceReader<ArusRecord, S> reader) { this(reader, SourceFailures.NONE); }

    WholeChunkReader(SourceReader<ArusRecord, S> reader, SourceFailures failures) {
        this.reader = reader;
        this.failures = failures;
    }

    @Override public void start() { reader.start(); }

    @Override
    public InputStatus pollNext(ReaderOutput<ArusRecord> out) throws Exception {
        output.target = out;
        collected = 0;
        InputStatus status;
        try {
            status = reader.pollNext(output);
        } catch (Exception e) {
            dev.arus.spi.PipelineStop stop = failures.stop(e);
            if (stop == null) throw e;
            // logged here, not attached: the client could not load the driver's exception classes to read the stop
            LOG.error("source failure stops the pipeline: {}", stop.getMessage(), e);
            throw stop;
        }
        // only a call that handed on no row can have handled the chunk's high watermark; ask the state then
        if (!held.isEmpty() && (collected == 0 || status != InputStatus.MORE_AVAILABLE) && chunkRead()) flush();
        if (!held.isEmpty() && status == InputStatus.END_OF_INPUT)
            throw new IllegalStateException("snapshot rows of an unfinished chunk at the end of input");
        return status;
    }

    /** Whether one of the chunks that were not read when the first row was held counts as read now. */
    private boolean chunkRead() {
        Set<String> unread = unread(reader.snapshotState(-1));
        for (String id : unreadAtStart) if (!unread.contains(id)) return true;
        return false;
    }

    private static Set<String> unread(List<? extends SourceSplit> splits) {
        Set<String> out = new HashSet<>();
        for (SourceSplit s : splits)
            if (s instanceof SnapshotSplit sp && !sp.isSnapshotReadFinished()) out.add(sp.splitId());
        return out;
    }

    private void flush() {
        for (Held h : held) {
            if (h.timed) h.to.collect(h.record, h.timestamp);
            else h.to.collect(h.record);
        }
        held.clear();
        unreadAtStart = null;
        for (String id : releaseAfterFlush) output.target.releaseOutputForSplit(id);
        releaseAfterFlush.clear();
    }

    private void collect(SourceOutput<ArusRecord> to, ArusRecord r, long ts, boolean timed) {
        collected++;
        if (r.snapshot()) {
            if (held.isEmpty()) {
                unreadAtStart = unread(reader.snapshotState(-1));
                if (unreadAtStart.isEmpty()) {   // not from a chunk the state tracks: nothing to wait for
                    if (timed) to.collect(r, ts);
                    else to.collect(r);
                    return;
                }
            }
            held.add(new Held(to, r, ts, timed));
            return;
        }
        if (!held.isEmpty()) flush();   // not expected: a reader emits a chunk's rows before anything else
        if (timed) to.collect(r, ts);
        else to.collect(r);
    }

    /** Takes the rows the source emits, on the reader's output or a split's. */
    private final class Holding implements ReaderOutput<ArusRecord> {
        ReaderOutput<ArusRecord> target;

        @Override public void collect(ArusRecord r) { WholeChunkReader.this.collect(target, r, 0, false); }

        @Override public void collect(ArusRecord r, long ts) { WholeChunkReader.this.collect(target, r, ts, true); }

        @Override public void emitWatermark(Watermark w) { target.emitWatermark(w); }

        @Override public void markIdle() { target.markIdle(); }

        @Override public void markActive() { target.markActive(); }

        @Override
        public SourceOutput<ArusRecord> createOutputForSplit(String splitId) {
            SourceOutput<ArusRecord> split = target.createOutputForSplit(splitId);
            return new SourceOutput<>() {
                @Override public void collect(ArusRecord r) { WholeChunkReader.this.collect(split, r, 0, false); }

                @Override public void collect(ArusRecord r, long ts) { WholeChunkReader.this.collect(split, r, ts, true); }

                @Override public void emitWatermark(Watermark w) { split.emitWatermark(w); }

                @Override public void markIdle() { split.markIdle(); }

                @Override public void markActive() { split.markActive(); }
            };
        }

        @Override
        public void releaseOutputForSplit(String splitId) {
            // a finished split's output is released in the call that finishes it, before its rows go out here
            if (held.isEmpty()) target.releaseOutputForSplit(splitId);
            else releaseAfterFlush.add(splitId);
        }
    }

    @Override
    public List<S> snapshotState(long checkpointId) {
        List<S> state = reader.snapshotState(checkpointId);
        if (!held.isEmpty()) {
            Set<String> unread = unread(state);
            for (String id : unreadAtStart)
                if (!unread.contains(id))   // the chunk would count as read without its rows: fail the checkpoint
                    throw new IllegalStateException("snapshot chunk " + id + " is read but " + held.size()
                            + " of its rows are not handed on yet");
        }
        return state;
    }

    @Override public CompletableFuture<Void> isAvailable() { return reader.isAvailable(); }

    @Override public void addSplits(List<S> splits) { reader.addSplits(splits); }

    @Override public void notifyNoMoreSplits() { reader.notifyNoMoreSplits(); }

    @Override public void handleSourceEvents(SourceEvent event) { reader.handleSourceEvents(event); }

    @Override public void notifyCheckpointComplete(long checkpointId) throws Exception { reader.notifyCheckpointComplete(checkpointId); }

    @Override public void notifyCheckpointAborted(long checkpointId) throws Exception { reader.notifyCheckpointAborted(checkpointId); }

    @Override
    public void pauseOrResumeSplits(java.util.Collection<String> pause, java.util.Collection<String> resume) {
        reader.pauseOrResumeSplits(pause, resume);
    }

    @Override public void close() throws Exception { reader.close(); }
}
