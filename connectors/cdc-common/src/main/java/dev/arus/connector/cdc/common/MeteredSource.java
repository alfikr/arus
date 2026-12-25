package dev.arus.connector.cdc.common;

import dev.arus.spi.ArusRecord;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import java.util.List;
import java.util.TreeMap;
import org.apache.flink.api.connector.source.SourceEvent;

/**
 * The Flink CDC source, unchanged, plus one thing it lacks: Flink CDC's deserializer has no {@code open}, so it never
 * sees a metric group. This wrapper hands the reader's group to {@link RecordConverter} before the reader starts.
 * The wrapper and the source are serialized together, so on the task both refer to the same converter. Splits,
 * enumerator state and their serializers are the source's own, so checkpoints are the same as without the wrapper.
 *
 * The enumerator is wrapped too: with a {@link SnapshotTracker} it hands the tracker the state of each checkpoint
 * once that checkpoint completes, and the restored state, and closing it releases what the job left in the job
 * manager. Every call is passed on unchanged. Readers release theirs when Flink releases the job's classloader
 * ({@link JobResources}). The reader hands on each snapshot chunk's rows at once ({@link WholeChunkReader}).
 */
public final class MeteredSource<S extends SourceSplit, E> implements Source<ArusRecord, S, E>, ResultTypeQueryable<ArusRecord> {
    private static final long serialVersionUID = 1L;

    private final Source<ArusRecord, S, E> source;
    private final RecordConverter converter;
    private final SnapshotTracker tracker;
    private final JobResources resources;
    private final SourceFailures failures;

    private MeteredSource(Source<ArusRecord, S, E> source, RecordConverter converter, SnapshotTracker tracker,
                          JobResources resources, SourceFailures failures) {
        this.source = source;
        this.converter = converter;
        this.tracker = tracker;
        this.resources = resources;
        this.failures = failures;
    }

    /** @param tracker null without a snapshot */
    public static <S extends SourceSplit, E> MeteredSource<S, E> wrap(Source<ArusRecord, S, E> source, RecordConverter converter,
                                                                      SnapshotTracker tracker, JobResources resources) {
        return wrap(source, converter, tracker, resources, SourceFailures.NONE);
    }

    /**
     * @param tracker null without a snapshot
     * @param failures which failures of the reader stop the pipeline instead of restarting it
     */
    public static <S extends SourceSplit, E> MeteredSource<S, E> wrap(Source<ArusRecord, S, E> source, RecordConverter converter,
                                                                      SnapshotTracker tracker, JobResources resources,
                                                                      SourceFailures failures) {
        return new MeteredSource<>(source, converter, tracker, resources, failures);
    }

    @Override public Boundedness getBoundedness() { return source.getBoundedness(); }

    @Override
    public SourceReader<ArusRecord, S> createReader(SourceReaderContext context) throws Exception {
        resources.ensureDriver();
        context.getUserCodeClassLoader().registerReleaseHookIfAbsent(resources.hook(), resources::release);
        converter.open(context.metricGroup());
        return new WholeChunkReader<>(source.createReader(context), failures);
    }

    @Override
    public SplitEnumerator<S, E> createEnumerator(SplitEnumeratorContext<S> context) throws Exception {
        resources.ensureDriver();
        return tracked(source.createEnumerator(context), context, null);
    }

    @Override
    public SplitEnumerator<S, E> restoreEnumerator(SplitEnumeratorContext<S> context, E checkpoint) throws Exception {
        resources.ensureDriver();
        return tracked(source.restoreEnumerator(context, checkpoint), context, checkpoint);
    }

    private SplitEnumerator<S, E> tracked(SplitEnumerator<S, E> e, SplitEnumeratorContext<S> context, E restored) {
        if (tracker == null) return new Tracked<>(e, null, resources);
        tracker.bind(context.metricGroup());
        if (restored != null) update(tracker, restored);
        return new Tracked<>(e, tracker, resources);
    }

    /** Progress is for watching: it must not fail the source. */
    static void update(SnapshotTracker tracker, Object state) {
        try {
            tracker.update(state);
        } catch (RuntimeException ex) {
            org.slf4j.LoggerFactory.getLogger(MeteredSource.class).warn("snapshot progress: {}", ex.toString());
        }
    }

    /**
     * Passes everything on; with a tracker, keeps the state of each checkpoint until it completes, for the tracker.
     * Closing it releases what the job left in the job manager.
     */
    static final class Tracked<S extends SourceSplit, E> implements SplitEnumerator<S, E> {
        private final SplitEnumerator<S, E> e;
        private final SnapshotTracker tracker;
        private final JobResources resources;
        private final TreeMap<Long, E> pending = new TreeMap<>();

        Tracked(SplitEnumerator<S, E> e, SnapshotTracker tracker, JobResources resources) {
            this.e = e;
            this.tracker = tracker;
            this.resources = resources;
        }

        @Override public void start() { e.start(); }

        @Override public void handleSplitRequest(int subtask, String host) { e.handleSplitRequest(subtask, host); }

        @Override public void addSplitsBack(List<S> splits, int subtask) { e.addSplitsBack(splits, subtask); }

        @Override public void addReader(int subtask) { e.addReader(subtask); }

        @Override public void handleSourceEvent(int subtask, SourceEvent event) { e.handleSourceEvent(subtask, event); }

        @Override
        public E snapshotState(long checkpointId) throws Exception {
            E state = e.snapshotState(checkpointId);
            if (tracker == null) return state;
            synchronized (pending) {
                pending.put(checkpointId, state);
            }
            return state;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            e.notifyCheckpointComplete(checkpointId);
            E state;
            synchronized (pending) {
                state = pending.get(checkpointId);
                pending.headMap(checkpointId, true).clear();   // an older checkpoint is subsumed by this one
            }
            if (state != null && tracker != null) update(tracker, state);
        }

        @Override
        public void notifyCheckpointAborted(long checkpointId) throws Exception {
            e.notifyCheckpointAborted(checkpointId);
            synchronized (pending) {
                pending.remove(checkpointId);
            }
        }

        /** In the job manager the only sign that the job is over: what the job left there is released. */
        @Override
        public void close() throws java.io.IOException {
            try {
                e.close();
            } finally {
                resources.release();
            }
        }
    }

    @Override public SimpleVersionedSerializer<S> getSplitSerializer() { return source.getSplitSerializer(); }

    @Override
    public SimpleVersionedSerializer<E> getEnumeratorCheckpointSerializer() { return source.getEnumeratorCheckpointSerializer(); }

    @Override public TypeInformation<ArusRecord> getProducedType() { return converter.getProducedType(); }
}
