package dev.arus.connector.cdc.common;

import java.io.Serializable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;

/**
 * Snapshot progress as metrics of the source's enumerator, on the JobManager (spec §5.7 "Progres snapshot"):
 * {@code arus_snapshot_percent}, {@code arus_snapshot_chunks_finished}, {@code arus_snapshot_chunks_total},
 * {@code arus_snapshot_eta_seconds} (-1 while unknown) and {@code arus_snapshot_done}, overall and per table in group
 * {@code table}. They change on each completed checkpoint, see {@link SnapshotProgress}. A job restored after the
 * snapshot ended shows 0 of 0 chunks: the state no longer has the counts.
 *
 * The ETA is the remaining chunks at the rate this run has finished them; it is unknown until a second checkpoint
 * of the run has finished chunks.
 */
public final class SnapshotTracker implements Serializable {
    private static final long serialVersionUID = 1L;

    private final List<String> tables;
    private final Map<String, Long> estimates;
    private final int chunkSize;
    private transient LongSupplier clock;
    private transient volatile View view;
    private transient MetricGroup registeredOn;
    /** Chunk counts per table before the state stopped listing them (at the end of the snapshot). */
    private transient Map<String, SnapshotProgress.Table> lastCounts;
    /** First reading of this run; transient fields are 0 after deserialization, so 0 means none yet. */
    private transient long firstAt, firstFinished;

    public record View(SnapshotProgress progress, long etaSeconds) {}

    public SnapshotTracker(List<String> tables, Map<String, Long> estimates, int chunkSize) {
        this.tables = List.copyOf(tables);
        this.estimates = Map.copyOf(estimates);
        this.chunkSize = chunkSize;
    }

    public SnapshotTracker clock(LongSupplier millis) {
        this.clock = millis;
        return this;
    }

    public View view() { return view; }

    /** Registers the gauges once per metric group: the coordinator may make a new enumerator on the same group. */
    public synchronized void bind(MetricGroup group) {
        if (group == registeredOn) return;
        registeredOn = group;
        register(group, () -> view == null ? null : view.progress().percent(), () -> view == null ? 0 : view.progress().finished(),
                () -> view == null ? 0 : view.progress().total());
        group.gauge("arus_snapshot_eta_seconds", (Gauge<Long>) () -> view == null ? -1L : view.etaSeconds());
        group.gauge("arus_snapshot_done", (Gauge<Integer>) () -> view != null && view.progress().done() ? 1 : 0);
        for (String t : tables) {
            register(group.addGroup("table", t), () -> table(t) == null ? null : table(t).percent(),
                    () -> table(t) == null ? 0 : table(t).finished(), () -> table(t) == null ? 0 : table(t).total());
        }
    }

    private static void register(MetricGroup g, Gauge<Double> percent, Gauge<Long> finished, Gauge<Long> total) {
        g.gauge("arus_snapshot_percent", (Gauge<Double>) () -> {
            Double p = percent.getValue();
            return p == null ? 0.0 : Math.floor(p * 10) / 10;
        });
        g.gauge("arus_snapshot_chunks_finished", finished);
        g.gauge("arus_snapshot_chunks_total", total);
    }

    private SnapshotProgress.Table table(String name) {
        View v = view;
        if (v == null) return null;
        for (SnapshotProgress.Table t : v.progress().tables()) if (t.name().equals(name)) return t;
        return null;
    }

    /** The enumerator state of a completed checkpoint, or the restored one. */
    public synchronized void update(Object enumeratorState) {
        SnapshotProgress p = SnapshotProgress.of(enumeratorState, tables, estimates, chunkSize);
        if (lastCounts == null) lastCounts = new HashMap<>();
        if (p.done()) {
            p = new SnapshotProgress(true, p.tables().stream().map(t -> {
                SnapshotProgress.Table seen = lastCounts.get(t.name());
                return seen == null ? t : new SnapshotProgress.Table(t.name(), seen.total(), seen.total(), seen.total(), true);
            }).toList());
        } else {
            for (SnapshotProgress.Table t : p.tables()) lastCounts.put(t.name(), t);
        }
        long now = clock == null ? System.currentTimeMillis() : clock.getAsLong();
        long finished = p.finished(), eta = -1;
        if (firstAt == 0) {
            firstAt = now;
            firstFinished = finished;
        } else if (!p.done() && finished > firstFinished && now > firstAt) {
            double perMs = (double) (finished - firstFinished) / (now - firstAt);
            eta = (long) Math.ceil((p.total() - finished) / perMs / 1000);
        }
        view = new View(p, p.done() ? 0 : eta);
    }
}
