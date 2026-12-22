package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.PipelineStop;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.flink.api.connector.sink2.CommittingSinkWriter;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.SimpleCounter;

/**
 * Collects the changes between two checkpoints; at the barrier they become one committable, which
 * {@link JdbcCommitter} writes once the checkpoint has completed.
 *
 * {@code write_mode: upsert} keeps only the last change per row. Changes of one row reach one writer in source order
 * (the compiler partitions by key), so "last change wins" per row is the source's state at the barrier. Memory is
 * bounded by the distinct rows changed in one checkpoint interval.
 *
 * {@code write_mode: ordered} keeps every change in the order it arrived, which with one sink subtask is the source's
 * commit order. The target then passes through the same states as the source, so constraints across rows the source
 * also enforces hold at every statement. Memory is bounded by the changes in one interval.
 *
 * A truncate ({@code on_truncate}): {@code fail} stops the pipeline, {@code ignore} drops it, {@code delete} keeps it
 * as a change of its own. Under {@code upsert} the table's pending rows are dropped first, so every row of the table
 * that follows it in the committable came after it at the source; the committer runs it before those.
 *
 * {@code max_buffered_rows} bounds the changes held in memory: when the buffer reaches it, the writer writes the
 * buffer to the spill table as one batch ({@link Spill}) and starts an empty one. The committable names the batches
 * in order, then holds the buffer of the moment of the barrier. Under {@code upsert} a row then has at most one change
 * per batch and one in the buffer, applied in that order. 0: no bound, nothing is spilled.
 */
final class JdbcWriter implements CommittingSinkWriter<ArusRecord, Changes> {
    private final Map<String, TablePlan> plans = new HashMap<>();
    private final boolean ordered;
    private final LinkedHashMap<String, ArusRecord> pending = new LinkedHashMap<>();
    private final List<ArusRecord> log = new ArrayList<>();
    private final String onTruncate;
    private final int maxBuffered;
    private final SpillWriter spiller;
    private final Counter spilledRows;
    private final List<Spill.Batch> spilled = new ArrayList<>();

    JdbcWriter(List<TablePlan> plans, boolean ordered) { this(plans, ordered, "fail"); }

    JdbcWriter(List<TablePlan> plans, boolean ordered, String onTruncate) {
        this(plans, ordered, onTruncate, 0, null, new SimpleCounter());
    }

    JdbcWriter(List<TablePlan> plans, boolean ordered, String onTruncate, int maxBuffered, SpillWriter spiller,
               Counter spilledRows) {
        for (TablePlan p : plans) this.plans.put(p.source(), p);
        this.ordered = ordered;
        this.onTruncate = onTruncate;
        this.maxBuffered = spiller == null ? 0 : maxBuffered;
        this.spiller = spiller;
        this.spilledRows = spilledRows;
    }

    /** Changes held in memory now. */
    int buffered() { return ordered ? log.size() : pending.size(); }

    @Override
    public void write(ArusRecord r, Context context) throws IOException {
        TablePlan p = plans.get(r.table());
        if (p == null) throw new IOException("no target for table " + r.table());
        if (r.op() == ArusRecord.Op.TRUNCATE) {
            switch (onTruncate) {
                case "ignore" -> { return; }
                case "delete" -> {
                    if (!ordered) {
                        String prefix = r.table() + '\u0001';
                        pending.keySet().removeIf(k -> k.startsWith(prefix) || k.equals(r.table() + '\u0002'));
                        pending.put(r.table() + '\u0002', r);
                        spillIfFull();
                        return;
                    }
                }
                default -> throw new PipelineStop(PipelineStop.Status.TRUNCATED, r.table(), "the source table was truncated, "
                        + "and the sink's on_truncate is fail");
            }
        }
        if (ordered) log.add(r);
        else pending.put(key(p, r), r);
        spillIfFull();
    }

    private void spillIfFull() throws IOException {
        if (maxBuffered == 0 || buffered() < maxBuffered) return;
        List<ArusRecord> changes = ordered ? log : new ArrayList<>(pending.values());
        spilled.add(spiller.spill(changes));
        spilledRows.inc(changes.size());
        log.clear();
        pending.clear();
    }

    private static String key(TablePlan p, ArusRecord r) {
        StringBuilder b = new StringBuilder(r.table());
        for (int i : p.key()) b.append('\u0001').append(r.value(i));
        return b.toString();
    }

    @Override
    public void flush(boolean endOfInput) {}

    @Override
    public Collection<Changes> prepareCommit() {
        if (buffered() == 0 && spilled.isEmpty()) return List.of();
        Changes c = new Changes(ordered ? UUID.randomUUID().toString() : null,
                new ArrayList<>(ordered ? log : pending.values()), List.copyOf(spilled), null);
        log.clear();
        pending.clear();
        spilled.clear();
        return List.of(c);
    }

    @Override
    public void close() {
        if (spiller != null) spiller.close();
    }
}
