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
 */
final class JdbcWriter implements CommittingSinkWriter<ArusRecord, Changes> {
    private final Map<String, TablePlan> plans = new HashMap<>();
    private final boolean ordered;
    private final LinkedHashMap<String, ArusRecord> pending = new LinkedHashMap<>();
    private final List<ArusRecord> log = new ArrayList<>();
    private final String onTruncate;

    JdbcWriter(List<TablePlan> plans, boolean ordered) { this(plans, ordered, "fail"); }

    JdbcWriter(List<TablePlan> plans, boolean ordered, String onTruncate) {
        for (TablePlan p : plans) this.plans.put(p.source(), p);
        this.ordered = ordered;
        this.onTruncate = onTruncate;
    }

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
                        return;
                    }
                }
                default -> throw new PipelineStop(PipelineStop.Status.TRUNCATED, r.table(), "the source table was truncated, "
                        + "and the sink's on_truncate is fail");
            }
        }
        if (ordered) log.add(r);
        else pending.put(key(p, r), r);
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
        if (ordered) {
            if (log.isEmpty()) return List.of();
            Changes c = new Changes(UUID.randomUUID().toString(), new ArrayList<>(log));
            log.clear();
            return List.of(c);
        }
        if (pending.isEmpty()) return List.of();
        Changes c = new Changes(new ArrayList<>(pending.values()));
        pending.clear();
        return List.of(c);
    }

    @Override
    public void close() {}
}
