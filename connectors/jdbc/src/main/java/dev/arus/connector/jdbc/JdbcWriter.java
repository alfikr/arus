package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.connector.sink2.CommittingSinkWriter;

/**
 * Collects the changes between two checkpoints and keeps only the last change per row; at the barrier they become
 * one committable, which {@link JdbcCommitter} writes once the checkpoint has completed.
 *
 * Changes of one row reach one writer in source order (the compiler partitions by key), so "last change wins"
 * per row is the source's state at the barrier. Memory is bounded by the distinct rows changed in one checkpoint
 * interval.
 */
final class JdbcWriter implements CommittingSinkWriter<ArusRecord, Changes> {
    private final Map<String, TablePlan> plans = new HashMap<>();
    private final LinkedHashMap<String, ArusRecord> pending = new LinkedHashMap<>();

    JdbcWriter(List<TablePlan> plans) {
        for (TablePlan p : plans) this.plans.put(p.source(), p);
    }

    @Override
    public void write(ArusRecord r, Context context) throws IOException {
        TablePlan p = plans.get(r.table());
        if (p == null) throw new IOException("no target for table " + r.table());
        pending.put(key(p, r), r);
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
        if (pending.isEmpty()) return List.of();
        Changes c = new Changes(new ArrayList<>(pending.values()));
        pending.clear();
        return List.of(c);
    }

    @Override
    public void close() {}
}
