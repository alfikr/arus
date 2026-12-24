package dev.arus.connector.cdc.common;

import io.debezium.relational.TableId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.cdc.connectors.base.source.assigner.AssignerStatus;
import org.apache.flink.cdc.connectors.base.source.assigner.state.ChunkSplitterState;
import org.apache.flink.cdc.connectors.base.source.assigner.state.HybridPendingSplitsState;
import org.apache.flink.cdc.connectors.base.source.assigner.state.SnapshotPendingSplitsState;
import org.apache.flink.cdc.connectors.base.source.assigner.state.StreamPendingSplitsState;
import org.apache.flink.cdc.connectors.base.source.meta.split.SchemalessSnapshotSplit;

/**
 * How far the initial snapshot is, read from the enumerator state of one checkpoint: chunks whose reading finished,
 * per table, against the chunks the table will have.
 *
 * The state is that of a completed checkpoint, so what it counts as done stays done after a restore, and the rows of
 * those chunks are committed at the target (the sink commits on checkpoint completion). The number of chunks is
 * known only once the table is split; Flink CDC splits tables with an evenly distributed numeric key at once, others
 * one chunk at a time while the snapshot runs. Until then the total is estimated from the table's row estimate
 * (PostgreSQL: {@code pg_class.reltuples}) and the chunk size, and is at least one above the chunks known, so a table being split
 * stays below 100%.
 */
public record SnapshotProgress(boolean done, List<Table> tables) {
    /** {@code total} is estimated while {@code split} is false. */
    public record Table(String name, long finished, long known, long total, boolean split) {
        public double percent() { return total == 0 ? 100.0 : 100.0 * finished / total; }
    }

    private static final Set<AssignerStatus> SNAPSHOT_FINISHED = Set.of(AssignerStatus.INITIAL_ASSIGNING_FINISHED,
            AssignerStatus.NEWLY_ADDED_ASSIGNING_SNAPSHOT_FINISHED, AssignerStatus.NEWLY_ADDED_ASSIGNING_FINISHED);

    public long finished() { return tables.stream().mapToLong(Table::finished).sum(); }

    public long total() { return tables.stream().mapToLong(Table::total).sum(); }

    /** 100 only when done; a snapshot whose last chunks are read but not yet confirmed shows 99.9. */
    public double percent() {
        if (done) return 100.0;
        long total = total();
        double p = total == 0 ? 0 : 100.0 * finished() / total;
        return Math.min(p, 99.9);
    }

    /**
     * @param tables      the configured tables, {@code schema.table}
     * @param estimates   estimated rows per table; absent or negative when unknown
     * @param chunkSize   rows per chunk
     */
    public static SnapshotProgress of(Object state, List<String> tables, Map<String, Long> estimates, int chunkSize) {
        if (state instanceof StreamPendingSplitsState) return finished(tables);
        SnapshotPendingSplitsState s = state instanceof HybridPendingSplitsState h ? h.getSnapshotPendingSplits()
                : state instanceof SnapshotPendingSplitsState sp ? sp : null;
        if (s == null) throw new IllegalArgumentException("unknown enumerator state " + state.getClass().getName());
        if (SNAPSHOT_FINISHED.contains(s.getSnapshotAssignerStatus())) return finished(tables);

        Map<String, long[]> counts = new LinkedHashMap<>();   // finished, known
        for (String t : tables) counts.put(t, new long[2]);
        for (SchemalessSnapshotSplit sp : s.getRemainingSplits()) count(counts, sp.getTableId())[1]++;
        for (Map.Entry<String, SchemalessSnapshotSplit> e : s.getAssignedSplits().entrySet()) {
            long[] c = count(counts, e.getValue().getTableId());
            c[1]++;
            if (s.getSplitFinishedOffsets().containsKey(e.getKey())) c[0]++;
        }
        List<String> unsplit = new ArrayList<>();
        for (TableId t : s.getRemainingTables()) unsplit.add(name(t));
        ChunkSplitterState cs = s.getChunkSplitterState();
        if (cs != null && cs.getCurrentSplittingTableId() != null) unsplit.add(name(cs.getCurrentSplittingTableId()));

        List<Table> out = new ArrayList<>();
        for (Map.Entry<String, long[]> e : counts.entrySet()) {
            long finished = e.getValue()[0], known = e.getValue()[1];
            boolean split = !unsplit.contains(e.getKey());
            long total = known;
            if (!split) {
                Long rows = estimates.get(e.getKey());
                long estimated = rows == null || rows < 0 ? 0 : (rows + chunkSize - 1) / chunkSize;
                total = Math.max(known + 1, estimated);
            }
            out.add(new Table(e.getKey(), finished, known, total, split));
        }
        // even with every chunk read, the snapshot is done only once the assigner has seen the checkpoint that
        // confirms it (its status moves on in notifyCheckpointComplete), so the state says so one checkpoint later
        return new SnapshotProgress(false, out);
    }

    private static SnapshotProgress finished(List<String> tables) {
        // the state no longer counts chunks: 0 of 0, unless SnapshotTracker saw the counts before
        return new SnapshotProgress(true, tables.stream().map(t -> new Table(t, 0, 0, 0, true)).toList());
    }

    private static long[] count(Map<String, long[]> counts, TableId id) {
        return counts.computeIfAbsent(name(id), k -> new long[2]);
    }

    public static String name(TableId id) { return id.schema() + "." + id.table(); }
}
