package dev.arus.connector.cdc.postgres;

import dev.arus.connector.cdc.common.SnapshotProgress;
import dev.arus.connector.cdc.common.SnapshotTracker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.debezium.relational.TableId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.cdc.connectors.base.source.assigner.AssignerStatus;
import org.apache.flink.cdc.connectors.base.source.assigner.state.ChunkSplitterState;
import org.apache.flink.cdc.connectors.base.source.assigner.state.HybridPendingSplitsState;
import org.apache.flink.cdc.connectors.base.source.assigner.state.SnapshotPendingSplitsState;
import org.apache.flink.cdc.connectors.base.source.assigner.state.StreamPendingSplitsState;
import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.base.source.meta.split.SchemalessSnapshotSplit;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.Test;

class SnapshotProgressTest {
    static final TableId A = new TableId("shop", "public", "a"), B = new TableId("shop", "public", "b");
    static final List<String> TABLES = List.of("public.a", "public.b");

    /** {@code finished} of the {@code assigned} first chunks of each table are read; the rest are not assigned yet. */
    static HybridPendingSplitsState state(Map<TableId, int[]> chunks, List<TableId> unsplit, TableId splitting,
                                          AssignerStatus status) {
        List<SchemalessSnapshotSplit> remaining = new ArrayList<>();
        Map<String, SchemalessSnapshotSplit> assigned = new LinkedHashMap<>();
        Map<String, Offset> finished = new HashMap<>();
        chunks.forEach((t, c) -> {
            for (int i = 0; i < c[0]; i++) {
                SchemalessSnapshotSplit s = new SchemalessSnapshotSplit(t, t + ":" + i, null, null, null, null);
                if (i < c[1]) {
                    assigned.put(s.splitId(), s);
                    if (i < c[2]) finished.put(s.splitId(), null);
                } else {
                    remaining.add(s);
                }
            }
        });
        ChunkSplitterState cs = splitting == null ? ChunkSplitterState.NO_SPLITTING_TABLE_STATE
                : new ChunkSplitterState(splitting, null, chunks.get(splitting)[0]);
        return new HybridPendingSplitsState(new SnapshotPendingSplitsState(new ArrayList<>(), remaining, assigned, Map.of(),
                finished, status, new ArrayList<>(unsplit), true, true, Map.of(), cs), false);
    }

    @Test
    void splitTablesCountFinishedChunksAgainstTheirChunks() {
        // a: 10 chunks, 6 assigned, 4 read; b: 30 chunks, 30 assigned, 30 read
        var s = state(Map.of(A, new int[] {10, 6, 4}, B, new int[] {30, 30, 30}), List.of(), null, AssignerStatus.INITIAL_ASSIGNING);
        SnapshotProgress p = SnapshotProgress.of(s, TABLES, Map.of(), 100);
        assertFalse(p.done());
        assertEquals(34, p.finished());
        assertEquals(40, p.total());
        assertEquals(85.0, p.percent(), 1e-9);
        assertEquals(40.0, p.tables().get(0).percent(), 1e-9);
        assertEquals(100.0, p.tables().get(1).percent(), 1e-9);
    }

    @Test
    void aTableStillBeingSplitIsEstimatedFromItsRowsAndStaysBelowAHundred() {
        // a is split one chunk at a time: 5 chunks so far, all read; about 2000 rows at 100 a chunk is 20 chunks
        var s = state(new LinkedHashMap<>(Map.of(A, new int[] {5, 5, 5})), List.of(B), A, AssignerStatus.INITIAL_ASSIGNING);
        SnapshotProgress p = SnapshotProgress.of(s, TABLES, Map.of("public.a", 2000L, "public.b", 950L), 100);
        assertEquals(20, p.tables().get(0).total());
        assertFalse(p.tables().get(0).split());
        assertEquals(10, p.tables().get(1).total(), "b not split yet: ceil(950 / 100)");
        assertEquals(5.0 / 30 * 100, p.percent(), 1e-9);

        // the estimate is stale and below what is split: one more than known, so never 100
        SnapshotProgress q = SnapshotProgress.of(s, TABLES, Map.of("public.a", 100L), 100);
        assertEquals(6, q.tables().get(0).total());
        assertEquals(1, q.tables().get(1).total(), "no estimate (never analyzed)");
    }

    @Test
    void allChunksReadIsNotDoneUntilTheAssignerHasFinished() {
        var s = state(Map.of(A, new int[] {3, 3, 3}, B, new int[] {2, 2, 2}), List.of(), null, AssignerStatus.INITIAL_ASSIGNING);
        SnapshotProgress p = SnapshotProgress.of(s, TABLES, Map.of(), 100);
        assertFalse(p.done());
        assertEquals(99.9, p.percent(), 1e-9);

        var f = state(Map.of(A, new int[] {3, 3, 3}, B, new int[] {2, 2, 2}), List.of(), null,
                AssignerStatus.INITIAL_ASSIGNING_FINISHED);
        assertTrue(SnapshotProgress.of(f, TABLES, Map.of(), 100).done());
        SnapshotProgress stream = SnapshotProgress.of(new StreamPendingSplitsState(true), TABLES, Map.of(), 100);
        assertEquals(100.0, stream.percent());
        assertEquals(0, stream.total(), "restored after the snapshot: the counts are gone");
        assertEquals(100.0, stream.tables().get(0).percent());
    }

    @Test
    void trackerKeepsTheChunkCountsWhenDoneAndEstimatesTheRemainingTime() throws Exception {
        AtomicLong now = new AtomicLong(1_000_000);
        // as on the JobManager: the tracker arrives serialized with the source
        SnapshotTracker t = org.apache.flink.util.InstantiationUtil.clone(new SnapshotTracker(TABLES, Map.of(), 100)).clock(now::get);
        Map<String, Gauge<?>> gauges = new HashMap<>();
        Capture group = new Capture("", gauges);
        t.bind(group);
        gauges.clear();
        t.bind(group);   // a new enumerator on the same group: the gauges are there already
        assertTrue(gauges.isEmpty());
        t.bind(new Capture("", gauges));

        t.update(state(Map.of(A, new int[] {10, 2, 0}, B, new int[] {10, 0, 0}), List.of(), null, AssignerStatus.INITIAL_ASSIGNING));
        assertEquals(-1L, gauges.get("arus_snapshot_eta_seconds").getValue(), "one sample: no rate yet");
        now.addAndGet(10_000);
        t.update(state(Map.of(A, new int[] {10, 6, 5}, B, new int[] {10, 0, 0}), List.of(), null, AssignerStatus.INITIAL_ASSIGNING));
        // 5 chunks in 10 s, 15 left: 30 s
        assertEquals(30L, gauges.get("arus_snapshot_eta_seconds").getValue());
        assertEquals(25.0, gauges.get("arus_snapshot_percent").getValue());
        assertEquals(50.0, gauges.get("table.public.a.arus_snapshot_percent").getValue());
        assertEquals(0, gauges.get("arus_snapshot_done").getValue());

        now.addAndGet(10_000);
        t.update(state(Map.of(A, new int[] {10, 10, 10}, B, new int[] {10, 10, 10}), List.of(), null,
                AssignerStatus.INITIAL_ASSIGNING_FINISHED));
        assertEquals(100.0, gauges.get("arus_snapshot_percent").getValue());
        assertEquals(20L, gauges.get("arus_snapshot_chunks_finished").getValue(), "counts seen before the end");
        assertEquals(20L, gauges.get("arus_snapshot_chunks_total").getValue());
        assertEquals(0L, gauges.get("arus_snapshot_eta_seconds").getValue());
        assertEquals(1, gauges.get("arus_snapshot_done").getValue());
    }

    /** Records gauges by their path below the group. */
    static final class Capture extends UnregisteredMetricsGroup {
        final String prefix;
        final Map<String, Gauge<?>> gauges;

        Capture(String prefix, Map<String, Gauge<?>> gauges) {
            this.prefix = prefix;
            this.gauges = gauges;
        }

        @Override
        public <T, G extends Gauge<T>> G gauge(String name, G gauge) {
            gauges.put(prefix + name, gauge);
            return gauge;
        }

        @Override public MetricGroup addGroup(String key, String value) { return new Capture(prefix + key + "." + value + ".", gauges); }
    }
}
