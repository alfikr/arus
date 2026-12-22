package dev.arus.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotWatchTest {
    @Test
    void parsesOverallAndPerTableMetricsAsTheRestApiNamesThem() {
        Map<String, String> m = new TreeMap<>();
        m.put("coordinator.enumerator.arus_snapshot_percent", "42.5");
        m.put("coordinator.enumerator.arus_snapshot_chunks_finished", "85");
        m.put("coordinator.enumerator.arus_snapshot_chunks_total", "200");
        m.put("coordinator.enumerator.arus_snapshot_eta_seconds", "3725");
        m.put("coordinator.enumerator.arus_snapshot_done", "0");
        m.put("coordinator.enumerator.table.public_orders.arus_snapshot_percent", "80.0");
        m.put("coordinator.enumerator.table.public_order_items.arus_snapshot_percent", "5.0");
        m.put("coordinator.enumerator.table.public_order_items.arus_snapshot_chunks_total", "150");
        m.put("coordinator.enumerator.table.other_t.arus_snapshot_percent", "1.0");
        SnapshotWatch.Progress p = SnapshotWatch.parse(m, List.of("public.orders", "public.order_items"));
        assertEquals(42.5, p.percent());
        assertEquals(85, p.finished());
        assertEquals(200, p.total());
        assertEquals(Map.of("public.orders", 80.0, "public.order_items", 5.0, "other_t", 1.0), p.tables(), "unknown names as Flink shows them");
        assertEquals("42.5% (85/200 chunks, ETA 1h2m)", p.describe());
        assertEquals("100.0% (done)", new SnapshotWatch.Progress(100, true, 0, 0, 0, Map.of()).describe());
        assertNull(SnapshotWatch.parse(Map.of("coordinator.enumerator.numSnapshotSplitsProcessed", "3"), List.of()));
    }

    @Test
    void emitsAtTheFirstReadingAtEachStepAndOnceAtTheEnd(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("events.jsonl");
        try (Events events = new Events("shop@1", file)) {
            SnapshotWatch w = new SnapshotWatch("http://unused", "job", List.of(), 1000, 25, events);
            for (double pct : new double[] {12, 13, 24.9, 25, 26, 74, 99.9})
                w.observe(new SnapshotWatch.Progress(pct, false, 0, 0, -1, Map.of()));
            w.observe(new SnapshotWatch.Progress(100, true, 40, 40, 0, Map.of("public.a", 100.0)));
            w.observe(new SnapshotWatch.Progress(100, true, 40, 40, 0, Map.of()));
        }
        ObjectMapper json = new ObjectMapper();
        List<JsonNode> lines = Files.readAllLines(file).stream().map(l -> {
            try {
                return json.readTree(l);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }).toList();
        assertEquals(List.of(12.0, 25.0, 74.0, 99.9, 100.0), lines.stream().map(l -> l.path("data").path("percent").asDouble()).toList());
        assertEquals("arus.snapshot.completed", lines.get(4).path("type").asText());
        JsonNode e = lines.get(0);
        assertEquals("arus.snapshot.progress", e.path("type").asText());
        assertEquals("shop@1", e.path("subject").asText());
        for (String k : List.of("id", "source", "time", "contract_version")) assertTrue(e.hasNonNull(k), k);
        assertEquals(-1, e.path("data").path("eta_seconds").asLong());
    }

    @Test
    void durations() {
        assertEquals("45s", SnapshotWatch.duration(45));
        assertEquals("2m", SnapshotWatch.duration(120));
        assertEquals("16h5m", SnapshotWatch.duration(16 * 3600 + 300));
    }
}
