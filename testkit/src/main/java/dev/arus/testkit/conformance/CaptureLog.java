package dev.arus.testkit.conformance;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * What {@code arus.testkit-capture} received: one file per writer instance (subtask and attempt), and the line up to
 * which each file is covered by a completed checkpoint. The checks are those of spec §5.7 "Uji kesesuaian":
 * <ul>
 *   <li>{@link #finalState()}: the rows the records add up to, for a sink that commits on checkpoints, to compare
 *       with the source (nothing lost);</li>
 *   <li>{@link #duplicates()}: a change delivered again although a completed checkpoint already covered it, i.e. a
 *       duplicate outside the replay window, or twice within one attempt;</li>
 *   <li>{@link #unstableReplays()}: a change replayed after a restore with another record id or other values;</li>
 *   <li>{@link #outOfOrder(Comparator)}: changes of one key in an order their positions contradict.</li>
 * </ul>
 * Changes are identified by table and position; snapshot records are left out of the last three checks, since a
 * snapshot read has no position of its own.
 */
public final class CaptureLog {
    public record Line(String file, long seq, String table, char op, String id, String pos, boolean snap,
                       List<String> key, Map<String, String> row) {
        String payload() { return op + " " + key + " " + row; }
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    private final List<String> files;
    private final Map<String, List<Line>> lines;
    private final Map<String, Long> committed;

    private CaptureLog(List<String> files, Map<String, List<Line>> lines, Map<String, Long> committed) {
        this.files = files;
        this.lines = lines;
        this.committed = committed;
    }

    public static CaptureLog read(Path dir) throws IOException {
        Map<String, Long> committed = new HashMap<>();
        Path c = dir.resolve("committed.jsonl");
        if (Files.exists(c))
            for (String l : Files.readAllLines(c)) {
                if (l.isBlank()) continue;
                JsonNode n = JSON.readTree(l);
                committed.merge(n.get("file").asText(), n.get("upTo").asLong(), Math::max);
            }
        List<String> files;
        try (Stream<Path> s = Files.list(dir)) {
            files = s.map(p -> p.getFileName().toString()).filter(n -> n.endsWith(".jsonl") && !n.equals("committed.jsonl"))
                    // <start millis>-<subtask>-<random>.jsonl: attempts in the order they started
                    .sorted(Comparator.comparingLong((String n) -> Long.parseLong(n.substring(0, n.indexOf('-')))).thenComparing(n -> n))
                    .toList();
        }
        Map<String, List<Line>> lines = new LinkedHashMap<>();
        for (String f : files) {
            List<Line> ls = new ArrayList<>();
            for (String l : Files.readAllLines(dir.resolve(f))) {
                if (l.isBlank()) continue;
                JsonNode n;
                try {
                    n = JSON.readTree(l);
                } catch (IOException e) {
                    break;   // the last line of a killed writer may be cut off
                }
                List<String> key = new ArrayList<>();
                n.get("key").forEach(k -> key.add(k.isNull() ? null : k.asText()));
                Map<String, String> row = new LinkedHashMap<>();
                n.get("row").fields().forEachRemaining(e -> row.put(e.getKey(), e.getValue().isNull() ? null : e.getValue().asText()));
                ls.add(new Line(f, n.get("seq").asLong(), n.get("table").asText(), n.get("op").asText().charAt(0),
                        n.get("id").asText(), n.get("pos").isNull() ? null : n.get("pos").asText(), n.get("snap").asBoolean(),
                        key, row));
            }
            lines.put(f, ls);
        }
        return new CaptureLog(files, lines, committed);
    }

    public int size() { return lines.values().stream().mapToInt(List::size).sum(); }

    public int attempts() { return files.size(); }

    boolean isCommitted(Line l) { return l.seq() <= committed.getOrDefault(l.file(), 0L); }

    /**
     * table → key → row as a sink that commits on checkpoints ends up with: attempts in the order they started,
     * records of one attempt in file order. Of an attempt that a later attempt of the same subtask replaced (a restore),
     * only the records up to its last completed checkpoint count; what it received after that is replayed by the
     * restored source or, if the source no longer has it (a row deleted meanwhile), must not reach the target. The
     * latest attempt of each subtask counts in full: it is running, and its checkpoints follow. Keys are partitioned
     * to one subtask, so the order of one key is that of its files.
     */
    public Map<String, Map<List<String>, Map<String, String>>> finalState() {
        Map<String, Map<List<String>, Map<String, String>>> state = new LinkedHashMap<>();
        Map<String, String> latest = new HashMap<>();   // subtask → its latest file; files are in start order
        for (String f : files) latest.put(subtask(f), f);
        for (var e : lines.entrySet()) {
            boolean replaced = !e.getKey().equals(latest.get(subtask(e.getKey())));
            for (Line l : e.getValue()) {
                if (replaced && !isCommitted(l)) break;
                Map<List<String>, Map<String, String>> t = state.computeIfAbsent(l.table(), k -> new LinkedHashMap<>());
                if (l.op() == 'd') t.remove(l.key());
                else t.put(l.key(), l.row());
            }
        }
        return state;
    }

    /** {@code <start millis>-<subtask>-<random>.jsonl} → subtask. */
    private static String subtask(String file) {
        String[] p = file.split("-");
        return p.length > 1 ? p[1] : file;
    }

    private static String change(Line l) { return l.table() + "@" + l.pos(); }

    /** Changes that arrived twice in one attempt, or again after a completed checkpoint covered them. */
    public List<String> duplicates() {
        Map<String, List<Line>> seen = new LinkedHashMap<>();
        for (List<Line> ls : lines.values())
            for (Line l : ls)
                if (!l.snap() && l.pos() != null) seen.computeIfAbsent(change(l) + " " + l.id(), k -> new ArrayList<>()).add(l);
        List<String> out = new ArrayList<>();
        for (var e : seen.entrySet()) {
            List<Line> occ = e.getValue();
            if (occ.size() < 2) continue;
            long inCommitted = occ.stream().filter(this::isCommitted).count();
            long files = occ.stream().map(Line::file).distinct().count();
            if (inCommitted > 1 || files < occ.size())
                out.add(e.getKey() + " delivered " + occ.size() + " times (" + inCommitted + " under a completed checkpoint, in "
                        + files + " attempt(s))");
        }
        return out;
    }

    /** Changes replayed with another record id or other values. */
    public List<String> unstableReplays() {
        Map<String, Line> first = new HashMap<>();
        List<String> out = new ArrayList<>();
        for (List<Line> ls : lines.values())
            for (Line l : ls) {
                if (l.snap() || l.pos() == null) continue;
                Line f = first.putIfAbsent(change(l) + " " + l.id(), l);
                Line byPos = first.putIfAbsent(change(l), l);
                if (byPos != null && !byPos.id().equals(l.id()) && !byPos.file().equals(l.file()))
                    out.add(change(l) + ": record id " + byPos.id() + " in " + byPos.file() + ", " + l.id() + " in " + l.file());
                if (f != null && !Objects.equals(f.payload(), l.payload()))
                    out.add(change(l) + " " + l.id() + ": " + f.payload() + " in " + f.file() + ", " + l.payload() + " in " + l.file());
            }
        return out;
    }

    /** Within one attempt, changes of a key whose positions go backwards. */
    public List<String> outOfOrder(Comparator<String> positions) {
        List<String> out = new ArrayList<>();
        for (List<Line> ls : lines.values()) {
            Map<String, Line> last = new HashMap<>();
            for (Line l : ls) {
                if (l.snap() || l.pos() == null) continue;
                String k = l.table() + " " + l.key();
                Line prev = last.put(k, l);
                if (prev != null && positions.compare(prev.pos(), l.pos()) > 0)
                    out.add(k + ": position " + l.pos() + " after " + prev.pos() + " in " + l.file());
            }
        }
        return out;
    }

    /** Every record id, for checks of their form. */
    public Stream<Line> lines() { return lines.values().stream().flatMap(List::stream); }
}
