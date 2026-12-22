package dev.arus.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Snapshot progress of a running job, read through Flink's REST API from the source enumerator's metrics
 * {@code arus_snapshot_*} (published by sources that read a snapshot, e.g. {@code arus.cdc-postgres}), and as a
 * watcher: event {@code arus.snapshot.progress} at the first reading and whenever the percentage passes a multiple of
 * the step, {@code arus.snapshot.completed} once at the end (spec §11.2).
 */
final class SnapshotWatch extends Thread implements AutoCloseable {
    static final String PREFIX = "arus_snapshot_";

    /** {@code etaSeconds} is -1 while unknown; {@code tables} maps table to percent. */
    record Progress(double percent, boolean done, long finished, long total, long etaSeconds, Map<String, Double> tables) {
        String describe() {
            if (done && total == 0) return String.format("%.1f%% (done)", percent);
            return String.format("%.1f%% (%d/%d chunks%s)", percent, finished, total,
                    done ? "" : etaSeconds < 0 ? ", ETA unknown" : ", ETA " + duration(etaSeconds));
        }

        Map<String, Object> data() {
            Map<String, Object> d = new LinkedHashMap<>();
            d.put("percent", percent);
            d.put("chunks_finished", finished);
            d.put("chunks_total", total);
            d.put("eta_seconds", etaSeconds);
            d.put("tables", tables);
            return d;
        }
    }

    static String duration(long s) {
        if (s < 60) return s + "s";
        if (s < 3600) return s / 60 + "m" + (s % 60 > 0 ? s % 60 + "s" : "");
        return s / 3600 + "h" + (s % 3600 / 60 > 0 ? s % 3600 / 60 + "m" : "");
    }

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    /**
     * The progress of job {@code jobId} at Flink's REST address {@code rest} (e.g. {@code http://localhost:8081}), or
     * null when no vertex publishes it (no snapshot, or the job is not running yet). {@code tables}: the pipeline's
     * table names, to undo what Flink does to them in metric ids; empty to show them as Flink does.
     */
    static Progress read(String rest, String jobId, List<String> tables) throws Exception {
        JsonNode job = get(rest + "/jobs/" + jobId);
        for (JsonNode v : job.path("vertices")) {
            String base = rest + "/jobs/" + jobId + "/vertices/" + v.path("id").asText() + "/jm-operator-metrics";
            List<String> ids = new ArrayList<>();
            for (JsonNode m : get(base)) {
                String id = m.path("id").asText();
                if (id.contains(PREFIX)) ids.add(id);
            }
            if (ids.isEmpty()) continue;
            Map<String, String> values = new TreeMap<>();
            for (JsonNode m : get(base + "?get=" + URLEncoder.encode(String.join(",", ids), StandardCharsets.UTF_8)))
                values.put(m.path("id").asText(), m.path("value").asText());
            return parse(values, tables);
        }
        return null;
    }

    /** What Flink's metric dump makes of a name: space, comma, dot and colon become underscores. */
    static String flinkName(String s) { return s.replaceAll("[ ,.:]", "_"); }

    /**
     * Metric id to value, as the REST API gives them: overall {@code ….arus_snapshot_percent}, per table
     * {@code ….table.<schema_table>.arus_snapshot_percent}, the table name as {@link #flinkName}; mapped back to the
     * name in {@code tables} that it came from.
     */
    static Progress parse(Map<String, String> values, List<String> names) {
        Map<String, String> back = new LinkedHashMap<>();
        for (String n : names) back.put(flinkName(n), n);
        Map<String, String> overall = new LinkedHashMap<>();
        Map<String, Double> tables = new TreeMap<>();
        for (Map.Entry<String, String> e : values.entrySet()) {
            String id = e.getKey();
            int at = id.indexOf(PREFIX);
            String metric = id.substring(at + PREFIX.length());
            int table = id.lastIndexOf("table.", at);
            if (table >= 0 && (table == 0 || id.charAt(table - 1) == '.')) {
                String name = id.substring(table + "table.".length(), at - 1);
                if (metric.equals("percent")) tables.put(back.getOrDefault(name, name), num(e.getValue()));
            } else {
                overall.put(metric, e.getValue());
            }
        }
        if (!overall.containsKey("percent")) return null;
        return new Progress(num(overall.get("percent")), "1".equals(overall.get("done")), (long) num(overall.get("chunks_finished")),
                (long) num(overall.get("chunks_total")), (long) num(overall.getOrDefault("eta_seconds", "-1")), tables);
    }

    private static double num(String s) {
        try {
            return s == null ? 0 : Double.parseDouble(s);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static JsonNode get(String url) throws Exception {
        HttpResponse<String> r = HTTP.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() != 200) throw new java.io.IOException("GET " + url + ": HTTP " + r.statusCode());
        return JSON.readTree(r.body());
    }

    private final String rest, jobId;
    private final List<String> tables;
    private final long every;
    private final double step;
    private final Events events;
    private volatile boolean stopped;
    private double lastStep = -1;
    private boolean completed;

    SnapshotWatch(String rest, String jobId, List<String> tables, long everyMillis, double step, Events events) {
        super("arus-snapshot-watch");
        setDaemon(true);
        this.rest = rest;
        this.jobId = jobId;
        this.tables = List.copyOf(tables);
        this.every = everyMillis;
        this.step = step;
        this.events = events;
    }

    @Override
    public void run() {
        while (!stopped && !completed) {
            try {
                Progress p = read(rest, jobId, tables);
                if (p != null) observe(p);
            } catch (Exception e) {
                // the job may not be running yet, or is restarting: try again next round
            }
            try {
                Thread.sleep(every);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    /** Emits what this reading warrants. */
    void observe(Progress p) {
        if (completed) return;
        if (p.done()) {
            completed = true;
            events.emit("arus.snapshot.completed", p.describe(), p.data());
            return;
        }
        double s = Math.floor(p.percent() / step);
        if (s > lastStep) {
            lastStep = s;
            events.emit("arus.snapshot.progress", p.describe(), p.data());
        }
    }

    @Override
    public void close() {
        stopped = true;
        interrupt();
    }
}
