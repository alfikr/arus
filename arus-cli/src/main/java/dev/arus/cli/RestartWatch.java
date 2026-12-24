package dev.arus.cli;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Restarts of a running job, read through Flink's REST API: the count (job metric {@code numRestarts}) and the last
 * failure from the exception history. As a watcher it emits event {@code arus.job.restarted} for each restart it
 * sees, with the root cause of the failure, so a pipeline that keeps failing is noticed before its restarts run out.
 */
final class RestartWatch extends Thread implements AutoCloseable {
    /** {@code lastFailure}: epoch millis of the last failure, 0 when none; {@code reason}: its root cause, or null. */
    record Restarts(long count, long lastFailure, String reason) {
        /**
         * For the events file: the count and the class of the root cause only. Messages of sources and databases may
         * quote row values, which events must not hold; the whole line goes to stdout, beside Flink's own log.
         */
        Map<String, Object> data() {
            Map<String, Object> d = new LinkedHashMap<>();
            d.put("restarts", count);
            d.put("error", reason == null ? null : reason.split(":", 2)[0].strip());
            return d;
        }
    }

    static Restarts read(String rest, String jobId) throws Exception {
        long count = 0;
        for (JsonNode m : SnapshotWatch.get(rest + "/jobs/" + jobId + "/metrics?get=numRestarts"))
            count = Math.max(count, m.path("value").asLong(0));
        JsonNode last = SnapshotWatch.get(rest + "/jobs/" + jobId + "/exceptions?maxExceptions=1")
                .path("exceptionHistory").path("entries").path(0);
        if (last.isMissingNode()) return new Restarts(count, 0, null);
        return new Restarts(count, last.path("timestamp").asLong(0), rootCause(last.path("stacktrace").asText("")));
    }

    static final int REASON_MAX = 300;

    /** The innermost {@code Caused by:} of a stack trace as Flink prints it, else its first line. */
    static String rootCause(String stacktrace) {
        String found = null;
        for (String line : stacktrace.split("\n")) {
            String l = line.strip();
            if (found == null && !l.isEmpty()) found = l;
            if (l.startsWith("Caused by: ")) found = l.substring("Caused by: ".length());
        }
        if (found == null) return null;
        return found.length() <= REASON_MAX ? found : found.substring(0, REASON_MAX) + "...";
    }

    private final String rest, jobId;
    private final long every;
    private final Events events;
    private volatile boolean stopped;
    private long seen;

    RestartWatch(String rest, String jobId, long everyMillis, Events events) {
        super("arus-restart-watch");
        setDaemon(true);
        this.rest = rest;
        this.jobId = jobId;
        this.every = everyMillis;
        this.events = events;
    }

    @Override
    public void run() {
        while (!stopped) {
            try {
                observe(read(rest, jobId));
            } catch (Exception e) {
                // the job is not running yet, or the REST API is busy: try again next round
            }
            try {
                Thread.sleep(every);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    /** Emits one event when the count went up since the last reading. */
    void observe(Restarts r) {
        if (r.count() <= seen) return;
        seen = r.count();
        events.emit("arus.job.restarted", "restart " + r.count() + (r.reason() == null ? "" : ": " + r.reason()), r.data());
    }

    @Override
    public void close() {
        stopped = true;
        interrupt();
    }
}
