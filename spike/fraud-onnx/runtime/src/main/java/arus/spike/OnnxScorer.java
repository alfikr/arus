package arus.spike;

import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtSession;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

/**
 * The Arus `onnx_infer` node in miniature: the tutorial's FraudDetector with the
 * hand-written rule replaced by an ONNX model chosen through a Route.
 *
 * <ul>
 *   <li>Keyed state (last amount / time per account) → stateful features.</li>
 *   <li>Route revisions arrive on a broadcast stream. The <b>gate</b> (manifest present,
 *       sha256 matches, I/O contract unchanged) runs synchronously and deterministically,
 *       so every subtask accepts or rejects the same revisions and broadcast state stays
 *       identical. Accepted revisions go into broadcast state.</li>
 *   <li>Building an ONNX session can take seconds for large tree ensembles, so it runs on a
 *       background thread (<b>warm before swap</b>). Each subtask keeps scoring with its
 *       last ready revision and swaps once the new sessions are warm; provenance records
 *       the revision that was actually used.</li>
 *   <li>Output = Universal Signal Contract (score, state, evidence, provenance).</li>
 * </ul>
 */
public class OnnxScorer extends KeyedBroadcastProcessFunction<Long, Transaction, String, String>
        implements CheckpointedFunction {

    /** How long a subtask with nothing to score with (start/restore) waits for warm-up. */
    static final long STARTUP_WARM_TIMEOUT_S = 60;

    private transient String restoredRaw;   // broadcast state found in the checkpoint

    static final MapStateDescriptor<String, String> ROUTE_STATE =
            new MapStateDescriptor<>("route", Types.STRING, Types.STRING);
    static final String PIPELINE = "fraud-onnx-spike@1";
    static final String NODE = "onnx-infer";
    static final List<String> CONTRACT_FEATURES =
            List.of("amount", "prev_amount", "secs_since_prev", "amount_ratio");
    static final String CONTRACT_SIGNAL = "ANOMALY";
    static final double SECS_CAP = 86_400.0;

    private final String releasesDir;
    /**
     * "score": snapshot rows are scored like inserts. "bootstrap": snapshot rows (op=r) only fill
     * keyed state. "eventtime": records are held per subject until the snapshot is over and the
     * WAL has caught up, then released in event-time order; rows older than snapshotCutoffTs only
     * fill state, newer rows are scored whatever their op.
     */
    private final String snapshotMode;
    private final long snapshotCutoffTs;
    static final long RELEASE_CHECK_MS = 500;
    /** No WAL progress for this long: release held rows anyway (source idle). */
    static final long IDLE_RELEASE_MS = 2_000;

    private transient ValueState<Double> lastAmount;
    private transient ValueState<Long> lastTs;
    private transient ListState<Transaction> held;     // eventtime mode: records waiting for release
    private transient ValueState<Long> releaseTimer;
    // Per subtask (eventtime mode). Not checkpointed on purpose: after a restore the decoder sends
    // snapshot_end again on its next trigger, and held records (keyed state) wait for it.
    private transient boolean snapshotDone;
    private transient long walProgressTs, lastProgressAt, caughtUpAt;
    private transient OrtEnvironment env;
    private transient ObjectMapper json;
    private transient ExecutorService loader;
    private transient Map<String, CompletableFuture<Release>> releases;  // per task slot
    private transient Set<Long> rejectedRevisions;

    // The revision this subtask is actually scoring with (may lag broadcast state while warming).
    private transient String activeRaw;
    private transient JsonNode activeRoute;
    private transient String pendingRaw;
    private transient long pendingSince;
    private transient String failedRaw;
    private transient String currentOp;      // CDC metadata of the record being processed
    private transient long currentArrival;
    private transient long currentHeldMs;

    public OnnxScorer(String releasesDir) { this(releasesDir, "score", Long.MIN_VALUE); }

    public OnnxScorer(String releasesDir, String snapshotMode, long snapshotCutoffTs) {
        this.releasesDir = releasesDir;
        this.snapshotMode = snapshotMode;
        this.snapshotCutoffTs = snapshotCutoffTs;
    }

    static final class Release {
        String id, sha256, inputTensor, outputTensor, datasetVersion, assessment;
        JsonNode thresholds, baseline;
        List<String> features;
        double coldSecs;          // input.cold_start: imputation for subjects with no history
        OrtSession session;
        long loadMs;
    }

    @Override
    public void open(OpenContext ctx) {
        lastAmount = getRuntimeContext().getState(new ValueStateDescriptor<>("lastAmount", Types.DOUBLE));
        lastTs = getRuntimeContext().getState(new ValueStateDescriptor<>("lastTs", Types.LONG));
        held = getRuntimeContext().getListState(
                new ListStateDescriptor<>("held", TypeInformation.of(Transaction.class)));
        releaseTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("releaseTimer", Types.LONG));
        walProgressTs = Long.MIN_VALUE;
        lastProgressAt = System.currentTimeMillis();
        env = OrtEnvironment.getEnvironment();
        json = new ObjectMapper();
        releases = new ConcurrentHashMap<>();
        rejectedRevisions = new HashSet<>();
        loader = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "arus-release-loader-" + subtask());
            t.setDaemon(true);
            return t;
        });
        if (restoredRaw != null) {
            // Restore: broadcast state is back, ONNX sessions are not. Start warming now, before
            // the first record arrives, instead of discovering it on the record path.
            try {
                JsonNode route = json.readTree(restoredRaw);
                for (String id : routeReleases(route)) warm(id);
                System.out.printf("[route] subtask=%d restored rev=%d from checkpoint (warming)%n",
                        subtask(), route.path("revision").asLong());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    @Override
    public void close() throws Exception {
        if (loader != null) loader.shutdownNow();
        if (releases != null) {
            for (CompletableFuture<Release> f : releases.values()) {
                Release r = f.getNow(null);
                if (r != null) r.session.close();
            }
        }
    }

    private int subtask() { return getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(); }

    // ---------------------------------------------------------------- route (broadcast side)

    @Override
    public void processBroadcastElement(String raw, Context ctx, Collector<String> out) throws Exception {
        if (raw == null || raw.isBlank()) return;
        JsonNode route = json.readTree(raw);
        long rev = route.path("revision").asLong();
        String current = ctx.getBroadcastState(ROUTE_STATE).get("current");
        long currentRev = current == null ? 0 : json.readTree(current).path("revision").asLong();
        if (rev <= currentRev || rejectedRevisions.contains(rev)) return;

        for (String id : routeReleases(route)) {
            String problem = gate(id);
            if (problem != null) {
                rejectedRevisions.add(rev);
                System.out.printf("[route] subtask=%d REJECTED rev=%d: %s (broadcast state stays at rev=%d)%n",
                        subtask(), rev, problem, currentRev);
                return;
            }
        }
        ctx.getBroadcastState(ROUTE_STATE).put("current", raw);
        for (String id : routeReleases(route)) warm(id);
        System.out.printf("[route] subtask=%d accepted %s rev=%d target=%s shadow=%s (warming)%n",
                subtask(), route.path("route").asText(), rev,
                route.path("target").asText(), route.path("shadow").asText("-"));
    }

    private static List<String> routeReleases(JsonNode route) {
        List<String> ids = new ArrayList<>();
        ids.add(route.path("target").asText());
        if (route.hasNonNull("shadow")) ids.add(route.get("shadow").asText());
        return ids;
    }

    /** Deterministic compatibility gate (Arus spec §7.3). Returns null when the release is acceptable. */
    private String gate(String id) {
        try {
            Path manifest = Path.of(releasesDir, id + ".json");
            if (!Files.exists(manifest)) return "no manifest for " + id;
            JsonNode m = json.readTree(manifest.toFile());
            byte[] model = Files.readAllBytes(Path.of(releasesDir, m.path("artifact").asText()));
            if (!sha256(model).equals(m.path("sha256").asText())) return "sha256 mismatch for " + id;
            List<String> feats = new ArrayList<>();
            m.path("input").path("features").forEach(f -> feats.add(f.asText()));
            if (!feats.equals(CONTRACT_FEATURES)) return id + " input contract " + feats + " != " + CONTRACT_FEATURES;
            if (!CONTRACT_SIGNAL.equals(m.path("output").path("signal").asText())) return id + " emits a different signal";
            if (!m.path("thresholds").has(CONTRACT_SIGNAL)) return id + " has no thresholds for " + CONTRACT_SIGNAL;
            if (!m.path("input").path("cold_start").path("secs_since_prev").path("value").isNumber())
                return id + " declares no cold_start imputation";
            return null;
        } catch (Exception e) {
            return id + ": " + e.getMessage();
        }
    }

    /** Start building the session in the background (idempotent). */
    private CompletableFuture<Release> warm(String id) {
        return releases.computeIfAbsent(id, k -> CompletableFuture.supplyAsync(() -> {
            try {
                return load(k);
            } catch (Exception e) {
                throw new RuntimeException(e.getMessage(), e);
            }
        }, loader));
    }

    private Release load(String id) throws Exception {
        long t0 = System.nanoTime();
        JsonNode m = json.readTree(Path.of(releasesDir, id + ".json").toFile());
        byte[] model = Files.readAllBytes(Path.of(releasesDir, m.path("artifact").asText()));
        String sha = sha256(model);
        if (!sha.equals(m.path("sha256").asText())) throw new IllegalStateException("sha256 mismatch for " + id);

        OrtSession.SessionOptions opts = new OrtSession.SessionOptions();
        opts.setIntraOpNumThreads(1);   // one session per slot; Flink owns the parallelism
        Release r = new Release();
        r.id = id;
        r.sha256 = sha;
        r.session = env.createSession(model, opts);
        r.inputTensor = m.path("input").path("tensor").asText();
        r.outputTensor = m.path("output").path("tensor").asText();
        r.features = new ArrayList<>();
        m.path("input").path("features").forEach(f -> r.features.add(f.asText()));
        r.thresholds = m.path("thresholds").path(CONTRACT_SIGNAL);
        r.baseline = m.path("baseline");
        r.coldSecs = m.path("input").path("cold_start").path("secs_since_prev").path("value").asDouble();
        r.datasetVersion = m.path("lineage").path("dataset_version").asText();
        r.assessment = m.path("lineage").path("assessment").asText();
        infer(r, new float[r.features.size()]);  // warm-up run
        r.loadMs = (System.nanoTime() - t0) / 1_000_000;
        System.out.printf("[release] subtask=%d warmed %s in %dms (background thread)%n", subtask(), id, r.loadMs);
        return r;
    }

    private float infer(Release r, float[] f) throws Exception {
        try (OnnxTensor in = OnnxTensor.createTensor(env, new float[][] {f});
             OrtSession.Result res = r.session.run(Map.of(r.inputTensor, in))) {
            return ((float[][]) res.get(r.outputTensor).orElseThrow().getValue())[0][0];
        }
    }

    /**
     * Swap to the revision in broadcast state once all its releases are warm.
     * Non-blocking: while warming, the previous revision keeps scoring.
     */
    @Override
    public void initializeState(FunctionInitializationContext ctx) throws Exception {
        // Called before open(). The broadcast state is the operator's own; read it to warm early.
        if (ctx.isRestored()) restoredRaw = ctx.getOperatorStateStore().getBroadcastState(ROUTE_STATE).get("current");
    }

    @Override
    public void snapshotState(FunctionSnapshotContext ctx) {}   // broadcast + keyed state are snapshotted by Flink

    /**
     * @param block true when this subtask has no revision to score with yet (job start or
     *     restore): wait for warm-up rather than emit NOT_EVALUATED. Route changes on a running
     *     job never block; the previous revision keeps scoring.
     */
    private void maybeSwap(String raw, boolean block) throws Exception {
        if (raw == null || raw.equals(activeRaw) || raw.equals(failedRaw)) return;
        JsonNode route = json.readTree(raw);
        if (!raw.equals(pendingRaw)) {
            pendingRaw = raw;
            pendingSince = System.nanoTime();
        }
        boolean ready = true;
        for (String id : routeReleases(route)) {
            CompletableFuture<Release> f = warm(id);   // also covers restore: state present, sessions not
            if (block && !f.isDone()) {
                try {
                    f.get(STARTUP_WARM_TIMEOUT_S, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    // failure is handled just below; a timeout leaves the record NOT_EVALUATED
                }
            }
            if (f.isCompletedExceptionally()) {
                System.out.printf("[route] subtask=%d cannot warm rev=%d (%s); staying on rev=%s%n", subtask(),
                        route.path("revision").asLong(), id,
                        activeRoute == null ? "-" : activeRoute.path("revision").asText());
                failedRaw = raw;
                pendingRaw = null;
                return;
            }
            ready &= f.isDone();
        }
        if (!ready) return;
        long waitedMs = (System.nanoTime() - pendingSince) / 1_000_000;
        System.out.printf("[route] subtask=%d swapped rev=%s -> rev=%d after %dms warming%n", subtask(),
                activeRoute == null ? "-" : activeRoute.path("revision").asText(),
                route.path("revision").asLong(), waitedMs);
        activeRaw = raw;
        activeRoute = route;
        pendingRaw = null;
    }

    // ---------------------------------------------------------------- records (keyed side)

    /** Raw stateful features; prev/secs are null when the subject has no history (cold state). */
    record Raw(double amount, Double prev, Double secs, boolean outOfOrder) {
        boolean cold() { return prev == null; }
    }

    private Raw features(Transaction t) throws Exception {
        Double prevAmount = lastAmount.value();
        Long prevTs = lastTs.value();
        boolean outOfOrder = prevTs != null && t.ts < prevTs;
        Double secs = prevTs == null ? null : Math.min(SECS_CAP, Math.max(0, (t.ts - prevTs) / 1000.0));
        if (!outOfOrder) {   // state = the subject's latest transaction; an older one never replaces it
            lastAmount.update(t.amount);
            lastTs.update(t.ts);
        }
        return new Raw(t.amount, prevAmount, secs, outOfOrder);
    }

    /** Model input for one release. Same convention as trainer/train.py features(). */
    private static float[] prepare(Release r, Raw x) {
        double prev = x.cold() ? x.amount() : x.prev();
        double secs = x.cold() ? r.coldSecs : x.secs();
        return new float[] {(float) x.amount(), (float) prev, (float) secs, (float) (x.amount() / (prev + 1.0))};
    }

    @Override
    public void processElement(Transaction t, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (Transaction.OP_SNAPSHOT_END.equals(t.op)) {
            snapshotDone = true;
            // The idle clock starts at the marker, not at open(): during a (re-read) snapshot the
            // WAL makes no progress, and that must not count as idle.
            lastProgressAt = System.currentTimeMillis();
            System.out.printf("[snapshot] subtask=%d snapshot_end received (arrival=%d)%n", subtask(), t.arrival);
            return;
        }
        if (Transaction.OP_PROGRESS.equals(t.op) || Transaction.OP_CAUGHT_UP.equals(t.op)) {
            if (t.walProgressTs > walProgressTs) {
                walProgressTs = t.walProgressTs;
                lastProgressAt = System.currentTimeMillis();
            }
            if (Transaction.OP_CAUGHT_UP.equals(t.op)) caughtUpAt = System.currentTimeMillis();
            return;   // keyed by a sentinel: other subjects release on their own timers
        }
        if (!"eventtime".equals(snapshotMode)) {
            evaluate(t, ctx, out, "bootstrap".equals(snapshotMode) && "r".equals(t.op));
            return;
        }
        if (t.walProgressTs > walProgressTs) {
            walProgressTs = t.walProgressTs;
            lastProgressAt = System.currentTimeMillis();
        }
        t.heldAt = System.currentTimeMillis();
        held.add(t);
        release(ctx, out);
    }

    /**
     * eventtime mode: once this subtask has seen snapshot_end, release this subject's held records
     * in event-time order up to the WAL progress (every WAL insert with an earlier event time has
     * then arrived, assuming commit order follows event time). Rows older than the cutoff only fill
     * state. If the WAL makes no progress for IDLE_RELEASE_MS, everything is released.
     */
    private void release(ReadOnlyContext ctx, Collector<String> out) throws Exception {
        List<Transaction> rows = new ArrayList<>();
        held.get().forEach(rows::add);
        if (rows.isEmpty()) return;
        long now = System.currentTimeMillis();
        if (snapshotDone) {
            rows.sort((a, b) -> Long.compare(a.ts, b.ts));
            boolean idle = now - lastProgressAt > IDLE_RELEASE_MS;
            int i = 0;
            for (; i < rows.size(); i++) {
                Transaction t = rows.get(i);
                boolean history = t.ts < snapshotCutoffTs;
                // caught up after this record was held: every earlier WAL row has been delivered
                boolean caughtUp = caughtUpAt > t.heldAt;
                if (!history && !idle && !caughtUp && t.ts > walProgressTs) break;
                evaluate(t, ctx, out, history);
            }
            rows = rows.subList(i, rows.size());
            held.update(rows);
        }
        if (!rows.isEmpty() && releaseTimer.value() == null) {
            long at = now + RELEASE_CHECK_MS;
            ctx.timerService().registerProcessingTimeTimer(at);
            releaseTimer.update(at);
        }
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<String> out) throws Exception {
        releaseTimer.clear();
        release(ctx, out);
    }

    /** Features (state always advances) then a signal, or a BOOTSTRAP record when stateOnly. */
    private void evaluate(Transaction t, ReadOnlyContext ctx, Collector<String> out, boolean stateOnly)
            throws Exception {
        currentOp = t.op;
        currentArrival = t.arrival;
        currentHeldMs = t.heldAt == 0 ? -1 : System.currentTimeMillis() - t.heldAt;
        Raw x = features(t);
        if (stateOnly) {
            ObjectNode r = envelope(t, "SKIPPED", "BOOTSTRAP", "-");
            r.putArray("signals").addObject().put("type", CONTRACT_SIGNAL).put("state", "NOT_EVALUATED")
             .put("reason", "history row: fills subject state only");
            provenance(r, x, null, null, null);
            out.collect(json.writeValueAsString(r));
            return;
        }
        maybeSwap(ctx.getBroadcastState(ROUTE_STATE).get("current"), activeRoute == null);
        if (activeRoute == null) {
            out.collect(notEvaluated(t, x, "no route revision warm yet"));
            return;
        }
        JsonNode route = activeRoute;

        Release target = releases.get(route.path("target").asText()).getNow(null);
        float[] f = prepare(target, x);
        float score;
        long t0 = System.nanoTime();
        try {
            score = infer(target, f);
        } catch (Exception e) {
            out.collect(notEvaluated(t, x, "inference failed: " + e.getMessage()));
            return;
        }
        double inferMs = (System.nanoTime() - t0) / 1e6;

        JsonNode th = route.path("thresholds").path(CONTRACT_SIGNAL);
        if (th.isMissingNode() || th.isNull()) th = target.thresholds;
        double uncertain = th.path("uncertain").asDouble();
        double active = th.path("active").asDouble();
        String state = score >= active ? "ACTIVE" : score >= uncertain ? "UNCERTAIN" : "INACTIVE";
        String summary = switch (state) {
            case "ACTIVE" -> "SIGNALED";
            case "UNCERTAIN" -> "UNCERTAIN";
            default -> "CLEAR";
        };

        ObjectNode result = envelope(t, "COMPLETED", summary, target.id);
        ArrayNode evidence = evidence(target, f);
        ObjectNode signal = result.putArray("signals").addObject();
        signal.put("type", CONTRACT_SIGNAL).put("state", state).put("value", round(score))
              .put("value_kind", "probability");
        signal.putObject("thresholds").put("uncertain", uncertain).put("active", active);
        ArrayNode refs = signal.putArray("evidence_refs");
        evidence.forEach(e -> refs.add(e.path("id").asText()));
        JsonNode top = evidence.get(0);
        signal.putObject("explanation").put("key", "core.anomaly.feature_deviation")
              .putObject("params").put("feature", top.path("name").asText())
              .put("value", top.path("value").asDouble());
        signal.putObject("source").put("node", NODE).put("release", target.id).put("role", "active");
        result.set("evidence", evidence);

        ObjectNode prov = provenance(result, x, f, route, target);
        if (route.hasNonNull("shadow")) {
            Release shadow = releases.get(route.get("shadow").asText()).getNow(null);
            prov.putArray("shadow").addObject().put("release", shadow.id)
                .putObject("value").put(CONTRACT_SIGNAL, round(infer(shadow, prepare(shadow, x))));
        }
        prov.putObject("timings_ms").put("infer", Math.round(inferMs * 1000) / 1000.0);
        out.collect(json.writeValueAsString(result));
    }

    // ---------------------------------------------------------------- contract helpers

    private ObjectNode envelope(Transaction t, String status, String summary, String releaseId) throws Exception {
        ObjectNode r = json.createObjectNode();
        r.put("contract_version", "1.0");
        r.put("evaluation_id", evaluationId(t, releaseId));
        r.put("record_id", "txn-" + t.seq);
        r.putObject("subject").put("key", "account_id").put("value", t.accountId);
        r.put("occurred_at", Instant.ofEpochMilli(t.ts).toString());
        r.put("evaluated_at", Instant.now().toString());
        r.put("status", status);
        r.put("summary", summary);
        r.putObject("_truth").put("injected", t.injected);   // spike-only ground truth for analyze.py
        return r;
    }

    private ObjectNode provenance(ObjectNode result, Raw x, float[] f, JsonNode route, Release rel) {
        ObjectNode p = result.putObject("provenance");
        p.put("engine_version", "spike-0.1");
        p.putObject("pipeline").put("id", PIPELINE).put("node", NODE).put("subtask", subtask());
        if (route != null) {
            p.putObject("route").put("name", route.path("route").asText())
             .put("revision", route.path("revision").asLong());
        }
        if (rel != null) {
            p.putObject("release").put("id", rel.id).put("artifact_hash", "sha256:" + rel.sha256);
            p.put("assessment", rel.assessment);
            p.put("dataset_version", rel.datasetVersion);
        }
        ObjectNode feats = p.putObject("features");   // the exact values the model saw
        if (f != null) {
            for (int i = 0; i < f.length; i++) feats.put(CONTRACT_FEATURES.get(i), round(f[i]));
        } else {
            feats.put("amount", round(x.amount()));
        }
        ObjectNode st = p.putObject("subject_state").put("history", x.cold() ? "cold" : "warm");
        if (x.cold()) st.putArray("imputed").add("prev_amount").add("secs_since_prev");
        if (x.outOfOrder()) st.put("out_of_order", true);
        if (currentOp != null) {
            ObjectNode src = p.putObject("source").put("op", currentOp).put("arrival", currentArrival);
            if (currentHeldMs >= 0) src.put("held_ms", currentHeldMs);
        }
        return p;
    }

    /** Top-2 features by robust deviation from the release's training baseline. */
    private ArrayNode evidence(Release r, float[] f) {
        record Dev(String name, double value, double median, double p95, double z) {}
        List<Dev> devs = new ArrayList<>();
        for (int i = 0; i < f.length; i++) {
            String name = r.features.get(i);
            double med = r.baseline.path(name).path("median").asDouble();
            double p95 = r.baseline.path(name).path("p95").asDouble();
            double z = Math.abs(f[i] - med) / Math.max(1e-6, Math.abs(p95 - med));
            devs.add(new Dev(name, f[i], med, p95, z));
        }
        devs.sort((a, b) -> Double.compare(b.z, a.z));
        ArrayNode arr = json.createArrayNode();
        for (int i = 0; i < 2; i++) {
            Dev d = devs.get(i);
            ObjectNode e = arr.addObject();
            e.put("id", "e" + (i + 1)).put("kind", "feature").put("name", d.name).put("value", round(d.value));
            e.putObject("baseline").put("median", d.median).put("p95", d.p95);
            e.put("deviation", round(d.z)).put("source", r.id);
        }
        return arr;
    }

    private String notEvaluated(Transaction t, Raw x, String reason) throws Exception {
        ObjectNode r = envelope(t, "FAILED", "UNSCORED", "-");
        r.putArray("signals").addObject().put("type", CONTRACT_SIGNAL).put("state", "NOT_EVALUATED")
         .put("reason", reason);
        provenance(r, x, null, null, null);
        return json.writeValueAsString(r);
    }

    private static String sha256(byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    private static String evaluationId(Transaction t, String releaseId) throws Exception {
        String key = PIPELINE + "|" + NODE + "|txn-" + t.seq + "|" + releaseId;
        byte[] h = MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
        return "ev_" + HexFormat.of().formatHex(h, 0, 8);
    }

    private static double round(double v) { return Math.round(v * 10_000) / 10_000.0; }
}
