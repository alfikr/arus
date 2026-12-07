package arus.spike.laya;

import ai.djl.huggingface.tokenizers.Encoding;
import ai.djl.huggingface.tokenizers.HuggingFaceTokenizer;
import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtSession;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Laya as the context selector of spec §5.9, run the way an Arus operator would run it:
 * record text -> Python-compatible state JSON -> tokenizer -> precomputed head + state -> ONNX Runtime.
 *
 *   java -jar target/laya-onnx-spike.jar <out dir> <checkpoint dir> [onnx file]
 */
public final class Main {
    static final ObjectMapper JSON = new ObjectMapper();

    // precomputed at "compile time" by py/dump_head.py
    static long[] head;
    static long[] markers;
    static int maxLen, sepId, qtype;
    static String maskToken;
    static String[] labels;
    static HuggingFaceTokenizer tok;

    public static void main(String[] args) throws Exception {
        Path out = Path.of(args[0]), ckpt = Path.of(args[1]);
        Path onnx = args.length > 2 ? Path.of(args[2]) : out.resolve("laya.onnx");
        JsonNode h = JSON.readTree(out.resolve("head.json").toFile());
        head = longs(h.get("head_ids"));
        markers = longs(h.get("markers"));
        maxLen = h.get("max_len").asInt();
        sepId = h.get("sep_id").asInt();
        qtype = h.get("qtype").asInt();
        maskToken = h.get("mask_token").asText();
        labels = JSON.convertValue(h.get("labels"), String[].class);

        long t0 = System.nanoTime();
        tok = HuggingFaceTokenizer.builder()
                .optTokenizerPath(ckpt.resolve("tokenizer/tokenizer.json"))
                .optAddSpecialTokens(false).optTruncation(false).optPadding(false)
                .build();
        System.out.printf("tokenizer loaded in %d ms%n", (System.nanoTime() - t0) / 1_000_000);

        checkTokenizer(out);

        OrtEnvironment env = OrtEnvironment.getEnvironment();
        long rss0 = rssMiB();
        t0 = System.nanoTime();
        OrtSession s1 = session(env, onnx, 1);
        System.out.printf("%nsession loaded in %.1f s, RSS +%d MiB (graph %d MiB on disk)%n",
                (System.nanoTime() - t0) / 1e9, rssMiB() - rss0, Files.size(onnx) >> 20);

        checkParity(out, s1);
        latency(out, env, onnx, s1);
        throughput(out, s1);
        batched(out, env, onnx);
        long rss1 = rssMiB();
        OrtSession s2 = session(env, onnx, 1);
        System.out.printf("%na second session in the same JVM: RSS +%d MiB%n", rssMiB() - rss1);
        s2.close();
        s1.close();
    }

    // ------------------------------------------------------------------ input building

    /** The per-record half of laya.common.build_sequence: state ids after the precomputed head. */
    static long[] sequence(String text) {
        Map<String, String> state = new LinkedHashMap<>();
        state.put("text", text);
        long[] st = stateIds(PyJson.dumps(state));
        int room = Math.max(0, maxLen - head.length - 1);
        int used = Math.min(room, st.length);
        long[] seq = Arrays.copyOf(head, Math.min(maxLen, head.length + used + 1));
        System.arraycopy(st, 0, seq, head.length, Math.min(used, seq.length - head.length));
        if (head.length + used < maxLen) seq[head.length + used] = sepId;
        return seq;
    }

    static long[] stateIds(String serialized) {
        Encoding e = tok.encode(serialized.replace(maskToken, " "));
        return e.getIds();
    }

    static void checkTokenizer(Path out) throws Exception {
        JsonNode cases = JSON.readTree(out.resolve("tokenizer_cases.json").toFile());
        int ser = 0, ids = 0, seq = 0, n = cases.size();
        List<String> bad = new ArrayList<>();
        for (JsonNode c : cases) {
            Map<String, String> state = new LinkedHashMap<>();
            state.put("text", c.get("text").asText());
            String s = PyJson.dumps(state);
            boolean okSer = s.equals(c.get("serialized").asText());
            boolean okIds = Arrays.equals(stateIds(c.get("serialized").asText()), longs(c.get("state_ids")));
            boolean okSeq = Arrays.equals(sequence(c.get("text").asText()), longs(c.get("sequence")));
            ser += okSer ? 1 : 0;
            ids += okIds ? 1 : 0;
            seq += okSeq ? 1 : 0;
            if (!(okSer && okIds && okSeq)) {
                String t = c.get("text").asText();
                bad.add((okSer ? "" : "json ") + (okIds ? "" : "ids ") + (okSeq ? "" : "seq ")
                        + JSON.writeValueAsString(t.substring(0, Math.min(50, t.length()))));
            }
        }
        System.out.printf("%n== input parity with Python (%d states incl. quotes, control chars, emoji, <mask>, scripts)%n", n);
        System.out.printf("  state JSON identical: %d/%d   tokenizer ids identical: %d/%d   full sequence identical: %d/%d%n",
                ser, n, ids, n, seq, n);
        for (String b : bad) System.out.println("  MISMATCH " + b);
    }

    // ------------------------------------------------------------------ inference

    static OrtSession session(OrtEnvironment env, Path onnx, int threads) throws Exception {
        OrtSession.SessionOptions o = new OrtSession.SessionOptions();
        o.setOptimizationLevel(OrtSession.SessionOptions.OptLevel.ALL_OPT);
        o.setIntraOpNumThreads(threads);
        o.setInterOpNumThreads(1);
        return env.createSession(onnx.toString(), o);
    }

    /** Logits of the question's options for one record. */
    static float[] run(OrtSession s, long[] seq) throws Exception {
        OrtEnvironment env = OrtEnvironment.getEnvironment();
        long[] att = new long[seq.length];
        Arrays.fill(att, 1);
        boolean[] mm = new boolean[markers.length];
        Arrays.fill(mm, true);
        Map<String, OnnxTensor> in = new LinkedHashMap<>();
        try {
            in.put("input_ids", OnnxTensor.createTensor(env, new long[][] {seq}));
            in.put("attention_mask", OnnxTensor.createTensor(env, new long[][] {att}));
            in.put("marker_pos", OnnxTensor.createTensor(env, new long[][] {markers}));
            in.put("marker_mask", OnnxTensor.createTensor(env, new boolean[][] {mm}));
            in.put("qtype", OnnxTensor.createTensor(env, new long[] {qtype}));
            try (OrtSession.Result r = s.run(in, java.util.Set.of("logits"))) {
                return ((float[][]) r.get(0).getValue())[0];
            }
        } finally {
            for (OnnxTensor t : in.values()) t.close();
        }
    }

    static int argmax(float[] z) {
        int a = 0;
        for (int i = 1; i < z.length; i++) if (z[i] > z[a]) a = i;
        return a;
    }

    static void checkParity(Path out, OrtSession s) throws Exception {
        JsonNode rows = JSON.readTree(out.resolve("inputs.json").toFile());
        double worst = 0;
        int agree = 0, correct = 0, sameInput = 0;
        for (JsonNode r : rows) {
            long[] seq = sequence(r.get("text").asText());
            sameInput += Arrays.equals(seq, longs(r.get("input_ids"))) ? 1 : 0;
            float[] z = run(s, seq);
            double[] t = JSON.convertValue(r.get("torch_logits"), double[].class);
            int ta = 0;
            for (int i = 0; i < t.length; i++) {
                worst = Math.max(worst, Math.abs(z[i] - t[i]));
                if (t[i] > t[ta]) ta = i;
            }
            agree += argmax(z) == ta ? 1 : 0;
            correct += labels[argmax(z)].equals(r.get("label").asText()) ? 1 : 0;
        }
        System.out.printf("%n== ONNX Runtime Java vs PyTorch (%d records)%n", rows.size());
        System.out.printf("  input built in Java = input built in Python: %d/%d%n", sameInput, rows.size());
        System.out.printf("  argmax equal: %d/%d   max |logit diff| %.2e   correct context: %d/%d%n",
                agree, rows.size(), worst, correct, rows.size());
    }

    // ------------------------------------------------------------------ latency and throughput

    static List<String> texts(Path out, boolean longOnes) throws Exception {
        List<String> t = new ArrayList<>();
        for (JsonNode r : JSON.readTree(out.resolve("inputs.json").toFile())) {
            boolean isLong = r.get("input_ids").size() >= 128;
            if (isLong == longOnes) t.add(r.get("text").asText());
        }
        return t;
    }

    static void latency(Path out, OrtEnvironment env, Path onnx, OrtSession s1) throws Exception {
        List<String> shortT = texts(out, false), longT = texts(out, true);
        System.out.println("\n== latency per record, one thread calling (ms; serialize + tokenize + infer)");
        // tokenization alone
        int n = 20_000;
        long t0 = System.nanoTime();
        for (int i = 0; i < n; i++) sequence(shortT.get(i % shortT.size()));
        System.out.printf("  input building alone (JSON + tokenizer + head): %.1f us per record%n",
                (System.nanoTime() - t0) / 1e3 / n);
        for (int threads : new int[] {1, 4}) {
            OrtSession s = threads == 1 ? s1 : session(env, onnx, threads);
            for (String name : new String[] {"short (~105 tok)", "long (250-490 tok)"}) {
                List<String> ts = name.startsWith("short") ? shortT : longT;
                for (int i = 0; i < 5; i++) run(s, sequence(ts.get(i % ts.size())));
                int iters = name.startsWith("short") ? 200 : 60;
                double[] ms = new double[iters];
                for (int i = 0; i < iters; i++) {
                    long a = System.nanoTime();
                    run(s, sequence(ts.get(i % ts.size())));
                    ms[i] = (System.nanoTime() - a) / 1e6;
                }
                Arrays.sort(ms);
                System.out.printf(Locale.ROOT, "  intra-op %d thr, %-18s p50 %7.1f   p99 %7.1f%n",
                        threads, name, ms[iters / 2], ms[(int) (iters * 0.99)]);
            }
            if (s != s1) s.close();
        }
    }

    /** One shared session (intra-op 1), called from N threads: what N operator subtasks in one JVM get. */
    static void throughput(Path out, OrtSession s) throws Exception {
        List<String> shortT = texts(out, false);
        int cores = Runtime.getRuntime().availableProcessors();
        System.out.printf("%n== throughput, one shared session (intra-op 1), short records, %d cores%n", cores);
        for (int threads : new int[] {1, 4, 8, 16}) {
            if (threads > cores) break;
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            AtomicLong done = new AtomicLong();
            long seconds = 8, end = System.nanoTime() + seconds * 1_000_000_000L;
            List<Future<?>> fs = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int off = t;
                fs.add(pool.submit(() -> {
                    int i = off;
                    while (System.nanoTime() < end) {
                        run(s, sequence(shortT.get(i++ % shortT.size())));
                        done.incrementAndGet();
                    }
                    return null;
                }));
            }
            for (Future<?> f : fs) f.get();
            pool.shutdown();
            System.out.printf(Locale.ROOT, "  %2d threads: %6.1f records/s%n", threads, done.get() / (double) seconds);
        }
    }

    /** Micro-batches: B records padded into one run, one session using every core. */
    static void batched(Path out, OrtEnvironment env, Path onnx) throws Exception {
        List<String> shortT = texts(out, false);
        int cores = Runtime.getRuntime().availableProcessors();
        System.out.printf("%n== micro-batch, one session (intra-op %d), short records%n", cores);
        try (OrtSession s = session(env, onnx, cores)) {
            for (int b : new int[] {1, 4, 8, 16, 32, 64}) {
                long[][] seqs = new long[b][];
                for (int i = 0; i < b; i++) seqs[i] = sequence(shortT.get(i % shortT.size()));
                runBatch(s, seqs);
                int iters = Math.max(3, 96 / b);
                long a = System.nanoTime();
                for (int i = 0; i < iters; i++) {
                    for (int j = 0; j < b; j++) seqs[j] = sequence(shortT.get((i * b + j) % shortT.size()));
                    runBatch(s, seqs);
                }
                double msPerBatch = (System.nanoTime() - a) / 1e6 / iters;
                System.out.printf(Locale.ROOT, "  batch %2d: %7.1f ms per batch, %6.1f records/s%n",
                        b, msPerBatch, b * 1000 / msPerBatch);
            }
        }
    }

    /** Right-padded batch, as laya.common.collate_items builds it. */
    static float[][] runBatch(OrtSession s, long[][] seqs) throws Exception {
        OrtEnvironment env = OrtEnvironment.getEnvironment();
        int n = seqs.length, len = 0;
        for (long[] q : seqs) len = Math.max(len, q.length);
        long[][] ids = new long[n][len], att = new long[n][len], mp = new long[n][];
        boolean[][] mm = new boolean[n][markers.length];
        long[] qt = new long[n];
        for (int i = 0; i < n; i++) {
            System.arraycopy(seqs[i], 0, ids[i], 0, seqs[i].length);   // pad id is 0
            Arrays.fill(att[i], 0, seqs[i].length, 1);
            mp[i] = markers;
            Arrays.fill(mm[i], true);
            qt[i] = qtype;
        }
        Map<String, OnnxTensor> in = new LinkedHashMap<>();
        try {
            in.put("input_ids", OnnxTensor.createTensor(env, ids));
            in.put("attention_mask", OnnxTensor.createTensor(env, att));
            in.put("marker_pos", OnnxTensor.createTensor(env, mp));
            in.put("marker_mask", OnnxTensor.createTensor(env, mm));
            in.put("qtype", OnnxTensor.createTensor(env, qt));
            try (OrtSession.Result r = s.run(in, java.util.Set.of("logits"))) {
                return (float[][]) r.get(0).getValue();
            }
        } finally {
            for (OnnxTensor t : in.values()) t.close();
        }
    }

    // ------------------------------------------------------------------ helpers

    static long[] longs(JsonNode a) {
        long[] r = new long[a.size()];
        for (int i = 0; i < r.length; i++) r[i] = a.get(i).asLong();
        return r;
    }

    static long rssMiB() throws Exception {
        for (String l : Files.readAllLines(Path.of("/proc/self/status")))
            if (l.startsWith("VmRSS:")) return Long.parseLong(l.replaceAll("\\D+", "")) >> 10;
        return -1;
    }
}
