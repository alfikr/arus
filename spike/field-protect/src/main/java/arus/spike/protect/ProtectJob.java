package arus.spike.protect;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Comparator;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

/**
 * source (datagen) -> protect (chained, same operator chain as the source) -> keyBy(subject_key)
 * -> keyed state (count, last card, last email: ciphertext) -> sink-side decrypt of card -> discard.
 *
 * Modes: none (plaintext everywhere), protect (card + email randomized, nik deterministic AES-SIV
 * as subject_key), hmac (same but nik as HMAC token). While the job runs, the newest completed
 * checkpoint is copied aside and later scanned for plaintext.
 */
final class ProtectJob {
    static final long RECORDS = 3_000_000;

    static void runAll(Protector protector, Path out) throws Exception {
        System.out.println("\n== Flink job: " + String.format("%,d", RECORDS) + " records, " + Txn.SUBJECTS
                + " subjects, parallelism 2, checkpoint every 500 ms (hashmap state)");
        String[] modes = {"none", "protect", "hmac"};
        double[][] res = new double[modes.length][];
        for (int i = 0; i < modes.length; i++) {
            run(modes[i], protector, out);                         // warm-up run (JIT, class loading)
            res[i] = run(modes[i], protector, out);
        }
        System.out.printf("  %-8s %10s %12s %10s | %s%n", "mode", "seconds", "records/s", "chk KiB",
                "plaintext found in checkpoint (of 2000 sampled subjects: nik / card / email)");
        for (int i = 0; i < modes.length; i++) {
            double[] r = res[i];
            System.out.printf(Locale.ROOT, "  %-8s %10.2f %,12.0f %,10.0f | %.0f / %.0f / %.0f%n", modes[i], r[0],
                    RECORDS / r[0], r[4], r[1], r[2], r[3]);
        }
        System.out.printf(Locale.ROOT, "  overhead vs none: protect %+.0f%%, hmac %+.0f%%%n",
                (res[1][0] / res[0][0] - 1) * 100, (res[2][0] / res[0][0] - 1) * 100);
    }

    static double[] run(String mode, Protector protector, Path out) throws Exception {
        Path chk = out.resolve("chk-" + mode).toAbsolutePath(), snap = out.resolve("snap-" + mode);
        Main.deleteDir(chk);
        Main.deleteDir(snap);
        Configuration conf = new Configuration();
        conf.set(StateBackendOptions.STATE_BACKEND, "hashmap");
        conf.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, chk.toUri().toString());
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(2);
        env.enableCheckpointing(500, CheckpointingMode.EXACTLY_ONCE);

        env.fromSource(new DataGeneratorSource<>(Txn::of, RECORDS, RateLimiterStrategy.noOp(),
                        TypeInformation.of(Txn.class)), WatermarkStrategy.noWatermarks(), "datagen")
                .map(new ProtectFn(mode, protector)).name("protect")
                .keyBy(Out::getKey)
                .process(new StateFn()).name("state")
                .map(new SinkDecrypt(mode, protector)).name("sink-decrypt")
                .sinkTo(new DiscardingSink<>());

        if (mode.equals("protect")) {
            StringBuilder v = new StringBuilder();
            for (JobVertex jv : env.getStreamGraph(false).getJobGraph().getVertices()) v.append("[").append(jv.getName()).append("] ");
            System.out.println("  operator chains: " + v + "(protect runs in the source's chain)");
        }
        long t0 = System.nanoTime();
        JobClient job = env.executeAsync("field-protect " + mode);
        long lastCopied = -1;
        var result = job.getJobExecutionResult();   // the local MiniCluster stops when the job ends
        while (!result.isDone()) {
            Optional<Path> latest = newest(chk);
            if (latest.isPresent()) {
                long n = Long.parseLong(latest.get().getFileName().toString().substring(4));
                if (n != lastCopied) {
                    try { Main.copyDir(latest.get(), snap); lastCopied = n; } catch (Exception ignored) { }
                }
            }
            Thread.sleep(100);
        }
        result.get();
        double secs = (System.nanoTime() - t0) / 1e9;
        int[] found = Files.exists(snap) ? Main.scan(snap, 2000) : new int[] {-1, -1, -1, 0};
        return new double[] {secs, found[0], found[1], found[2], found[3]};
    }

    static Optional<Path> newest(Path chk) throws Exception {
        if (!Files.exists(chk)) return Optional.empty();
        try (Stream<Path> s = Files.walk(chk, 2)) {
            return s.filter(p -> p.getFileName().toString().startsWith("chk-") && Files.exists(p.resolve("_metadata")))
                    .max(Comparator.comparingLong(p -> Long.parseLong(p.getFileName().toString().substring(4))));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    static final class ProtectFn extends RichMapFunction<Txn, Out> {
        final String mode;
        final Protector protector;
        transient Protector p;

        ProtectFn(String mode, Protector protector) { this.mode = mode; this.protector = protector; }

        @Override public void open(OpenContext ctx) { p = protector.open(); }

        @Override
        public Out map(Txn t) throws Exception {
            Out o = new Out();
            o.amount = t.amount;
            o.cardBin = t.card.substring(0, 6);
            if (mode.equals("none")) {
                o.key = t.nik;
                o.card = t.card.getBytes(StandardCharsets.UTF_8);
                o.email = t.email.getBytes(StandardCharsets.UTF_8);
            } else {
                byte[] token = mode.equals("hmac") ? p.hmac("nik", t.nik) : p.deterministic("nik", t.nik);
                o.key = Base64.getEncoder().encodeToString(token);
                o.card = p.randomized("card_number", t.card);
                o.email = p.randomized("email", t.email);
            }
            return o;
        }
    }

    static final class StateFn extends KeyedProcessFunction<String, Out, Out> {
        transient ValueState<Long> count;
        transient ValueState<byte[]> lastCard, lastEmail;

        @Override
        public void open(OpenContext ctx) {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Types.LONG));
            lastCard = getRuntimeContext().getState(new ValueStateDescriptor<>("lastCard", org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
            lastEmail = getRuntimeContext().getState(new ValueStateDescriptor<>("lastEmail", org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
        }

        @Override
        public void processElement(Out o, Context ctx, Collector<Out> out) throws Exception {
            Long c = count.value();
            count.update(c == null ? 1 : c + 1);
            lastCard.update(o.card);
            lastEmail.update(o.email);
            out.collect(o);
        }
    }

    static final class SinkDecrypt extends RichMapFunction<Out, Integer> {
        final String mode;
        final Protector protector;
        transient Protector p;

        SinkDecrypt(String mode, Protector protector) { this.mode = mode; this.protector = protector; }

        @Override public void open(OpenContext ctx) { p = protector.open(); }

        @Override
        public Integer map(Out o) throws Exception {   // the jdbc sink with decrypt: [card_number]
            String card = mode.equals("none") ? new String(o.card, StandardCharsets.UTF_8)
                    : p.decryptRandomized("card_number", o.card);
            return card.length();
        }
    }
}
