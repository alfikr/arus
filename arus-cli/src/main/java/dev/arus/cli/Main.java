package dev.arus.cli;

import dev.arus.compiler.Compiler;
import dev.arus.compiler.PipelineDef;
import dev.arus.compiler.PluginRegistry;
import dev.arus.compiler.SecretResolver;
import dev.arus.spi.Problem;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * <pre>
 * arus validate &lt;pipeline.yaml&gt; [--catalog FILE]
 * arus run &lt;pipeline.yaml&gt; [--catalog FILE] [--checkpoints DIR] [--restore PATH|latest] [--parallelism N]
 * arus plugins
 * arus keygen                  key secret for protect.key (spec §5.10), on stdout
 * </pre>
 * {@code --catalog} names the schema catalog with the protection marks of the source tables (table → column →
 * mode); the control plane owns it from M4.
 * {@code run} executes on a local Flink MiniCluster in this JVM. Checkpoints are retained when the process
 * ends, so a later {@code run --restore latest} continues where it stopped, also with another parallelism.
 */
public final class Main {
    static {
        // Spec §5.10 Runtime: DRBG as the default SecureRandom. The SUN provider picks NativePRNG unless the seed
        // source differs from the literal /dev/urandom; this must happen before the provider initializes.
        if (System.getProperty("java.security.egd") == null) System.setProperty("java.security.egd", "file:/dev/./urandom");
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) usage();
        int code;
        try {
            code = switch (args[0]) {
                case "validate" -> validate(args);
                case "run" -> run(args);
                case "plugins" -> plugins();
                case "keygen" -> {
                    System.out.println(dev.arus.runtime.protect.Keyring.generate());
                    yield 0;
                }
                default -> usage();
            };
        } catch (IllegalArgumentException | java.io.UncheckedIOException e) {
            // configuration mistakes (unknown keys, unset secrets, bad durations): one line, no stack trace
            System.err.println("arus: " + e.getMessage());
            code = 1;
        }
        System.exit(code);
    }

    static int usage() {
        System.err.println("usage: arus validate <pipeline.yaml> [--catalog FILE]\n"
                + "       arus run <pipeline.yaml> [--catalog FILE] [--checkpoints DIR] [--restore PATH|latest] [--parallelism N]\n"
                + "       arus plugins\n"
                + "       arus keygen");
        System.exit(2);
        return 2;
    }

    static String arg(String[] a, int i) { return i < a.length ? a[i] : String.valueOf(usage()); }

    static String opt(String[] a, String name, String dflt) {
        for (int i = 0; i < a.length - 1; i++) if (a[i].equals(name)) return a[i + 1];
        return dflt;
    }

    static Compiler compiler(String[] args) throws IOException {
        String catalog = opt(args, "--catalog", null);
        java.util.Map<String, java.util.Map<String, dev.arus.runtime.protect.ProtectPlan.Rule>> marks = java.util.Map.of();
        if (catalog != null) {
            java.util.Map<String, Object> yaml = new com.fasterxml.jackson.databind.ObjectMapper(
                    new com.fasterxml.jackson.dataformat.yaml.YAMLFactory()).readValue(Path.of(catalog).toFile(),
                    new com.fasterxml.jackson.core.type.TypeReference<java.util.LinkedHashMap<String, Object>>() {});
            marks = dev.arus.runtime.protect.ProtectPlan.catalog(yaml == null ? java.util.Map.of() : yaml);
        }
        return new Compiler(PluginRegistry.discover(Main.class.getClassLoader()), new SecretResolver(), marks);
    }

    static int plugins() {
        PluginRegistry.discover(Main.class.getClassLoader()).all().forEach((ref, i) ->
                System.out.println(ref + "  " + i.descriptor().kind().name().toLowerCase() + "  type " + i.descriptor().nodeType()));
        return 0;
    }

    static Compiler.Compilation compile(PipelineDef def, String[] args) throws IOException {
        Compiler.Compilation c = compiler(args).compile(def);
        for (Problem p : c.problems()) System.err.println(p);
        return c;
    }

    static int validate(String[] args) throws IOException {
        PipelineDef def = PipelineDef.load(Path.of(arg(args, 1)));
        Compiler.Compilation c = compile(def, args);
        if (c.hasErrors()) return 1;
        System.out.println(def.ref() + ": ok, " + c.schema().tables().size() + " table(s): "
                + c.schema().tables().stream().map(t -> t.name() + " " + t.primaryKey()).toList());
        for (var t : c.schema().tables())
            for (var f : t.fields())
                if (f.isProtected())
                    System.out.println("  protected " + t.name() + "." + f.name() + ": " + f.protection().mode().name().toLowerCase()
                            + (c.sinkSchema().table(t.name()).field(f.name()).isProtected() ? "" : ", decrypted at the sink"));
        return 0;
    }

    static int run(String[] args) throws Exception {
        PipelineDef def = PipelineDef.load(Path.of(arg(args, 1)));
        String par = opt(args, "--parallelism", null);
        if (par != null)
            def = new PipelineDef(def.name(), def.version(),
                    new PipelineDef.Runtime(Integer.parseInt(par), def.runtime().checkpointInterval()),
                    def.source(), def.sink(), def.nodes());
        Compiler.Compilation c = compile(def, args);
        if (c.hasErrors()) return 1;

        Path checkpoints = Path.of(opt(args, "--checkpoints", "checkpoints/" + def.name())).toAbsolutePath();
        Files.createDirectories(checkpoints);
        String restore = opt(args, "--restore", null);
        if ("latest".equals(restore)) {
            Path latest = latestCheckpoint(checkpoints);
            if (latest == null) {
                System.err.println("no completed checkpoint under " + checkpoints);
                return 1;
            }
            restore = latest.toString();
        }

        Configuration conf = new Configuration();
        conf.setString("execution.checkpointing.interval", def.runtime().checkpointInterval().toMillis() + "ms");
        conf.setString("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION");
        conf.setString("execution.checkpointing.num-retained", "3");
        conf.setString("state.checkpoints.dir", checkpoints.toUri().toString());
        conf.setString("parallelism.default", String.valueOf(def.runtime().parallelism()));
        conf.setString("taskmanager.numberOfTaskSlots", String.valueOf(Math.max(4, def.runtime().parallelism() + 1)));
        conf.setString("restart-strategy.type", "fixed-delay");
        conf.setString("restart-strategy.fixed-delay.attempts", "5");
        conf.setString("restart-strategy.fixed-delay.delay", "2s");
        if (restore != null) conf.setString("execution.state-recovery.path", restore);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        c.build(env);
        JobClient job = env.executeAsync(def.ref());
        System.out.println("arus: " + def.ref() + " running as job " + job.getJobID() + ", parallelism "
                + def.runtime().parallelism() + (restore != null ? ", restored from " + restore : "")
                + "; checkpoints in " + checkpoints);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> job.cancel()));
        job.getJobExecutionResult().get();
        return 0;
    }

    /** Newest {@code chk-N} with a {@code _metadata} file, across all jobs under the directory. */
    static Path latestCheckpoint(Path dir) throws IOException {
        List<Path> done = new ArrayList<>();
        try (Stream<Path> s = Files.walk(dir, 3)) {
            s.filter(p -> p.getFileName().toString().equals("_metadata")).forEach(p -> done.add(p.getParent()));
        }
        return done.stream().max(Comparator.comparingLong(p -> {
            try {
                return Files.getLastModifiedTime(p.resolve("_metadata")).toMillis();
            } catch (IOException e) {
                return 0L;
            }
        })).orElse(null);
    }
}
