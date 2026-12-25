package dev.arus.cli;

import dev.arus.compiler.Compiler;
import dev.arus.compiler.PipelineDef;
import dev.arus.compiler.SecretResolver;
import dev.arus.spi.Monitor;
import dev.arus.spi.PipelineStop;
import dev.arus.spi.ProbeResult;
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
import org.apache.flink.util.SerializedThrowable;

/**
 * <pre>
 * arus validate &lt;pipeline.yaml&gt; [--catalog FILE]
 * arus probe &lt;pipeline.yaml&gt; [--catalog FILE]       connection and prerequisites of source and sink (spec §5.7)
 * arus monitor &lt;pipeline.yaml&gt; [--catalog FILE]     one round of the source's monitors, e.g. slot lag (spec §5.6)
 * arus run &lt;pipeline.yaml&gt; [--catalog FILE] [--checkpoints DIR] [--restore PATH|latest] [--parallelism N]
 *          [--metrics-port N] [--monitor-interval SECONDS] [--events FILE] [--progress-interval SECONDS]
 *          [--progress-step PERCENT]
 * arus deploy &lt;pipeline.yaml&gt; --flink URL --checkpoints URI ...   on a Flink cluster, see {@link Cluster}
 * arus stop &lt;pipeline.yaml&gt; --flink URL
 * arus status --flink URL
 * arus plugins [--plugins DIR]
 * arus plugin check &lt;jar&gt;                       may the JAR be installed (spec §5.7)
 * arus plugin install &lt;jar&gt; [--plugins DIR]
 * arus keygen                  key secret for protect.key (spec §5.10), on stdout
 * </pre>
 * Exit codes: 0 ok, 1 invalid pipeline or failed job, 2 usage, 3 SCHEMA_CHANGED, 4 SOURCE_LOST, 5 TRUNCATED,
 * 6 REJECTED; {@code monitor} also 10 for WARN and 11 for CRITICAL, {@code status} 10 when a job restarts. {@code probe} ends with 1 when a check fails or the pipeline has an error,
 * e.g. a connector that is not installed or an unknown key. {@code monitor} ends with 1 when it could not check: a
 * connector that is not installed, an error in the source's config, or a check that failed, e.g. an unreachable
 * database.
 *
 * {@code run} also stands in for the control plane (M4) where the spec puts work outside the job: it runs the
 * source's monitors every {@code --monitor-interval} seconds and stops the pipeline with SOURCE_LOST when a monitor
 * says the source cannot continue; and under {@code schema_change: evolve} it adds new columns to the target and
 * continues from the last checkpoint with the recompiled pipeline. While a snapshot is read it reports its progress
 * every {@code --progress-interval} seconds (default 10) as event {@code arus.snapshot.progress}, at each
 * {@code --progress-step} percent (default 10), and {@code arus.snapshot.completed} at the end ({@link SnapshotWatch}).
 * Events go to stdout and, with {@code --events FILE}, as JSON lines to that file ({@link Events}).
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
            props = ArusProperties.find(args, System.getenv(), Path.of("").toAbsolutePath(), jarDir());
            code = switch (args[0]) {
                case "validate" -> validate(args);
                case "run" -> run(args);
                case "probe" -> probe(args);
                case "monitor" -> monitor(args);
                case "deploy" -> Cluster.deploy(args);
                case "stop" -> Cluster.stop(args);
                case "status" -> Cluster.status(args);
                case "plugins" -> Plugins.list(args);
                case "plugin" -> switch (arg(args, 1)) {
                    case "check" -> Plugins.check(args);
                    case "install" -> Plugins.install(args);
                    default -> usage();
                };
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

    /** The folder of arus.jar; null when run from classes. */
    static Path jarDir() {
        try {
            Path jar = Path.of(Main.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            return Files.isDirectory(jar) ? null : jar.getParent();
        } catch (Exception e) {
            return null;
        }
    }

    static int usage() {
        System.err.println("usage: arus validate <pipeline.yaml> [--catalog FILE]\n"
                + "       arus probe <pipeline.yaml> [--catalog FILE]\n"
                + "       arus monitor <pipeline.yaml> [--catalog FILE]\n"
                + "       arus run <pipeline.yaml> [--catalog FILE] [--checkpoints DIR] [--restore PATH|latest] [--parallelism N]\n"
                + "                [--metrics-port N] [--monitor-interval SECONDS] [--events FILE]\n"
                + "                [--progress-interval SECONDS] [--progress-step PERCENT]\n"
                + "                [--restart-attempts N] [--restart-max-backoff SECONDS] [--restart-reset-after SECONDS]\n"
                + "       arus deploy <pipeline.yaml> --flink URL --checkpoints URI [--savepoints URI] [--restore PATH]\n"
                + "                [--allow-non-restored-state] [--parallelism N] [--catalog FILE] [--restart-...]\n"
                + "       arus stop <pipeline.yaml> --flink URL [--savepoints URI]\n"
                + "       arus status --flink URL\n"
                + "       arus plugins [--plugins DIR]\n"
                + "       arus plugin check <jar>\n"
                + "       arus plugin install <jar> [--plugins DIR]\n"
                + "  every pipeline command also takes --plugins DIR (default: ARUS_PLUGINS, else plugins/ next to arus.jar)\n"
                + "  every command takes --config FILE (default: ARUS_CONFIG, else ./arus.properties, else next to arus.jar):\n"
                + "  options without --, for all commands or as <command>.<option>, and connector.<plugin id>.<key> defaults\n"
                + "       arus keygen");
        System.exit(2);
        return 2;
    }

    static String arg(String[] a, int i) { return i < a.length ? a[i] : String.valueOf(usage()); }

    /** {@code arus.properties} of this invocation ({@link ArusProperties}). */
    static ArusProperties props = ArusProperties.NONE;

    /** The option on the command line, else in {@code arus.properties} (for this command, then for all), else dflt. */
    static String opt(String[] a, String name, String dflt) {
        String v = line(a, name);
        if (v != null) return v;
        v = a.length == 0 ? null : props.option(a[0], name.substring(2));
        return v != null ? v : dflt;
    }

    /** As {@link #opt}, with an environment variable between the command line and the file. */
    static String optEnv(String[] a, String name, String env) {
        String v = line(a, name);
        if (v != null) return v;
        v = System.getenv(env);
        return v != null ? v : opt(a, name, null);
    }

    /** The option on the command line only. */
    static String line(String[] a, String name) {
        for (int i = 0; i < a.length - 1; i++) if (a[i].equals(name)) return a[i + 1];
        return null;
    }

    /** Plugins of the pipeline compiled last; their JARs are the job's user JARs. */
    static Plugins.Loaded loaded;

    static Compiler compiler(String[] args, PipelineDef def) throws IOException {
        String catalog = opt(args, "--catalog", null);
        java.util.Map<String, java.util.Map<String, dev.arus.runtime.protect.ProtectPlan.Rule>> marks = java.util.Map.of();
        if (catalog != null) {
            java.util.Map<String, Object> yaml = new com.fasterxml.jackson.databind.ObjectMapper(
                    new com.fasterxml.jackson.dataformat.yaml.YAMLFactory()).readValue(Path.of(catalog).toFile(),
                    new com.fasterxml.jackson.core.type.TypeReference<java.util.LinkedHashMap<String, Object>>() {});
            marks = dev.arus.runtime.protect.ProtectPlan.catalog(yaml == null ? java.util.Map.of() : yaml);
        }
        loaded = Plugins.load(Plugins.dir(args), java.util.Arrays.asList(def.source().connector(), def.sink().connector()));
        // libraries inside plugins may look classes up through the context classloader, as they do in a Flink task
        Thread.currentThread().setContextClassLoader(loaded.loader());
        for (String k : props.unknownConnectors(loaded.registry().all().values().stream()
                .map(i -> i.descriptor().id()).collect(java.util.stream.Collectors.toSet())))
            System.err.println("WARNING " + props + ": " + k + " names no installed plugin");
        ArusProperties file = props;
        return new Compiler(loaded.registry(), new SecretResolver(), marks).defaults(new Compiler.ConnectorDefaults() {
            @Override public java.util.Map<String, Object> of(String id) { return file.connectorDefaults(id); }
            @Override public String origin() { return file.toString(); }
        });
    }

    static Compiler.Compilation compile(PipelineDef def, String[] args) throws IOException {
        Compiler.Compilation c = compiler(args, def).compile(def);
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

    static final int SCHEMA_CHANGED = 3, SOURCE_LOST = 4, TRUNCATED = 5, REJECTED = 6, MONITOR_WARN = 10, MONITOR_CRITICAL = 11;

    static int probe(String[] args) throws IOException {
        PipelineDef def = PipelineDef.load(Path.of(arg(args, 1)));
        Compiler.Compilation c = compiler(args, def).compile(def);
        for (Problem p : c.problems()) System.err.println(p);
        // an error (a connector not installed, a refused config key, a missing target table) is no pass: the pipeline
        // cannot start, and a connector that is not installed was not probed at all
        boolean ok = !c.hasErrors();
        for (var e : c.probe().entrySet()) {
            for (ProbeResult.Check ch : e.getValue().checks())
                System.out.printf("%-5s %s %s: %s%n", ch.status(), e.getKey(), ch.name(), ch.detail());
            ok &= e.getValue().ok();
        }
        return ok ? 0 : 1;
    }

    static int monitor(String[] args) throws Exception {
        PipelineDef def = PipelineDef.load(Path.of(arg(args, 1)));
        Compiler.Compilation c = compiler(args, def).compile(def);
        if (!c.connectorsResolved()) {   // no monitor could be built: say why, and do not report OK by silence
            for (Problem p : c.problems()) System.err.println(p);
            return 1;
        }
        // Errors in the source's config (a misspelt slot threshold falls back to its default, a dropped table) are
        // reported, and the monitors still run: the slot lag matters most when the source is in trouble.
        // Problems elsewhere, e.g. a missing target table, do not touch the source's monitors.
        List<Problem> sourceErrors = c.problems().stream().filter(p -> p.severity() == Problem.Severity.ERROR
                && (p.path().equals("source") || p.path().startsWith("source."))).toList();
        for (Problem p : sourceErrors) System.err.println(p);
        // the worst outcome wins: LOST, then a check that could not run, then CRITICAL, then WARN
        int code = 0, rank = 0;
        for (Monitor m : c.monitors()) {
            int c2, r2;
            try (m) {
                Monitor.Result r = m.check();
                System.out.println(r.level() + " " + m.name() + ": " + r.detail() + " " + r.metrics());
                c2 = switch (r.level()) {
                    case OK, ABSENT -> 0;
                    case WARN -> MONITOR_WARN;
                    case CRITICAL -> MONITOR_CRITICAL;
                    case LOST -> SOURCE_LOST;
                };
                r2 = switch (r.level()) { case OK, ABSENT -> 0; case WARN -> 1; case CRITICAL -> 2; case LOST -> 4; };
            } catch (Exception e) {
                // e.g. the database is unreachable: nothing is known about the source, which is no OK
                System.out.println("ERROR " + m.name() + ": " + rootMessage(e));
                c2 = 1;
                r2 = 3;
            }
            if (r2 > rank) {
                rank = r2;
                code = c2;
            }
        }
        return code == 0 && !sourceErrors.isEmpty() ? 1 : code;
    }

    static PipelineDef withParallelism(PipelineDef def, String[] args) {
        String par = opt(args, "--parallelism", null);
        if (par == null) return def;
        return new PipelineDef(def.name(), def.version(),
                new PipelineDef.Runtime(Integer.parseInt(par), def.runtime().checkpointInterval()),
                def.source(), def.sink(), def.nodes());
    }

    /**
     * Restarts of a job after a failure, Flink's {@code exponential-delay}: the first after 2 s, each next one twice as
     * late up to {@code maxBackoff}. A job that runs {@code resetAfter} without failing starts over, with the delay and
     * the count of attempts; so short outages days apart do not add up, and only {@code attempts} failures in a row
     * end the job. Failures that a restart cannot help ({@link PipelineStop}) end it at once.
     */
    record Restarts(int attempts, long maxBackoffSeconds, long resetAfterSeconds) {
        static final Restarts DEFAULT = new Restarts(10, 120, 600);

        static Restarts of(String[] args) {
            Restarts r = new Restarts(
                    Integer.parseInt(opt(args, "--restart-attempts", String.valueOf(DEFAULT.attempts))),
                    Long.parseLong(opt(args, "--restart-max-backoff", String.valueOf(DEFAULT.maxBackoffSeconds))),
                    Long.parseLong(opt(args, "--restart-reset-after", String.valueOf(DEFAULT.resetAfterSeconds))));
            if (r.attempts < 0) throw new IllegalArgumentException("--restart-attempts must not be negative");
            if (r.maxBackoffSeconds < 2) throw new IllegalArgumentException("--restart-max-backoff must be at least 2 seconds");
            if (r.resetAfterSeconds <= r.maxBackoffSeconds)
                throw new IllegalArgumentException("--restart-reset-after must be longer than --restart-max-backoff");
            return r;
        }

        void apply(Configuration conf) {
            if (attempts == 0) {
                conf.setString("restart-strategy.type", "none");
                return;
            }
            conf.setString("restart-strategy.type", "exponential-delay");
            conf.setString("restart-strategy.exponential-delay.initial-backoff", "2s");
            conf.setString("restart-strategy.exponential-delay.backoff-multiplier", "2.0");
            conf.setString("restart-strategy.exponential-delay.max-backoff", maxBackoffSeconds + "s");
            conf.setString("restart-strategy.exponential-delay.reset-backoff-threshold", resetAfterSeconds + "s");
            conf.setString("restart-strategy.exponential-delay.jitter-factor", "0.1");
            conf.setString("restart-strategy.exponential-delay.attempts-before-reset-backoff", String.valueOf(attempts));
        }
    }

    /** Checkpointing and restarts of a pipeline's job, the same locally and on a cluster. */
    static void jobConfig(Configuration conf, PipelineDef def, String checkpointsUri, Restarts restarts) {
        conf.setString("execution.checkpointing.interval", def.runtime().checkpointInterval().toMillis() + "ms");
        conf.setString("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION");
        conf.setString("execution.checkpointing.num-retained", "3");
        conf.setString("state.checkpoints.dir", checkpointsUri);
        conf.setString("parallelism.default", String.valueOf(def.runtime().parallelism()));
        restarts.apply(conf);
    }

    static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) t = t.getCause();
        return t.getClass().getSimpleName() + ": " + t.getMessage();
    }

    static int run(String[] args) throws Exception {
        PipelineDef def = withParallelism(PipelineDef.load(Path.of(arg(args, 1))), args);
        Compiler.Compilation c = compile(def, args);
        if (c.hasErrors()) return 1;

        // on the command line: this pipeline's folder; in arus.properties: the folder of all pipelines
        String cpLine = line(args, "--checkpoints"), cpFile = cpLine != null ? null : props.option("run", "checkpoints");
        Path checkpoints = (cpLine != null ? Path.of(cpLine) : cpFile != null ? Path.of(cpFile).resolve(def.name())
                : Path.of("checkpoints", def.name())).toAbsolutePath();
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
        long monitorEvery = Long.parseLong(opt(args, "--monitor-interval", "30")) * 1000L;
        String metricsPort = opt(args, "--metrics-port", null);
        long progressEvery = Long.parseLong(opt(args, "--progress-interval", "10")) * 1000L;
        double progressStep = Double.parseDouble(opt(args, "--progress-step", "10"));
        if (progressEvery <= 0 || !(progressStep > 0 && progressStep <= 100))
            throw new IllegalArgumentException("--progress-interval must be positive and --progress-step in (0, 100]");
        String eventsFile = opt(args, "--events", null);
        try (Events events = new Events(def.ref(), eventsFile == null ? null : Path.of(eventsFile))) {
            return run(def, args, c, checkpoints, restore, monitorEvery, metricsPort, progressEvery, progressStep, events);
        }
    }

    static int run(PipelineDef def, String[] args, Compiler.Compilation c, Path checkpoints, String restore, long monitorEvery,
                   String metricsPort, long progressEvery, double progressStep, Events events) throws Exception {

        Path tmp = RunTmp.create();
        while (true) {
            Integer lost = checkSourceBeforeStart(c, restore != null);
            if (lost != null) return lost;
            Configuration conf = new Configuration();
            // per process, so what a killed process leaves (Flink's RPC jar) is removed by the next run (RunTmp)
            conf.setString("io.tmp.dirs", tmp.toString());
            jobConfig(conf, def, checkpoints.toUri().toString(), Restarts.of(args));
            conf.setString("taskmanager.numberOfTaskSlots", String.valueOf(Math.max(4, def.runtime().parallelism() + 1)));
            if (metricsPort != null) {
                conf.setString("metrics.reporter.prom.factory.class", "org.apache.flink.metrics.prometheus.PrometheusReporterFactory");
                conf.setString("metrics.reporter.prom.port", metricsPort);
            }
            if (restore != null) conf.setString("execution.state-recovery.path", restore);
            // the local cluster's REST API, on loopback only, for the snapshot progress (SnapshotWatch)
            int restPort = freePort();
            conf.setString("rest.bind-address", "127.0.0.1");
            conf.setString("rest.address", "127.0.0.1");
            conf.setString("rest.bind-port", String.valueOf(restPort));
            // the pipeline's plugins are the job's user JARs, loaded child-first in one classloader per job
            conf.set(org.apache.flink.configuration.PipelineOptions.JARS,
                    loaded.jars().stream().map(p -> Plugins.url(p).toString()).toList());

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
            c.build(env);
            JobClient job = env.executeAsync(def.ref());
            System.out.println("arus: " + def.ref() + " running as job " + job.getJobID() + ", parallelism "
                    + def.runtime().parallelism() + (restore != null ? ", restored from " + restore : "")
                    + "; checkpoints in " + checkpoints + (metricsPort != null ? "; metrics on port " + metricsPort : ""));
            Thread hook = new Thread(job::cancel);
            Runtime.getRuntime().addShutdownHook(hook);
            SourceWatch watch = new SourceWatch(c.monitors(), monitorEvery, job, events);
            watch.start();
            SnapshotWatch snapshot = new SnapshotWatch("http://127.0.0.1:" + restPort, job.getJobID().toString(),
                    c.schema().tables().stream().map(t -> t.name()).toList(), progressEvery, progressStep, events);
            snapshot.start();
            RestartWatch restarts = new RestartWatch("http://127.0.0.1:" + restPort, job.getJobID().toString(), 2000, events);
            restarts.start();
            PipelineStop stop;
            try {
                job.getJobExecutionResult().get();
                return 0;
            } catch (java.util.concurrent.ExecutionException e) {
                if (watch.lost != null) {
                    System.err.println("arus: pipeline stopped: SOURCE_LOST " + watch.lost);
                    return SOURCE_LOST;
                }
                stop = pipelineStop(e);
                if (stop == null) throw e;
            } finally {
                watch.close();
                snapshot.close();
                restarts.close();
                Runtime.getRuntime().removeShutdownHook(hook);
            }
            System.err.println("arus: pipeline stopped: " + stop.getMessage());
            switch (stop.status()) {
                case SCHEMA_CHANGED -> {
                    System.err.println("arus: make a new pipeline version for the new schema and restore it from the last "
                            + "checkpoint (run --restore latest); the source position is kept");
                    return SCHEMA_CHANGED;
                }
                case SOURCE_LOST -> { return SOURCE_LOST; }
                case REJECTED -> {
                    System.err.println("arus: the changes are kept in the last checkpoint; fix the target (or the pipeline in "
                            + "a new version) and restore it from the last checkpoint (run --restore latest), which writes "
                            + "them again");
                    return REJECTED;
                }
                case TRUNCATED -> {
                    System.err.println("arus: the target still holds the table's rows; decide with the sink's on_truncate "
                            + "(delete or ignore) in a new pipeline version and restore it from the last checkpoint "
                            + "(run --restore latest)");
                    return TRUNCATED;
                }
                case SCHEMA_EVOLVED -> {
                    c = evolve(def, args, stop);
                    if (c == null) return SCHEMA_CHANGED;
                    Path latest = latestCheckpoint(checkpoints);
                    restore = latest == null ? null : latest.toString();
                }
            }
        }
    }

    /**
     * {@code schema_change: evolve}: the source saw new nullable columns. Recompile against the current catalog, let
     * the sink add the columns that reach it, and compile once more; that pipeline continues from the last checkpoint.
     */
    static Compiler.Compilation evolve(PipelineDef def, String[] args, PipelineStop stop) throws IOException {
        Compiler compiler = compiler(args, def);
        List<String> names = stop.added().stream().map(dev.arus.spi.Schema.Field::name).toList();
        Compiler.Compilation c = compiler.compile(def);
        try {
            List<String> added = c.addColumns(stop.table(), names);
            System.out.println("arus: schema evolved: " + stop.table() + " " + names + "; added to the target: " + added);
        } catch (RuntimeException e) {
            System.err.println("arus: cannot add " + names + " of " + stop.table() + " to the target: " + e.getMessage());
            return null;
        }
        c = compiler.compile(def);
        for (Problem p : c.problems()) System.err.println(p);
        return c.hasErrors() ? null : c;
    }

    /**
     * Before a start: a source that a monitor reports as lost cannot continue, and neither can a restore whose slot
     * is gone (the checkpointed position refers to WAL nobody kept). Returns the exit code, or null to go on.
     */
    static Integer checkSourceBeforeStart(Compiler.Compilation c, boolean restoring) throws Exception {
        for (Monitor m : c.monitors()) {
            try (m) {
                Monitor.Result r = m.check();
                if (r.level() == Monitor.Level.LOST || restoring && r.level() == Monitor.Level.ABSENT) {
                    System.err.println("arus: pipeline stopped: SOURCE_LOST " + r.detail() + "; the source cannot continue "
                            + "without a gap: drop the slot and start without --restore for a new snapshot");
                    return SOURCE_LOST;
                }
            }
        }
        return null;
    }

    /** The {@link PipelineStop} in a job failure; Flink may hand it over serialized. */
    static PipelineStop pipelineStop(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof PipelineStop p) return p;
            if (t instanceof SerializedThrowable st) {
                Throwable d = st.deserializeError(Main.class.getClassLoader());
                if (d != st) return pipelineStop(d);
            }
        }
        return null;
    }

    /**
     * The source's monitors on a schedule, outside the job (spec §5.6, §5.7). A level change is logged as an event;
     * LOST cancels the job, which then ends with SOURCE_LOST.
     */
    static final class SourceWatch extends Thread implements AutoCloseable {
        private final List<Monitor> monitors;
        private final long every;
        private final JobClient job;
        private final Events events;
        private final java.util.Map<String, Monitor.Level> last = new java.util.HashMap<>();
        volatile String lost;
        private volatile boolean stopped;

        SourceWatch(List<Monitor> monitors, long every, JobClient job, Events events) {
            super("arus-source-watch");
            setDaemon(true);
            this.monitors = monitors;
            this.every = every;
            this.job = job;
            this.events = events;
        }

        @Override
        public void run() {
            while (!stopped && !monitors.isEmpty()) {
                for (Monitor m : monitors) {
                    try {
                        Monitor.Result r = m.check();
                        Monitor.Level before = last.put(m.name(), r.level());
                        if (r.level() != before && (before != null || r.level() != Monitor.Level.OK)) {
                            java.util.Map<String, Object> data = new java.util.LinkedHashMap<>();
                            data.put("level", r.level().name());
                            data.put("detail", r.detail());
                            data.putAll(r.metrics());
                            events.emit(m.event(), r.level() + " " + r.detail(), data);
                        }
                        if (r.level() == Monitor.Level.LOST) {
                            lost = r.detail();
                            job.cancel();
                            return;
                        }
                    } catch (Exception e) {
                        System.err.println("arus: monitor " + m.name() + " failed: " + e.getMessage());
                    }
                }
                try {
                    Thread.sleep(every);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }

        @Override
        public void close() {
            stopped = true;
            interrupt();
            for (Monitor m : monitors) {
                try {
                    m.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    static int freePort() throws IOException {
        try (java.net.ServerSocket s = new java.net.ServerSocket(0, 0, java.net.InetAddress.getLoopbackAddress())) {
            return s.getLocalPort();
        }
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
