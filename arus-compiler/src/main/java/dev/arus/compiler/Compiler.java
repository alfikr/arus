package dev.arus.compiler;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.ArusRecordTypeInfo;
import dev.arus.spi.Config;
import dev.arus.spi.ConnectorContext;
import dev.arus.spi.Problem;
import dev.arus.spi.Schema;
import dev.arus.spi.SinkPlugin;
import dev.arus.spi.SourcePlugin;
import dev.arus.runtime.protect.Keyring;
import dev.arus.runtime.protect.ProtectFunction;
import dev.arus.runtime.protect.ProtectPlan;
import dev.arus.spi.RecordDecryptor;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Turns a {@link PipelineDef} into a Flink job (spec §5.2 "Kompilasi"). Every check runs before any job exists:
 * capability promises (§5.7), schema compatibility and lossy types (§5.8), delivery guarantees of the sink.
 */
public final class Compiler {
    private final PluginRegistry plugins;
    private final SecretResolver secrets;
    private final Map<String, Map<String, ProtectPlan.Rule>> catalog;

    public Compiler(PluginRegistry plugins, SecretResolver secrets) { this(plugins, secrets, Map.of()); }

    /** @param catalog protection marks of the source tables (spec §5.10 "Siapa yang menandai") */
    public Compiler(PluginRegistry plugins, SecretResolver secrets, Map<String, Map<String, ProtectPlan.Rule>> catalog) {
        this.plugins = plugins;
        this.secrets = secrets;
        this.catalog = catalog;
    }

    /** Outcome of compiling one pipeline: problems, and when there is no error, a job that can be built. */
    public static final class Compilation {
        private final PipelineDef def;
        private final List<Problem> problems = new ArrayList<>();
        private PluginRegistry.Installed source, sink;
        private Config sourceConfig, sinkConfig;
        private Schema sourceSchema, schema, sinkSchema;
        private ProtectPlan protect;
        private RecordDecryptor decryptor = RecordDecryptor.NONE;
        private int sourceParallelism, sinkParallelism;

        Compilation(PipelineDef def) { this.def = def; }

        public List<Problem> problems() { return problems; }

        public boolean hasErrors() { return problems.stream().anyMatch(p -> p.severity() == Problem.Severity.ERROR); }

        /** Schema of the records between source and sink: after protection, before decrypt. */
        public Schema schema() { return schema; }

        /** Schema as the sink writes it, with its decrypt fields in plain type. */
        public Schema sinkSchema() { return sinkSchema; }

        public PipelineDef definition() { return def; }

        /** Adds the pipeline to {@code env}. Operator UIDs are the node ids (spec §5.1). */
        public void build(StreamExecutionEnvironment env) {
            if (hasErrors()) throw new IllegalStateException("pipeline has errors: " + problems);
            String srcId = def.source().id(), sinkId = def.sink().id();
            SourcePlugin sp = (SourcePlugin) source.plugin();
            SinkPlugin kp = (SinkPlugin) sink.plugin();
            DataStream<ArusRecord> records = env
                    .fromSource(sp.createSource(new ConnectorContext(srcId, sourceConfig, sourceParallelism, sourceSchema)),
                            WatermarkStrategy.noWatermarks(), srcId, new ArusRecordTypeInfo(sourceSchema))
                    .uid(srcId)
                    .setParallelism(sourceParallelism);
            if (protect.active())
                // Same parallelism and a forward edge: Flink chains it to the source, so plaintext stays in that task.
                records = records.map(new ProtectFunction(protect), new ArusRecordTypeInfo(schema))
                        .uid(protectUid()).name(protectUid())
                        .setParallelism(sourceParallelism);
            records.keyBy(new UpsertKeySelector(schema))
                    .sinkTo(kp.createSink(new ConnectorContext(sinkId, sinkConfig, sinkParallelism, sinkSchema, schema, decryptor)))
                    .uid(sinkId)
                    .name(sinkId)
                    .setParallelism(sinkParallelism);
            if (protect.active()) verifyProtectChained(env);
        }

        private String protectUid() { return def.source().id() + "/protect"; }

        /**
         * Spec §5.10: protection happens in the source's task. If Flink did not chain the operators (chaining disabled
         * in the environment, say), plaintext would cross the network, so the job is refused.
         */
        private void verifyProtectChained(StreamExecutionEnvironment env) {
            var job = env.getStreamGraph(false).getJobGraph();
            for (var v : job.getVertices()) {
                boolean hasProtect = v.getName().contains(protectUid());
                if (hasProtect && !v.getName().contains("Source: " + def.source().id()))
                    throw new IllegalStateException("the protect operator is not chained to source "
                            + def.source().id() + " (vertex " + v.getName() + "); plaintext would leave the source task");
                if (hasProtect) return;
            }
            throw new IllegalStateException("the protect operator is missing from the job graph");
        }
    }

    public Compilation compile(PipelineDef def) {
        Compilation c = new Compilation(def);
        List<Problem> p = c.problems;
        if (!def.nodes().isEmpty())
            p.add(Problem.error("nodes", "transform and evaluation nodes are not supported yet (M1.1: source -> sink)"));
        if (def.source().id().equals(def.sink().id()))
            p.add(Problem.error("sink.id", "node id " + def.sink().id() + " is used twice"));

        c.source = resolve(def.source(), "source", Descriptor.Kind.SOURCE, p);
        c.sink = resolve(def.sink(), "sink", Descriptor.Kind.SINK, p);
        if (c.source == null || c.sink == null) return c;

        c.sourceConfig = config("source", def.source(), p);
        c.sinkConfig = config("sink", def.sink(), p);
        if (c.sourceConfig == null || c.sinkConfig == null) return c;
        p.addAll(c.source.plugin().validate(c.sourceConfig));
        p.addAll(c.sink.plugin().validate(c.sinkConfig));
        if (c.hasErrors()) return c;

        Descriptor.Capabilities src = c.source.descriptor().capabilities();
        Descriptor.Capabilities snk = c.sink.descriptor().capabilities();
        c.sourceParallelism = parallelism(def.source(), def.runtime().parallelism(), src.maxParallelism(), "source", p);
        c.sinkParallelism = parallelism(def.sink(), def.runtime().parallelism(), snk.maxParallelism(), "sink", p);

        try {
            c.sourceSchema = ((SourcePlugin) c.source.plugin()).outputSchema(c.sourceConfig);
        } catch (RuntimeException e) {
            p.add(Problem.error("source", "cannot read the source schema: " + e.getMessage()));
            return c;
        }
        if (!protection(def, c, snk, p)) return c;
        p.addAll(((SinkPlugin) c.sink.plugin()).acceptsSchema(c.sinkConfig, c.sinkSchema));

        checkReplication(def, c, src, snk, p);
        return c;
    }

    /** Spec §5.10: protect at the source, decrypt only where the sink asks for it. False when the pipeline cannot go on. */
    private boolean protection(PipelineDef def, Compilation c, Descriptor.Capabilities snk, List<Problem> p) {
        if (def.sink().raw().containsKey("protect"))
            p.add(Problem.error("sink.protect", "protect belongs to the source: fields are protected where they are read"));
        if (def.source().raw().containsKey("decrypt"))
            p.add(Problem.error("source.decrypt", "decrypt belongs to a sink"));
        ProtectPlan.Result r = ProtectPlan.plan("source.protect", c.sourceSchema, catalog, def.source().raw().get("protect"));
        p.addAll(r.problems());
        if (r.plan() == null) return false;
        c.protect = r.plan();
        c.schema = r.plan().outputSchema();
        if (r.plan().needsKey()) {
            try {
                Keyring.parse(secrets.secrets().resolve("source.protect.key", r.plan().keyReference()));
            } catch (IllegalArgumentException e) {
                p.add(Problem.error("source.protect.key", e.getMessage()));
                return false;
            }
        }
        Object d = def.sink().raw().get("decrypt");
        List<String> decrypt = d == null ? List.of() : d instanceof List<?> l ? l.stream().map(String::valueOf).toList() : null;
        if (decrypt == null) {
            p.add(Problem.error("sink.decrypt", "must be a list of fields"));
            return false;
        }
        c.sinkSchema = c.schema;
        if (decrypt.isEmpty()) return true;
        if (!Boolean.TRUE.equals(snk.decrypt())) {
            p.add(Problem.error("sink.decrypt", c.sink.descriptor().ref() + " cannot decrypt fields (capability decrypt)"));
            return false;
        }
        ProtectPlan.DecryptView v = r.plan().decryptView("sink", decrypt);
        p.addAll(v.problems());
        if (v.problems().stream().anyMatch(x -> x.severity() == Problem.Severity.ERROR)) return false;
        c.sinkSchema = v.schema();
        c.decryptor = v.decryptor();
        return true;
    }

    /** Spec §5.8: a change log into a sink needs per-row order and a sink that tolerates replay. */
    private static void checkReplication(PipelineDef def, Compilation c, Descriptor.Capabilities src,
                                         Descriptor.Capabilities snk, List<Problem> p) {
        List<String> ops = c.sourceConfig.has("operations") ? c.sourceConfig.strings("operations") : src.operationsOrEmpty();
        boolean changeLog = ops.stream().anyMatch(o -> Set.of("update", "delete", "snapshot").contains(o));
        String delivery = snk.delivery() == null ? "at_least_once" : snk.delivery();
        if (changeLog && !Set.of("idempotent_upsert", "exactly_once").contains(delivery))
            p.add(Problem.warning("sink", "sink delivery is " + delivery + ": snapshot rows arrive out of time order and "
                    + "replayed records after a restore are written again (spec §5.8)"));
        if (changeLog) {
            String scope = src.ordering() == null ? "none" : src.ordering().scope();
            if (!Set.of("global", "per_key").contains(scope))
                p.add(Problem.error("source", "source ordering is " + scope + "; replicating a change log needs "
                        + "order per primary key (spec §5.8)"));
        }
        String onDelete = c.sinkConfig.string("on_delete", "delete");
        if (!ops.contains("delete") && onDelete.equals("delete"))
            p.add(Problem.warning("source.operations", "the source does not listen to delete while the sink uses "
                    + "on_delete: delete; rows deleted at the source stay in the target (spec §5.8)"));
        if (c.sinkParallelism > 1)
            for (Schema.Table t : c.schema.tables())
                if (t.primaryKey().isEmpty())
                    p.add(Problem.error("sink.parallelism", "table " + t.name() + " has no primary key, so changes of "
                            + "one row cannot be kept in order across " + c.sinkParallelism + " sink subtasks"));
    }

    private PluginRegistry.Installed resolve(PipelineDef.Node n, String path, Descriptor.Kind kind, List<Problem> p) {
        PluginRegistry.Installed i = plugins.find(n.connector());
        if (i == null) {
            p.add(Problem.error(path + ".connector", "plugin " + n.connector() + " is not installed; installed: "
                    + plugins.all().keySet()));
            return null;
        }
        if (i.descriptor().kind() != kind) {
            p.add(Problem.error(path + ".connector", n.connector() + " is a " + i.descriptor().kind() + ", not a " + kind));
            return null;
        }
        if (!i.descriptor().nodeType().equals(n.type())) {
            p.add(Problem.error(path + ".type", n.connector() + " implements type " + i.descriptor().nodeType()
                    + ", not " + n.type()));
            return null;
        }
        if (kind == Descriptor.Kind.SOURCE && !(i.plugin() instanceof SourcePlugin)
                || kind == Descriptor.Kind.SINK && !(i.plugin() instanceof SinkPlugin)) {
            p.add(Problem.error(path + ".connector", n.connector() + " does not implement the " + kind + " SPI"));
            return null;
        }
        return i;
    }

    private Config config(String path, PipelineDef.Node n, List<Problem> p) {
        try {
            return new Config(path, secrets.resolve(path, n.config()), n.config());
        } catch (IllegalArgumentException e) {
            p.add(Problem.error(path, e.getMessage()));
            return null;
        }
    }

    private static int parallelism(PipelineDef.Node n, int dflt, int max, String path, List<Problem> p) {
        if (n.parallelism() != null) {
            if (n.parallelism() > max)
                p.add(Problem.error(path + ".parallelism", "parallelism " + n.parallelism() + " is above the connector's "
                        + "maximum " + max));
            return Math.min(n.parallelism(), max);
        }
        return Math.min(dflt, max);
    }
}
