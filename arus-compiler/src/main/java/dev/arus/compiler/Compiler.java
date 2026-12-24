package dev.arus.compiler;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.ArusRecordTypeInfo;
import dev.arus.spi.Config;
import dev.arus.spi.ConnectorContext;
import dev.arus.spi.Monitor;
import dev.arus.spi.ProbeResult;
import dev.arus.spi.Problem;
import dev.arus.spi.SchemaChange;
import dev.arus.spi.Schema;
import dev.arus.spi.SinkPlugin;
import dev.arus.spi.SourcePlugin;
import dev.arus.runtime.protect.Keyring;
import dev.arus.runtime.protect.ProtectFunction;
import dev.arus.runtime.protect.ProtectPlan;
import dev.arus.runtime.transform.TransformFunction;
import dev.arus.runtime.transform.TransformNode;
import dev.arus.spi.RecordDecryptor;
import java.util.ArrayList;
import java.util.HashSet;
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
    private ConnectorDefaults defaults = ConnectorDefaults.NONE;

    /**
     * Defaults of connector settings by plugin id (e.g. from {@code arus.properties}), below what the pipeline
     * writes. Values may be strings; they take the types of the plugin's {@code config_schema}.
     */
    public interface ConnectorDefaults {
        ConnectorDefaults NONE = new ConnectorDefaults() {
            @Override public Map<String, Object> of(String pluginId) { return Map.of(); }
            @Override public String origin() { return "defaults"; }
        };

        Map<String, Object> of(String pluginId);

        /** Where they come from, for messages, e.g. the file name. */
        String origin();
    }

    public Compiler defaults(ConnectorDefaults d) {
        this.defaults = d == null ? ConnectorDefaults.NONE : d;
        return this;
    }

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
        private Schema sourceSchema, protectedSchema, schema, sinkSchema;
        private ProtectPlan protect;
        private final List<TransformNode> nodes = new ArrayList<>();
        private RecordDecryptor decryptor = RecordDecryptor.NONE;
        private SchemaChange schemaChange = SchemaChange.FAIL;
        private int sourceParallelism, sinkParallelism;

        Compilation(PipelineDef def) { this.def = def; }

        public List<Problem> problems() { return problems; }

        public boolean hasErrors() { return problems.stream().anyMatch(p -> p.severity() == Problem.Severity.ERROR); }

        /** Schema of the records entering the sink: after protection and the transform nodes, before decrypt. */
        public Schema schema() { return schema; }

        /** Schema as the sink writes it, with its decrypt fields in plain type. */
        public Schema sinkSchema() { return sinkSchema; }

        public PipelineDef definition() { return def; }

        /** The sink's {@code schema_change}, which the source follows (spec §5.8). */
        public SchemaChange schemaChange() { return schemaChange; }

        /**
         * Runs {@code probe} of the source and the sink (spec §5.7), keyed by node id. Needs only the connectors and
         * their configs, so it also works for a pipeline that does not compile, e.g. because a target table is missing.
         */
        /**
         * Whether both connectors are installed and their configs passed the schema check: only then do
         * {@link #probe()} and {@link #monitors()} check anything. When false, {@link #problems()} says why.
         */
        public boolean connectorsResolved() {
            return source != null && sink != null && sourceConfig != null && sinkConfig != null;
        }

        public Map<String, ProbeResult> probe() {
            Map<String, ProbeResult> r = new java.util.LinkedHashMap<>();
            if (source != null && sourceConfig != null) r.put(def.source().id(), source.plugin().probe(sourceConfig));
            if (sink != null && sinkConfig != null) r.put(def.sink().id(), sink.plugin().probe(sinkConfig));
            return r;
        }

        /** The source's monitors (spec §5.7 "Monitor"), to run outside the job; the caller closes them. */
        public List<Monitor> monitors() {
            return source == null || sourceConfig == null ? List.of() : source.plugin().monitors(sourceConfig);
        }

        /**
         * {@code schema_change: evolve}: adds the columns of a source table that reach the sink (after protection and
         * the transform nodes) to the target. Columns a node drops are not added.
         *
         * @return the columns added
         */
        public List<String> addColumns(String table, List<String> columns) {
            if (sinkSchema == null || sinkSchema.table(table) == null)
                throw new IllegalStateException("the sink does not write table " + table);
            Schema.Table t = sinkSchema.table(table);
            List<String> present = columns.stream().filter(n -> t.field(n) != null).toList();
            return present.isEmpty() ? List.of() : ((SinkPlugin) sink.plugin()).addColumns(sinkConfig, t, present);
        }

        /** Adds the pipeline to {@code env}. Operator UIDs are the node ids (spec §5.1). */
        public void build(StreamExecutionEnvironment env) {
            if (hasErrors()) throw new IllegalStateException("pipeline has errors: " + problems);
            String srcId = def.source().id(), sinkId = def.sink().id();
            SourcePlugin sp = (SourcePlugin) source.plugin();
            SinkPlugin kp = (SinkPlugin) sink.plugin();
            DataStream<ArusRecord> records = env
                    .fromSource(sp.createSource(new ConnectorContext(srcId, sourceConfig, sourceParallelism, sourceSchema, schemaChange)),
                            WatermarkStrategy.noWatermarks(), srcId, new ArusRecordTypeInfo(sourceSchema))
                    .uid(srcId)
                    .setParallelism(sourceParallelism);
            if (protect.active())
                // Same parallelism and a forward edge: Flink chains it to the source, so plaintext stays in that task.
                records = records.map(new ProtectFunction(protect), new ArusRecordTypeInfo(protectedSchema))
                        .uid(protectUid()).name(protectUid())
                        .setParallelism(sourceParallelism);
            // Same parallelism and forward edges: per-row order holds up to the keyBy before the sink.
            for (TransformNode n : nodes)
                records = records.flatMap(new TransformFunction(n), new ArusRecordTypeInfo(n.output()))
                        .uid(n.id()).name(n.id())
                        .setParallelism(sourceParallelism);
            records.keyBy(new UpsertKeySelector(schema))
                    .sinkTo(kp.createSink(new ConnectorContext(sinkId, sinkConfig, sinkParallelism, sinkSchema, schema, decryptor,
                            schemaChange)))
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
        if (def.source().id().equals(def.sink().id()))
            p.add(Problem.error("sink.id", "node id " + def.sink().id() + " is used twice"));
        List<Map<String, Object>> nodeDefs = nodeDefs(def, p);

        c.source = resolve(def.source(), "source", Descriptor.Kind.SOURCE, p);
        c.sink = resolve(def.sink(), "sink", Descriptor.Kind.SINK, p);
        if (c.source == null || c.sink == null) return c;

        java.util.Set<String> defaulted = new java.util.TreeSet<>();
        c.sourceConfig = config("source", def.source(), c.source.descriptor(), defaulted, p);
        c.sinkConfig = config("sink", def.sink(), c.sink.descriptor(), defaulted, p);
        if (c.sourceConfig == null || c.sinkConfig == null) return c;
        // the descriptor's config_schema first: unknown keys and wrong types, before the plugin reads the config
        int before = p.size();
        p.addAll(ConfigSchema.check(c.source.descriptor().configSchema(), c.sourceConfig.asMap(), "source"));
        p.addAll(ConfigSchema.check(c.sink.descriptor().configSchema(), c.sinkConfig.asMap(), "sink"));
        if (p.subList(before, p.size()).stream().anyMatch(x -> x.severity() == Problem.Severity.ERROR)) {
            origin(p, before, defaulted);
            return c;
        }
        p.addAll(c.source.plugin().validate(c.sourceConfig));
        p.addAll(c.sink.plugin().validate(c.sinkConfig));
        origin(p, before, defaulted);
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
        if (!protection(def, c, snk, nodeDefs, p)) return c;
        p.addAll(((SinkPlugin) c.sink.plugin()).acceptsSchema(c.sinkConfig, c.sinkSchema, c.sinkParallelism));

        checkReplication(def, c, src, snk, p);
        return c;
    }

    /** Spec §5.10: protect at the source, decrypt only where the sink asks for it. False when the pipeline cannot go on. */
    private boolean protection(PipelineDef def, Compilation c, Descriptor.Capabilities snk, List<Map<String, Object>> nodeDefs,
                               List<Problem> p) {
        if (def.sink().raw().containsKey("protect"))
            p.add(Problem.error("sink.protect", "protect belongs to the source: fields are protected where they are read"));
        if (def.source().raw().containsKey("decrypt"))
            p.add(Problem.error("source.decrypt", "decrypt belongs to a sink"));
        ProtectPlan.Result r = ProtectPlan.plan("source.protect", c.sourceSchema, catalog, def.source().raw().get("protect"));
        p.addAll(r.problems());
        if (r.plan() == null) return false;
        c.protect = r.plan();
        c.protectedSchema = c.schema = r.plan().outputSchema();
        if (r.plan().needsKey()) {
            try {
                Keyring.parse(secrets.secrets().resolve("source.protect.key", r.plan().keyReference()));
            } catch (IllegalArgumentException e) {
                p.add(Problem.error("source.protect.key", e.getMessage()));
                return false;
            }
        }
        if (nodeDefs == null || !transforms(c, nodeDefs, p)) return false;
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
        ProtectPlan.DecryptView v = r.plan().decryptView("sink", c.schema, decrypt);
        p.addAll(v.problems());
        if (v.problems().stream().anyMatch(x -> x.severity() == Problem.Severity.ERROR)) return false;
        c.sinkSchema = v.schema();
        c.decryptor = v.decryptor();
        return true;
    }

    /**
     * {@code given} over {@code dflt}, maps merged key by key; defaults typed by the schema. Records in
     * {@code defaulted} the paths of the values taken from the defaults.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> merge(Map<String, Object> schema, Map<String, Object> dflt, Map<String, Object> given, String path,
                                     List<String> at, java.util.Set<String> defaulted) {
        Map<String, Object> out = new java.util.LinkedHashMap<>(given);
        for (Map.Entry<String, Object> e : dflt.entrySet()) {
            List<String> here = new ArrayList<>(at);
            here.add(e.getKey());
            Object mine = given.get(e.getKey());
            if (mine == null) {
                out.put(e.getKey(), typed(schema, here, e.getValue()));
                defaulted.add(path + "." + String.join(".", here));
            } else if (mine instanceof Map<?, ?> m && e.getValue() instanceof Map<?, ?> dm) {
                out.put(e.getKey(), merge(schema, (Map<String, Object>) dm, (Map<String, Object>) m, path, here, defaulted));
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static Object typed(Map<String, Object> schema, List<String> at, Object v) {
        if (v instanceof Map<?, ?> m) {
            Map<String, Object> out = new java.util.LinkedHashMap<>();
            for (Map.Entry<String, Object> e : ((Map<String, Object>) m).entrySet()) {
                List<String> here = new ArrayList<>(at);
                here.add(e.getKey());
                out.put(e.getKey(), typed(schema, here, e.getValue()));
            }
            return out;
        }
        return ConfigSchema.coerce(schema == null ? null : ConfigSchema.at(schema, at), v);
    }

    /** Node definitions with their ids checked; null when the list itself is malformed. */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> nodeDefs(PipelineDef def, List<Problem> p) {
        List<Map<String, Object>> r = new ArrayList<>();
        Set<String> ids = new HashSet<>(List.of(def.source().id(), def.sink().id()));
        for (int i = 0; i < def.nodes().size(); i++) {
            Object o = def.nodes().get(i);
            if (!(o instanceof Map<?, ?> m) || m.get("id") == null || m.get("type") == null) {
                p.add(Problem.error("nodes[" + i + "]", "a node needs at least id: and type:"));
                return null;
            }
            String id = m.get("id").toString();
            if (!id.matches("[a-z0-9][a-z0-9-_]*")) p.add(Problem.error("nodes[" + i + "].id", "invalid id " + id + " (use a-z, 0-9, - and _)"));
            if (!ids.add(id)) p.add(Problem.error("nodes[" + i + "].id", "node id " + id + " is used twice"));
            r.add((Map<String, Object>) m);
        }
        return r;
    }

    /** Spec §5.2: the built-in transform nodes, in order, each planned against the output of the one before. */
    private static boolean transforms(Compilation c, List<Map<String, Object>> defs, List<Problem> p) {
        for (Map<String, Object> d : defs) {
            String path = "nodes." + d.get("id");
            TransformNode.Result r = TransformNode.plan(path, c.schema, d);
            p.addAll(r.problems());
            p.addAll(TransformNode.unknownCasts(path, c.schema, d));
            if (r.node() == null || p.stream().anyMatch(x -> x.severity() == Problem.Severity.ERROR)) return false;
            c.nodes.add(r.node());
            c.schema = r.node().output();
        }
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
        try {
            c.schemaChange = SchemaChange.of(c.sinkConfig.string("schema_change", "fail"));
        } catch (IllegalArgumentException e) {
            p.add(Problem.error("sink.schema_change", e.getMessage()));
        }
        if (c.schemaChange != SchemaChange.FAIL && !"detect".equals(src.schemaChange()))
            p.add(Problem.warning("sink.schema_change", c.source.descriptor().ref() + " does not detect schema changes, "
                    + "so schema_change: " + c.schemaChange.name().toLowerCase() + " has no effect"));
        if (c.schemaChange == SchemaChange.EVOLVE && !"add_column".equals(snk.schemaEvolution()))
            p.add(Problem.error("sink.schema_change", c.sink.descriptor().ref() + " cannot add columns "
                    + "(capability schema_evolution: " + snk.schemaEvolution() + "); use fail or ignore"));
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

    /** Problems about a setting that came from the defaults say so: the pipeline does not show it. */
    private void origin(List<Problem> p, int from, java.util.Set<String> defaulted) {
        for (int i = from; i < p.size(); i++) {
            Problem x = p.get(i);
            for (String d : defaulted)
                if (x.path().equals(d) || x.path().startsWith(d + ".")) {
                    p.set(i, new Problem(x.severity(), x.path(), x.message() + " (set in " + defaults.origin() + ")"));
                    break;
                }
        }
    }

    private Config config(String path, PipelineDef.Node n, Descriptor d, java.util.Set<String> defaulted, List<Problem> p) {
        String id = n.connector().contains("@") ? n.connector().substring(0, n.connector().indexOf('@')) : n.connector();
        Map<String, Object> raw = merge(d.configSchema(), defaults.of(id), n.config(), path, new ArrayList<>(), defaulted);
        try {
            return new Config(path, secrets.resolve(path, raw), raw);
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
