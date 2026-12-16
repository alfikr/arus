package dev.arus.testkit.generate;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.Config;
import dev.arus.spi.ConnectorContext;
import dev.arus.spi.LogicalType;
import dev.arus.spi.ProbeResult;
import dev.arus.spi.Problem;
import dev.arus.spi.Schema;
import dev.arus.spi.SourcePlugin;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.flink.api.connector.source.Source;

/**
 * {@code arus.testkit-generate}: a bounded source of {@link Workload} changes for the conformance tests of sinks.
 * <pre>
 * source: { id: source, type: generate, connector: arus.testkit-generate@0.1.0,
 *           keys: 2000, changes: 40000, seed: 7, rate: 5000 }    # rate: changes per second
 * </pre>
 * Position and record id are the change index, so a replay after a restore repeats the same records.
 */
public final class GeneratePlugin implements SourcePlugin {
    static final Set<String> KEYS = Set.of("keys", "changes", "seed", "rate");

    @Override public String id() { return "arus.testkit-generate"; }

    @Override
    public List<Problem> validate(Config c) {
        List<Problem> p = new ArrayList<>();
        for (String k : c.asMap().keySet())
            if (!KEYS.contains(k)) p.add(Problem.error(c.path() + "." + k, "unknown key; known: " + KEYS));
        if (c.integer("keys", 1000) < 1) p.add(Problem.error(c.path() + ".keys", "must be at least 1"));
        if (c.integer("changes", 10_000) < 0) p.add(Problem.error(c.path() + ".changes", "must not be negative"));
        if (c.integer("rate", 10_000) < 1) p.add(Problem.error(c.path() + ".rate", "must be at least 1"));
        return p;
    }

    @Override
    public ProbeResult probe(Config c) {
        return new ProbeResult(List.of(new ProbeResult.Check("generator", true, "no external system")));
    }

    @Override
    public Schema outputSchema(Config c) {
        return Schema.builder().table(Workload.TABLE)
                .field("id", LogicalType.of(LogicalType.Kind.BIGINT), false)
                .field("v", LogicalType.of(LogicalType.Kind.BIGINT), true)
                .field("s", LogicalType.string(40), true)
                .field("amount", LogicalType.decimal(12, 2), true)
                .field("note", LogicalType.of(LogicalType.Kind.STRING), true)
                .primaryKey("id").build();
    }

    @Override
    public Source<ArusRecord, ?, ?> createSource(ConnectorContext ctx) {
        Config c = ctx.config();
        return new GenerateSource(c.integer("seed", 7), c.integer("keys", 1000), c.integer("changes", 10_000),
                c.integer("rate", 10_000), ctx.schema());
    }
}
