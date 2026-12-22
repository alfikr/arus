package dev.arus.runtime.transform;

import dev.arus.runtime.expr.Expr;
import dev.arus.spi.ArusRecord;
import dev.arus.spi.Schema;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.Collector;

/**
 * Runs one {@link TransformNode} on a change log, keeping its meaning for the sink:
 * <ul>
 * <li>filter: READ/CREATE (and records that are not a change log) that fail are dropped; an UPDATE that fails becomes
 *     a DELETE of its key, because the row now leaves the result; DELETE passes without evaluation;</li>
 * <li>map / schema_cast: values and the before image are computed; the key and the record id do not change.</li>
 * </ul>
 * A runtime error in an expression gives NULL (a filter: not passed) and counts in
 * {@code expression_errors_total{node_id, error}}; neither the metric nor the log carries a value (spec §5.2).
 */
public final class TransformFunction extends RichFlatMapFunction<ArusRecord, ArusRecord> {
    private static final long serialVersionUID = 1L;

    private final TransformNode node;
    private transient Map<String, Compiled> tables;
    private transient Map<String, Counter> errors;
    private transient MetricGroup metrics;

    public TransformFunction(TransformNode node) { this.node = node; }

    /** The evaluators of one table. */
    private record Compiled(Expr.Evaluator where, int[] copy, Expr.Evaluator[] exprs) {}

    @Override
    public void open(OpenContext ctx) {
        tables = new HashMap<>();
        errors = new HashMap<>();
        metrics = getRuntimeContext().getMetricGroup().addGroup("node_id", node.id());
        for (var e : node.steps().entrySet()) {
            Schema.Table in = node.input().table(e.getKey());
            TransformNode.TableStep s = e.getValue();
            Expr.Evaluator where = s.where() == null ? null : Expr.compile(s.where(), in.fields(), Expr.Use.FILTER).evaluator();
            Expr.Evaluator[] exprs = null;
            if (s.exprs() != null) {
                exprs = new Expr.Evaluator[s.exprs().length];
                for (int i = 0; i < exprs.length; i++)
                    if (s.exprs()[i] != null) exprs[i] = Expr.compile(s.exprs()[i], in.fields(), Expr.Use.MAP).evaluator();
            }
            tables.put(e.getKey(), new Compiled(where, s.copy(), exprs));
        }
    }

    @Override
    public void flatMap(ArusRecord r, Collector<ArusRecord> out) {
        Compiled c = tables.get(r.table());
        if (c == null) {
            out.collect(r);
            return;
        }
        if (r.op() == ArusRecord.Op.TRUNCATE) {
            // no row to filter or compute: the table's output width, all NULL
            out.collect(new ArusRecord(r.table(), r.op(), new Object[c.copy.length], null, r.recordId(), r.eventTime(),
                    r.position(), r.committedAt(), r.snapshot()));
            return;
        }
        if (c.where != null) {
            if (r.op() == ArusRecord.Op.DELETE || passes(c.where, r.values())) out.collect(r);
            else if (r.op() == ArusRecord.Op.UPDATE)
                out.collect(new ArusRecord(r.table(), ArusRecord.Op.DELETE, r.values(), r.before(), r.recordId(),
                        r.eventTime(), r.position(), r.committedAt(), r.snapshot()));
            return;
        }
        // A delete needs only its key, which a map cannot change; its other columns may be NULL (PostgreSQL sends
        // the key alone), so computing them would only produce errors. The before image is computed, but its
        // errors are not counted again.
        Object[] values = row(c, r.values(), r.op() != ArusRecord.Op.DELETE, true);
        Object[] before = r.before() == null ? null : row(c, r.before(), r.op() != ArusRecord.Op.DELETE, false);
        out.collect(new ArusRecord(r.table(), r.op(), values, before, r.recordId(), r.eventTime(), r.position(),
                r.committedAt(), r.snapshot()));
    }

    private boolean passes(Expr.Evaluator where, Object[] values) {
        try {
            return Boolean.TRUE.equals(where.eval(values));
        } catch (Expr.EvalError e) {
            count(e);
            return false;
        }
    }

    private Object[] row(Compiled c, Object[] in, boolean compute, boolean countErrors) {
        Object[] o = new Object[c.copy.length];
        for (int i = 0; i < o.length; i++) {
            if (c.copy[i] >= 0) {
                o[i] = in[c.copy[i]];
                continue;
            }
            if (!compute) continue;
            try {
                o[i] = c.exprs[i].eval(in);
            } catch (Expr.EvalError e) {
                if (countErrors) count(e);
            }
        }
        return o;
    }

    private void count(Expr.EvalError e) {
        errors.computeIfAbsent(e.kind, k -> metrics.addGroup("error", k).counter("expression_errors_total")).inc();
    }
}
