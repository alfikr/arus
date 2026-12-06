package arus.spike.expr;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;

public class Main {
    public static void main(String[] args) throws Exception {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 1_000_000;
        ExprSchema schema = Txn.schema();

        System.out.println("== rejected expressions (must all fail to compile)");
        int wronglyAccepted = 0;
        for (Cases.Bad b : Cases.BAD) {
            try {
                SqlExpr e = SqlExpr.compile(b.sql(), schema, b.use());
                wronglyAccepted++;
                System.out.printf("  %-3s ACCEPTED (wrong)  %-6s %-62s type=%s%n", b.id(), b.use(), b.sql(), e.resultType);
            } catch (SqlExpr.CompileError err) {
                System.out.printf("  %-3s rejected  %-6s %-62s [%s] %s%n", b.id(), b.use(), b.sql(), b.why(),
                        err.getMessage().split("\n")[0]);
            }
        }

        System.out.printf("%n== accepted expressions: compile, result type, fields read, correctness vs Java (%,d rows)%n", n);
        List<Txn> data = new ArrayList<>(n);
        for (long i = 0; i < n; i++) data.add(Txn.of(i));
        List<Object[]> rowsCipher = new ArrayList<>(n), rowsPlain = new ArrayList<>(n);
        for (Txn t : data) { rowsCipher.add(t.row(SqlExpr.Use.MAP)); rowsPlain.add(t.row(SqlExpr.Use.DERIVE)); }

        System.out.printf("  %-3s %-6s %-58s %8s  %-24s %10s %11s %11s%n",
                "id", "use", "sql", "compile", "type", "mismatch", "sql ns/rec", "java ns/rec");
        int totalMismatch = 0;
        for (Cases.Ok c : Cases.OK) {
            SqlExpr e = SqlExpr.compile(c.sql(), schema, c.use());
            List<Object[]> rows = c.use() == SqlExpr.Use.DERIVE ? rowsPlain : rowsCipher;
            int mismatch = 0;
            String example = null;
            for (int i = 0; i < n; i++) {
                Object s = e.eval(rows.get(i)), j = c.java().apply(data.get(i));
                if (c.id().equals("M6")) j = rows.get(i)[8];   // pass-through of the same ciphertext object
                if (!Cases.same(s, j)) {
                    mismatch++;
                    if (example == null) example = "seq " + i + ": sql=" + s + " java=" + j + " (amount=" + data.get(i).amount + ")";
                }
            }
            totalMismatch += mismatch;
            long sqlNs = time(() -> { long k = 0; for (int i = 0; i < n; i++) if (e.eval(rows.get(i)) != null) k++; return k; }, n);
            long javaNs = time(() -> { long k = 0; for (int i = 0; i < n; i++) if (c.java().apply(data.get(i)) != null) k++; return k; }, n);
            System.out.printf("  %-3s %-6s %-58s %6dms  %-24s %10d %11d %11d%n", c.id(), c.use(), c.sql(), e.compileMs,
                    e.resultType.length() > 24 ? e.resultType.substring(0, 24) : e.resultType, mismatch, sqlNs, javaNs);
            System.out.printf("      reads=%s%s%n", e.reads, example == null ? "" : "   first mismatch: " + example);
        }

        System.out.println("\n== inside a Flink job (parallelism 2): expressions compiled in open(), evaluated per record");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        env.fromSequence(0, Math.min(n, 500_000) - 1)
           .map(Txn::of)
           .map(new ExprCheck(schema))
           .addSink(new DiscardingSink<>());
        JobExecutionResult r = env.execute("arus sql-expr spike");
        System.out.printf("  rows=%,d mismatches=%d  (job %d ms)%n",
                (Long) r.getAccumulatorResult("rows"), (Long) r.getAccumulatorResult("mismatch"), r.getNetRuntime());

        System.out.println("\n== parity with Flink SQL (what a `sql` node computes), 20,000 rows");
        FlinkParity.run(20_000);

        System.out.printf("%n== summary: rejected cases wrongly accepted=%d, accepted-case mismatches=%d%n",
                wronglyAccepted, totalMismatch);
    }

    interface Loop { long run(); }

    static long time(Loop l, int n) {
        l.run(); l.run();   // warm-up (JIT)
        long best = Long.MAX_VALUE;
        for (int k = 0; k < 3; k++) {
            long t0 = System.nanoTime();
            l.run();
            best = Math.min(best, System.nanoTime() - t0);
        }
        return best / n;
    }

    /** What an Arus map/filter operator would do: keep only strings + schema, compile in open(). */
    static final class ExprCheck extends RichMapFunction<Txn, Integer> {
        private final ExprSchema schema;
        private transient List<SqlExpr> exprs;
        private final LongCounter rows = new LongCounter(), mismatch = new LongCounter();

        ExprCheck(ExprSchema schema) { this.schema = schema; }

        @Override
        public void open(OpenContext ctx) {
            getRuntimeContext().addAccumulator("rows", rows);
            getRuntimeContext().addAccumulator("mismatch", mismatch);
            long t0 = System.nanoTime();
            exprs = new ArrayList<>();
            for (Cases.Ok c : Cases.OK) exprs.add(SqlExpr.compile(c.sql(), schema, c.use()));
            System.out.printf("  subtask %d compiled %d expressions in %d ms%n",
                    getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(), exprs.size(), (System.nanoTime() - t0) / 1_000_000);
        }

        @Override
        public Integer map(Txn t) {
            Object[] cipher = t.row(SqlExpr.Use.MAP), plain = t.row(SqlExpr.Use.DERIVE);
            int bad = 0;
            for (int i = 0; i < exprs.size(); i++) {
                Cases.Ok c = Cases.OK.get(i);
                Object[] row = c.use() == SqlExpr.Use.DERIVE ? plain : cipher;
                Object j = c.id().equals("M6") ? row[8] : c.java().apply(t);
                if (!Cases.same(exprs.get(i).eval(row), j)) bad++;
            }
            rows.add(1);
            mismatch.add(bad);
            return bad;
        }
    }
}
