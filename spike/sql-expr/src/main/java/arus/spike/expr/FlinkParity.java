package arus.spike.expr;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.avatica.util.ByteString;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

/**
 * Same expressions, same rows, evaluated by Flink SQL (what a `sql` node would compute) and by the
 * embedded evaluator. D.3 promises one language for both, so their results must be identical.
 */
final class FlinkParity {
    /** POJO for Flink SQL: ciphertext as BYTES outside DERIVE, plaintext copies for DERIVE. */
    public static class P {
        public long seq, account_id;
        public double amount;
        public String status, merchant, note, card_plain, nik_plain, nik_ref_plain;
        public long ts;   // epoch millis; LocalDateTime would become RAW in a POJO
        public byte[] card_number, nik, nik_ref;
        public P() {}
    }

    static void run(int n) throws Exception {
        ExprSchema schema = Txn.schema();
        List<P> rows = new ArrayList<>(n);
        Map<Long, Object[]> cipherRows = new HashMap<>(), plainRows = new HashMap<>();
        for (long i = 0; i < n; i++) {
            Txn t = Txn.of(i);
            Object[] c = t.row(SqlExpr.Use.MAP), d = t.row(SqlExpr.Use.DERIVE);
            cipherRows.put(i, c);
            plainRows.put(i, d);
            P p = new P();
            p.seq = t.seq; p.account_id = t.accountId; p.amount = t.amount; p.status = t.status;
            p.merchant = t.merchant; p.note = t.note;
            p.ts = t.ts;
            p.card_number = bytes(c[7]); p.nik = bytes(c[8]); p.nik_ref = bytes(c[9]);
            p.card_plain = t.cardNumber; p.nik_plain = t.nik; p.nik_ref_plain = t.nikRef;
            rows.add(p);
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.getConfig().setLocalTimeZone(ZoneId.of("UTC"));
        DataStream<P> stream = env.fromCollection(rows);
        tEnv.createTemporaryView("SRC", stream);
        tEnv.executeSql("CREATE TEMPORARY VIEW R AS SELECT seq, account_id, amount, status, merchant, note, "
                + "CAST(TO_TIMESTAMP_LTZ(ts, 3) AS TIMESTAMP(3)) AS ts, card_number, nik, nik_ref FROM SRC");
        tEnv.executeSql("CREATE TEMPORARY VIEW RD AS SELECT seq, account_id, amount, status, merchant, note, "
                + "CAST(TO_TIMESTAMP_LTZ(ts, 3) AS TIMESTAMP(3)) AS ts, card_plain AS card_number, nik_plain AS nik, "
                + "nik_ref_plain AS nik_ref FROM SRC");

        System.out.printf("  %-3s %-58s %10s  %s%n", "id", "sql", "mismatch", "first difference (Flink SQL vs Arus evaluator)");
        int total = 0;
        for (Cases.Ok c : Cases.OK) {
            boolean derive = c.use() == SqlExpr.Use.DERIVE;
            SqlExpr e = SqlExpr.compile(c.sql(), schema, c.use());
            int mismatch = 0;
            String first = "";
            try (CloseableIterator<Row> it = tEnv.executeSql(
                    // Nullable wrapper: Flink types CAST(.. AS DECIMAL) NOT NULL yet yields NULL on overflow,
                    // and the collect sink then fails the job (not-null enforcer).
                    "SELECT seq, CASE WHEN seq >= 0 THEN " + c.sql() + " END FROM " + (derive ? "RD" : "R")).collect()) {
                while (it.hasNext()) {
                    Row r = it.next();
                    long seq = (Long) r.getField(0);
                    Object flink = r.getField(1);
                    Object arus = e.eval((derive ? plainRows : cipherRows).get(seq));
                    if (!equal(flink, arus)) {
                        if (mismatch++ == 0) first = "seq " + seq + ": flink=" + show(flink) + " arus=" + show(arus);
                    }
                }
            }
            total += mismatch;
            System.out.printf("  %-3s %-58s %10d  %s%n", c.id(), c.sql(), mismatch, first);
        }
        System.out.printf("  total mismatches vs Flink SQL: %d%n", total);
    }

    static boolean equal(Object flink, Object arus) {
        if (flink instanceof byte[] b && arus instanceof ByteString s) return java.util.Arrays.equals(b, s.getBytes());
        return Cases.same(arus, flink);
    }

    static String show(Object o) {
        if (o instanceof byte[] b) return "bytes[" + b.length + "]";
        return o == null ? "null" : o + " (" + o.getClass().getSimpleName() + ")";
    }

    static byte[] bytes(Object o) { return o == null ? null : ((ByteString) o).getBytes(); }
}
