package arus.spike;

import java.util.Locale;

/**
 * Prints SQL that inserts TransactionGenerator rows [from, to) into public.transactions, in
 * batches with a pause between them, so a psql session streams them like live traffic.
 *
 * Usage: java -cp fraud-onnx-spike.jar arus.spike.SeedSql FROM TO [BATCH 50] [PAUSE_SECS 0.5] [PK]
 *
 * PK (optional) adds a primary-key column {@code id}: "ordered" = seq (PK order is time order),
 * "shuffled" = (seq * 7919) mod 10007, a bijection on [0, 10007) that scatters rows of every
 * account across the key range, like a UUID or a key unrelated to time.
 */
public class SeedSql {
    static final long PRIME = 10_007;

    public static void main(String[] args) {
        long from = Long.parseLong(args[0]);
        long to = Long.parseLong(args[1]);
        int batch = args.length > 2 ? Integer.parseInt(args[2]) : 50;
        double pause = args.length > 3 ? Double.parseDouble(args[3]) : 0.5;
        String pk = args.length > 4 ? args[4] : null;
        if (pk != null && to > PRIME) throw new IllegalArgumentException("shuffled pk supports seq < " + PRIME);
        TransactionGenerator gen = new TransactionGenerator();
        StringBuilder sb = new StringBuilder();
        for (long i = from; i < to; i += batch) {
            sb.setLength(0);
            sb.append("INSERT INTO transactions (").append(pk == null ? "" : "id, ")
              .append("seq, account_id, amount, ts, injected) VALUES ");
            for (long j = i; j < Math.min(to, i + batch); j++) {
                Transaction t = gen.map(j);
                if (j > i) sb.append(',');
                sb.append('(');
                if (pk != null) sb.append(pk.equals("shuffled") ? t.seq * 7919 % PRIME : t.seq).append(',');
                sb.append(String.format(Locale.ROOT, "%d,%d,%.6f,%d,%s)", t.seq, t.accountId, t.amount, t.ts,
                        t.injected == null ? "NULL" : "'" + t.injected + "'"));
            }
            System.out.println(sb.append(';'));
            if (pause > 0 && i + batch < to) System.out.printf(Locale.ROOT, "SELECT pg_sleep(%.3f);%n", pause);
        }
    }
}
