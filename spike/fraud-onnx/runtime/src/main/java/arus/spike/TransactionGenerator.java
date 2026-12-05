package arus.spike;

import java.util.SplittableRandom;
import org.apache.flink.connector.datagen.source.GeneratorFunction;

/**
 * Deterministic synthetic transactions, same distribution as trainer/train.py simulate():
 * normal amounts ~ lognormal(3.5, 0.8) over 100 accounts, one txn every 12 s of event time,
 * plus injected patterns: "small then large" on a fresh account (idx % 97 == 0, 1) and
 * large outliers (idx % 131 == 0).
 */
public class TransactionGenerator implements GeneratorFunction<Long, Transaction> {
    static final long BASE_TS = 1_764_806_400_000L; // 2025-12-04T00:00:00Z
    static final long STEP_MS = 12_000L;

    @Override
    public Transaction map(Long idxBoxed) {
        long idx = idxBoxed;
        SplittableRandom r = new SplittableRandom(idx * 0x9E3779B97F4A7C15L + 42);
        long ts = BASE_TS + idx * STEP_MS;
        if (idx % 97 == 0) {
            return new Transaction(idx, 900_000 + idx / 97, 0.5 + r.nextDouble() * 0.4, ts, "small_then_large");
        }
        if (idx % 97 == 1) {
            return new Transaction(idx, 900_000 + (idx - 1) / 97, 600 + r.nextDouble() * 900, ts, "small_then_large");
        }
        if (idx % 131 == 0) {
            return new Transaction(idx, r.nextInt(100), 3000 + r.nextDouble() * 4000, ts, "outlier");
        }
        return new Transaction(idx, r.nextInt(100), Math.exp(3.5 + 0.8 * r.nextGaussian()), ts, null);
    }
}
