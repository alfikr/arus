package dev.arus.testkit.generate;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The changes of {@code arus.testkit-generate}: a pure function of (seed, keys, change index), so a test can compute
 * the target's final state without reading the source. The first {@code keys} changes insert every key once; after
 * that, every tenth change deletes a key (present or not) and the rest upsert a key with new values.
 *
 * Table {@code gen.items}: {@code id BIGINT} (key), {@code v BIGINT} (the change index), {@code s STRING(40)},
 * {@code amount DECIMAL(12, 2)}, {@code note STRING} (null for every fifth change). Non-key columns are nullable,
 * because a delete carries only the key.
 */
public final class Workload {
    public static final String TABLE = "gen.items";
    public static final String[] COLUMNS = {"id", "v", "s", "amount", "note"};

    public enum Op { INSERT, UPDATE, DELETE }

    public record Change(long index, Op op, long key, Object[] row) {}

    private final long seed;
    private final int keys;

    public Workload(long seed, int keys) {
        this.seed = seed;
        this.keys = keys;
    }

    static long mix(long x) {
        x += 0x9E3779B97F4A7C15L;
        x = (x ^ (x >>> 30)) * 0xBF58476D1CE4E5B9L;
        x = (x ^ (x >>> 27)) * 0x94D049BB133111EBL;
        return x ^ (x >>> 31);
    }

    public Change change(long i) {
        if (i < keys) return new Change(i, Op.INSERT, i + 1, row(i, i + 1));
        long h = mix(seed ^ mix(i));
        long key = Math.floorMod(h, keys) + 1;
        if (Math.floorMod(h >>> 20, 10) == 0) return new Change(i, Op.DELETE, key, new Object[] {key, null, null, null, null});
        return new Change(i, Op.UPDATE, key, row(i, key));
    }

    static Object[] row(long i, long key) {
        return new Object[] {key, i, "s-" + i + "-ü", BigDecimal.valueOf(Math.floorMod(i * 7919, 10_000_000L), 2),
                i % 5 == 0 ? null : "note " + Long.toHexString(mix(i))};
    }

    /** key → row after the first {@code changes} changes; deleted keys are absent. */
    public Map<Long, Object[]> finalState(long changes) {
        Map<Long, Object[]> state = new LinkedHashMap<>();
        for (long i = 0; i < changes; i++) {
            Change c = change(i);
            if (c.op() == Op.DELETE) state.remove(c.key());
            else state.put(c.key(), c.row());
        }
        return state;
    }
}
