package dev.arus.compiler;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.Schema;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.java.functions.KeySelector;

/**
 * Partitions records by table and primary key before the sink (spec §5.8 "Urutan per baris"): two changes of
 * one row always reach the same sink subtask, in source order, also after the sink is rescaled.
 */
final class UpsertKeySelector implements KeySelector<ArusRecord, String> {
    private static final long serialVersionUID = 1L;

    private final Schema schema;
    private transient Map<String, int[]> keyIndex;

    UpsertKeySelector(Schema schema) { this.schema = schema; }

    @Override
    public String getKey(ArusRecord r) {
        if (keyIndex == null) {
            keyIndex = new HashMap<>();
            for (Schema.Table t : schema.tables())
                keyIndex.put(t.name(), t.primaryKey().stream().mapToInt(t::indexOf).toArray());
        }
        int[] idx = keyIndex.get(r.table());
        StringBuilder b = new StringBuilder(r.table());
        // a truncate has no row; the sink accepts it only with one subtask, where any key does
        if (r.op() == ArusRecord.Op.TRUNCATE) return b.toString();
        if (idx == null || idx.length == 0) return b.append('\u0001').append(r.recordId()).toString();
        for (int i : idx) {
            Object v = r.value(i);
            // protected key columns are deterministic ciphertext or tokens: compare by content
            b.append('\u0001').append(v instanceof byte[] a ? java.util.HexFormat.of().formatHex(a) : v);
        }
        return b.toString();
    }
}
