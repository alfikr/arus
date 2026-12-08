package dev.arus.runtime.protect;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.RecordDecryptor;
import dev.arus.spi.Schema;
import dev.arus.spi.Secrets;
import java.util.Map;

/** {@link RecordDecryptor} for the fields of one sink's {@code decrypt}; the key is resolved on the task. */
final class FieldDecryptor implements RecordDecryptor {
    private static final long serialVersionUID = 1L;

    private final String keyReference;
    private final Schema wire;
    private final Map<String, int[]> fields;
    private transient FieldCrypto crypto;

    FieldDecryptor(String keyReference, Schema wire, Map<String, int[]> fields) {
        this.keyReference = keyReference;
        this.wire = wire;
        this.fields = fields;
    }

    @Override
    public void open() {
        if (crypto == null) crypto = new FieldCrypto(Keyring.parse(Secrets.system().resolve("protect.key", keyReference)));
    }

    @Override
    public ArusRecord decrypt(ArusRecord r) {
        int[] idx = fields.get(r.table());
        if (idx == null) return r;
        if (crypto == null) open();
        Schema.Table t = wire.table(r.table());
        return new ArusRecord(r.table(), r.op(), decrypt(t, idx, r.values()), r.before() == null ? null : decrypt(t, idx, r.before()),
                r.recordId(), r.eventTime(), r.position(), r.committedAt(), r.snapshot());
    }

    private Object[] decrypt(Schema.Table t, int[] idx, Object[] row) {
        Object[] out = row.clone();
        for (int i : idx) {
            Schema.Field f = t.fields().get(i);
            out[i] = crypto.decrypt(f.protection().mode(), f.name(), f.protection().plainType(), (byte[]) row[i]);
        }
        return out;
    }
}
