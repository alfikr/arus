package dev.arus.spi;

import java.util.Arrays;
import java.util.Objects;

/**
 * The record every source emits (spec §5.7 "Record"): a row of one table of the port schema, its
 * record id, optional event time, and the {@code arus.source} metadata.
 *
 * Values follow the field order of {@link Schema.Table}; Java types per {@link LogicalType}. Instances are
 * treated as immutable once emitted. Serialization is {@link ArusRecordSerializer}, driven by the schema.
 */
public final class ArusRecord {
    /** CDC operation; {@code NONE} for sources that are not change logs. */
    public enum Op {
        NONE('-'), READ('r'), CREATE('c'), UPDATE('u'), DELETE('d'),
        /**
         * Every row of the table was removed at the source. Values are all NULL and {@code recordId} is the table
         * name: the record has no row, and a sink that cannot apply it in order with the table's other changes
         * must not accept it.
         */
        TRUNCATE('t');

        public final char code;

        Op(char code) { this.code = code; }

        public static Op of(char code) {
            for (Op o : values()) if (o.code == code) return o;
            throw new IllegalArgumentException("unknown op " + code);
        }
    }

    public static final long NO_TIME = Long.MIN_VALUE;

    private final String table;
    private final Op op;
    private final Object[] values;
    private final Object[] before;
    private final String recordId;
    private final long eventTime;
    private final String position;
    private final long committedAt;
    private final boolean snapshot;

    /**
     * @param values      the row after the change; for DELETE, the deleted row (at least its key columns)
     * @param before      the row before an UPDATE/DELETE when the source has it, else null
     * @param position    comparable source position (Kafka offset, LSN, file + line), as text
     * @param committedAt commit time at the source in epoch millis, or {@link #NO_TIME}
     */
    public ArusRecord(String table, Op op, Object[] values, Object[] before, String recordId, long eventTime,
                      String position, long committedAt, boolean snapshot) {
        this.table = Objects.requireNonNull(table);
        this.op = Objects.requireNonNull(op);
        this.values = Objects.requireNonNull(values);
        this.before = before;
        this.recordId = Objects.requireNonNull(recordId);
        this.eventTime = eventTime;
        this.position = position;
        this.committedAt = committedAt;
        this.snapshot = snapshot;
    }

    public String table() { return table; }
    public Op op() { return op; }
    public Object[] values() { return values; }
    public Object value(int i) { return values[i]; }
    public Object[] before() { return before; }
    public String recordId() { return recordId; }
    public long eventTime() { return eventTime; }
    public String position() { return position; }
    public long committedAt() { return committedAt; }
    public boolean snapshot() { return snapshot; }

    @Override public boolean equals(Object o) {
        if (!(o instanceof ArusRecord r)) return false;
        return table.equals(r.table) && op == r.op && Arrays.deepEquals(values, r.values)
                && Arrays.deepEquals(before, r.before) && recordId.equals(r.recordId) && eventTime == r.eventTime
                && Objects.equals(position, r.position) && committedAt == r.committedAt && snapshot == r.snapshot;
    }

    @Override public int hashCode() { return Objects.hash(table, op, recordId, Arrays.deepHashCode(values)); }

    @Override public String toString() {
        return table + "/" + op.code + " " + recordId + " " + Arrays.deepToString(values) + (snapshot ? " (snapshot)" : "");
    }
}
