package dev.arus.connector.cdc.common;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.ArusRecordTypeInfo;
import dev.arus.spi.LogicalType;
import dev.arus.spi.PipelineStop;
import dev.arus.spi.Schema;
import dev.arus.spi.SchemaChange;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.Collector;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * Debezium change event → {@link ArusRecord}, straight from the Connect {@link Struct}, with values converted to
 * the logical types of the port schema. Operations the pipeline does not listen to are dropped here, at the
 * source, and counted (spec §5.6).
 *
 * Schema changes (spec §5.8) show here first: each event carries the table schema it was written with, which is
 * compared with the port schema read from the catalog when the job was built.
 * - A port column the event lacks was dropped or renamed, unless the event is older than the build (its position
 *   is below {@code buildPosition}): a replay after restore reads events from before a column was added. Those get
 *   NULL.
 * - A column the port lacks is new; {@link SchemaChange} decides. Events older than the build may still hold a
 *   column dropped since; they are read without it.
 * - A port column whose type no longer fits changed type.
 * Anything the pipeline cannot follow throws {@link PipelineStop}, which Flink does not restart.
 */
public final class RecordConverter implements DebeziumDeserializationSchema<ArusRecord> {
    private static final long serialVersionUID = 1L;
    private static final String[] OP_NAMES = {"snapshot", "insert", "update", "delete", "truncate"};

    private final Schema schema;
    private final Set<ArusRecord.Op> listen;
    private final String connector;
    private final SchemaChange onChange;
    private final Positions positions;
    /** Source position when the job was built, after the catalog was read; null when unknown. */
    private final String buildPosition;
    private transient Map<String, int[]> pkIndex;
    private transient Map<org.apache.kafka.connect.data.Schema, Diff> diffs;
    private transient Set<String> droppedSeen;
    private transient Counter[] skipped, records;
    private transient Counter droppedColumns;

    /**
     * @param positions     reads an event's position from its {@code source} block
     * @param buildPosition the position when the job was built, as {@code positions} writes it; null when unknown,
     *                      and then no event counts as older
     */
    public RecordConverter(Schema schema, Set<ArusRecord.Op> listen, String connector, SchemaChange onChange,
                           Positions positions, String buildPosition) {
        this.schema = schema;
        this.listen = listen;
        this.connector = connector;
        this.onChange = onChange;
        this.positions = positions;
        this.buildPosition = buildPosition;
    }

    /** Called by {@link MeteredSource} on the task, before the reader starts. */
    public void open(MetricGroup metrics) {
        skipped = new Counter[OP_NAMES.length];
        records = new Counter[OP_NAMES.length];
        for (int i = 0; i < OP_NAMES.length; i++) {
            skipped[i] = metrics.addGroup("op", OP_NAMES[i]).counter("cdc_skipped_total");
            records[i] = metrics.addGroup("op", OP_NAMES[i]).counter("cdc_records_total");
        }
        droppedColumns = metrics.counter("schema_dropped_columns_total");
    }

    private static int opIndex(ArusRecord.Op op) {
        return switch (op) {
            case READ, NONE -> 0;
            case CREATE -> 1;
            case UPDATE -> 2;
            case DELETE -> 3;
            case TRUNCATE -> 4;
        };
    }

    /** How one Debezium table schema relates to the port table; computed once per schema object. */
    private record Diff(org.apache.kafka.connect.data.Field[] source, List<String> missing, List<Schema.Field> added,
                        List<String> unreadable, List<String> retyped) {}

    @Override
    public void deserialize(SourceRecord record, Collector<ArusRecord> out) throws Exception {
        if (!(record.value() instanceof Struct value) || value.schema().field("op") == null) return;  // heartbeat, tombstone
        ArusRecord.Op op = ArusRecord.Op.of(value.getString("op").charAt(0));
        if (!listen.contains(op)) {
            if (skipped != null) skipped[opIndex(op)].inc();
            return;
        }
        Struct source = value.getStruct("source");
        String table = source.getString("schema") + "." + source.getString("table");
        Schema.Table t = schema.table(table);
        if (t == null) return;
        if (op == ArusRecord.Op.TRUNCATE) {
            // no row: values all NULL, the table as record id (truncate.handling.mode include)
            Long ts = source.getInt64("ts_ms");
            if (records != null) records[opIndex(op)].inc();
            out.collect(new ArusRecord(table, op, new Object[t.fields().size()], null, table, ArusRecord.NO_TIME,
                    positions.of(source), ts == null ? ArusRecord.NO_TIME : ts, false));
            return;
        }
        Struct after = value.getStruct("after"), before = value.getStruct("before");
        Struct main = op == ArusRecord.Op.DELETE ? before : after;
        String position = positions.of(source);
        Diff d = main == null ? null : diff(t, main.schema());
        if (d != null) check(t, d, op != ArusRecord.Op.READ && position != null && buildPosition != null
                && position.compareTo(buildPosition) < 0);
        Object[] row = toRow(t, d, main);
        Object[] prior = op == ArusRecord.Op.DELETE || before == null ? null : toRow(t, diff(t, before.schema()), before);
        Long ts = source.getInt64("ts_ms");
        if (records != null) records[opIndex(op)].inc();
        out.collect(new ArusRecord(table, op, row, prior, recordId(t, row), ArusRecord.NO_TIME,
                position, ts == null ? ArusRecord.NO_TIME : ts, op == ArusRecord.Op.READ));
    }

    private Diff diff(Schema.Table t, org.apache.kafka.connect.data.Schema s) {
        if (diffs == null) diffs = new IdentityHashMap<>();
        return diffs.computeIfAbsent(s, x -> {
            org.apache.kafka.connect.data.Field[] src = new org.apache.kafka.connect.data.Field[t.fields().size()];
            List<String> missing = new ArrayList<>(), unreadable = new ArrayList<>(), retyped = new ArrayList<>();
            List<Schema.Field> added = new ArrayList<>();
            for (int i = 0; i < src.length; i++) {
                Schema.Field f = t.fields().get(i);
                src[i] = x.field(f.name());
                if (src[i] == null) missing.add(f.name());
                else if (!ColumnTypes.fits(src[i].schema(), f.type())) retyped.add(f.name());
            }
            for (org.apache.kafka.connect.data.Field cf : x.fields()) {
                if (t.field(cf.name()) != null) continue;
                LogicalType lt = ColumnTypes.of(cf.schema(), null);
                if (lt == null) unreadable.add(cf.name());
                else added.add(new Schema.Field(cf.name(), lt, cf.schema().isOptional()));
            }
            return new Diff(src, missing, added, unreadable, retyped);
        });
    }

    /** @param old the event was written before the job was built (a replay), see the class comment */
    private void check(Schema.Table t, Diff d, boolean old) {
        if (!d.retyped().isEmpty())
            throw new PipelineStop(PipelineStop.Status.SCHEMA_CHANGED, t.name(), "column(s) " + d.retyped()
                    + " changed type; values no longer fit the pipeline's schema");
        if (old) return;
        if (!d.missing().isEmpty())
            throw new PipelineStop(PipelineStop.Status.SCHEMA_CHANGED, t.name(), "column(s) " + d.missing()
                    + " are no longer in the source table (dropped or renamed)");
        if (d.added().isEmpty() && d.unreadable().isEmpty()) return;
        List<String> names = new ArrayList<>(d.unreadable());
        d.added().forEach(f -> names.add(f.name()));
        switch (onChange) {
            case FAIL -> throw new PipelineStop(PipelineStop.Status.SCHEMA_CHANGED, t.name(), "new column(s) " + names
                    + " (schema_change: fail)");
            case IGNORE -> {
                if (droppedSeen == null) droppedSeen = new HashSet<>();
                for (String n : names)
                    if (droppedSeen.add(t.name() + "." + n) && droppedColumns != null) droppedColumns.inc();
            }
            case EVOLVE -> {
                if (!d.unreadable().isEmpty())
                    throw new PipelineStop(PipelineStop.Status.SCHEMA_CHANGED, t.name(), "new column(s) "
                            + d.unreadable() + " have a type the pipeline cannot read");
                List<String> notNull = d.added().stream().filter(f -> !f.nullable()).map(Schema.Field::name).toList();
                if (!notNull.isEmpty())
                    throw new PipelineStop(PipelineStop.Status.SCHEMA_CHANGED, t.name(), "new column(s) " + notNull
                            + " are NOT NULL; schema_change: evolve adds nullable columns only");
                throw new PipelineStop(PipelineStop.Status.SCHEMA_EVOLVED, t.name(), "new column(s) " + names, d.added());
            }
        }
    }

    private String recordId(Schema.Table t, Object[] row) throws Exception {
        if (pkIndex == null) {
            pkIndex = new HashMap<>();
            for (Schema.Table x : schema.tables()) pkIndex.put(x.name(), x.primaryKey().stream().mapToInt(x::indexOf).toArray());
        }
        int[] pk = pkIndex.get(t.name());
        StringBuilder b = new StringBuilder(t.name()).append(':');
        if (pk.length > 0) {
            for (int i = 0; i < pk.length; i++) b.append(i == 0 ? "" : ",").append(row[pk[i]]);
            return b.toString();
        }
        // No primary key: the row content is the only identity that is stable on replay.
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        for (Object v : row) md.update(String.valueOf(v instanceof byte[] a ? HexFormat.of().formatHex(a) : v)
                .getBytes(StandardCharsets.UTF_8));
        return b.append('#').append(HexFormat.of().formatHex(md.digest(), 0, 12)).toString();
    }

    private static Object[] toRow(Schema.Table t, Diff d, Struct s) {
        Object[] row = new Object[t.fields().size()];
        if (s == null) return row;
        for (int i = 0; i < row.length; i++) {
            org.apache.kafka.connect.data.Field cf = d.source()[i];
            if (cf != null) row[i] = convert(s.get(cf), cf.schema().name(), t.fields().get(i));
        }
        return row;
    }

    public static Object convert(Object v, String connectName, Schema.Field f) {
        if (v == null) return null;
        LogicalType t = f.type();
        ColumnTypes.Name n = ColumnTypes.name(connectName);   // not a string switch: see ColumnTypes.Name
        return switch (t.kind()) {
            case BOOLEAN -> (Boolean) v;
            case INT -> ((Number) v).intValue();
            case BIGINT -> ((Number) v).longValue();
            case FLOAT -> ((Number) v).floatValue();
            case DOUBLE -> ((Number) v).doubleValue();
            case DECIMAL -> (v instanceof BigDecimal d ? d : new BigDecimal(v.toString())).setScale(t.scale());
            case STRING, JSON -> v.toString();
            case BYTES -> v instanceof ByteBuffer bb ? bytes(bb) : (byte[]) v;
            case DATE -> LocalDate.ofEpochDay(((Number) v).longValue());
            case TIME -> LocalTime.ofNanoOfDay(switch (n) {
                case MICRO_TIME -> ((Number) v).longValue() * 1_000L;
                case NANO_TIME -> ((Number) v).longValue();
                default -> ((Number) v).longValue() * 1_000_000L;   // io.debezium.time.Time: millis
            });
            case TIMESTAMP -> {
                long x = ((Number) v).longValue();
                Instant i = switch (n) {
                    case MICRO_TIMESTAMP -> Instant.ofEpochSecond(Math.floorDiv(x, 1_000_000L), Math.floorMod(x, 1_000_000L) * 1_000L);
                    case NANO_TIMESTAMP -> Instant.ofEpochSecond(Math.floorDiv(x, 1_000_000_000L), Math.floorMod(x, 1_000_000_000L));
                    default -> Instant.ofEpochMilli(x);
                };
                yield LocalDateTime.ofInstant(i, ZoneOffset.UTC);
            }
            case TIMESTAMP_LTZ -> Instant.parse(v.toString());   // io.debezium.time.ZonedTimestamp, ISO-8601
        };
    }

    private static byte[] bytes(ByteBuffer bb) {
        byte[] b = new byte[bb.remaining()];
        bb.duplicate().get(b);
        return b;
    }

    @Override public TypeInformation<ArusRecord> getProducedType() { return new ArusRecordTypeInfo(schema); }
}
