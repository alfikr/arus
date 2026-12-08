package dev.arus.connector.cdc.postgres;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.ArusRecordTypeInfo;
import dev.arus.spi.LogicalType;
import dev.arus.spi.Schema;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * Debezium change event → {@link ArusRecord}, straight from the Connect {@link Struct}, with values converted to
 * the logical types of the port schema. Operations the pipeline does not listen to are dropped here, at the
 * source (spec §5.6).
 */
final class RecordConverter implements DebeziumDeserializationSchema<ArusRecord> {
    private static final long serialVersionUID = 1L;

    private final Schema schema;
    private final Set<ArusRecord.Op> listen;
    private final String connector;
    private transient Map<String, int[]> pkIndex;

    RecordConverter(Schema schema, Set<ArusRecord.Op> listen, String connector) {
        this.schema = schema;
        this.listen = listen;
        this.connector = connector;
    }

    @Override
    public void deserialize(SourceRecord record, Collector<ArusRecord> out) throws Exception {
        if (!(record.value() instanceof Struct value) || value.schema().field("op") == null) return;  // heartbeat, tombstone
        ArusRecord.Op op = ArusRecord.Op.of(value.getString("op").charAt(0));
        if (!listen.contains(op)) return;
        Struct source = value.getStruct("source");
        String table = source.getString("schema") + "." + source.getString("table");
        Schema.Table t = schema.table(table);
        if (t == null) return;
        Struct after = value.getStruct("after"), before = value.getStruct("before");
        Object[] row = toRow(t, op == ArusRecord.Op.DELETE ? before : after);
        Object[] prior = op == ArusRecord.Op.DELETE || before == null ? null : toRow(t, before);
        Long lsn = source.getInt64("lsn");
        Long ts = source.getInt64("ts_ms");
        out.collect(new ArusRecord(table, op, row, prior, recordId(t, row), ArusRecord.NO_TIME,
                lsn == null ? null : String.format("%016X", lsn), ts == null ? ArusRecord.NO_TIME : ts,
                op == ArusRecord.Op.READ));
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

    private static Object[] toRow(Schema.Table t, Struct s) {
        Object[] row = new Object[t.fields().size()];
        if (s == null) return row;
        for (int i = 0; i < row.length; i++) {
            Schema.Field f = t.fields().get(i);
            Field cf = s.schema().field(f.name());
            if (cf != null) row[i] = convert(s.get(cf), cf.schema().name(), f);
        }
        return row;
    }

    static Object convert(Object v, String connectName, Schema.Field f) {
        if (v == null) return null;
        LogicalType t = f.type();
        String n = connectName == null ? "" : connectName;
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
                case "io.debezium.time.MicroTime" -> ((Number) v).longValue() * 1_000L;
                case "io.debezium.time.NanoTime" -> ((Number) v).longValue();
                default -> ((Number) v).longValue() * 1_000_000L;   // io.debezium.time.Time: millis
            });
            case TIMESTAMP -> {
                long x = ((Number) v).longValue();
                Instant i = switch (n) {
                    case "io.debezium.time.MicroTimestamp" -> Instant.ofEpochSecond(Math.floorDiv(x, 1_000_000L), Math.floorMod(x, 1_000_000L) * 1_000L);
                    case "io.debezium.time.NanoTimestamp" -> Instant.ofEpochSecond(Math.floorDiv(x, 1_000_000_000L), Math.floorMod(x, 1_000_000_000L));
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
