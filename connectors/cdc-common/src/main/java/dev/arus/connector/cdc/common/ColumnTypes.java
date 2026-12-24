package dev.arus.connector.cdc.common;

import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import java.util.Map;

/**
 * The logical type a Debezium column schema stands for, to tell whether a change event still fits the port schema
 * read from the catalog when the job was built. Precision and length come from schema parameters when Debezium
 * gives them ({@code connect.decimal.precision}, and {@code __debezium.source.column.length} with
 * {@code column.propagate.source.type}); when it does not, they are assumed to be the port's.
 */
public final class ColumnTypes {
    private ColumnTypes() {}

    public static final String LENGTH = "__debezium.source.column.length";

    /**
     * Connect schema names this plugin reads. Never {@code switch} on such names: the build relocates Debezium and
     * Kafka Connect, and with them their schema names as well as these string literals, but a string switch jumps by
     * hash codes that javac computed from the original names, so no case would ever match. A map's keys are literals
     * and are relocated like the names.
     */
    public enum Name { NONE, DATE, TIME, MICRO_TIME, NANO_TIME, TIMESTAMP, MICRO_TIMESTAMP, NANO_TIMESTAMP, DECIMAL,
        ZONED_TIMESTAMP, JSON, UUID, OTHER }

    private static final Map<String, Name> NAMES = Map.ofEntries(
            Map.entry("", Name.NONE),
            Map.entry("io.debezium.time.Date", Name.DATE),
            Map.entry("org.apache.kafka.connect.data.Date", Name.DATE),
            Map.entry("io.debezium.time.Time", Name.TIME),
            Map.entry("org.apache.kafka.connect.data.Time", Name.TIME),
            Map.entry("io.debezium.time.MicroTime", Name.MICRO_TIME),
            Map.entry("io.debezium.time.NanoTime", Name.NANO_TIME),
            Map.entry("io.debezium.time.Timestamp", Name.TIMESTAMP),
            Map.entry("org.apache.kafka.connect.data.Timestamp", Name.TIMESTAMP),
            Map.entry("io.debezium.time.MicroTimestamp", Name.MICRO_TIMESTAMP),
            Map.entry("io.debezium.time.NanoTimestamp", Name.NANO_TIMESTAMP),
            Map.entry("org.apache.kafka.connect.data.Decimal", Name.DECIMAL),
            Map.entry("io.debezium.time.ZonedTimestamp", Name.ZONED_TIMESTAMP),
            Map.entry("io.debezium.data.Json", Name.JSON),
            Map.entry("io.debezium.data.Uuid", Name.UUID));

    public static Name name(String connectName) {
        return NAMES.getOrDefault(connectName == null ? "" : connectName, Name.OTHER);
    }

    /** null when the column schema is not one this plugin reads. */
    public static LogicalType of(org.apache.kafka.connect.data.Schema s, LogicalType port) {
        Name n = name(s.name());
        Map<String, String> params = s.parameters() == null ? Map.of() : s.parameters();
        return switch (s.type()) {
            case BOOLEAN -> LogicalType.of(Kind.BOOLEAN);
            case INT8, INT16 -> LogicalType.of(Kind.INT);
            case INT32 -> switch (n) {
                case DATE -> LogicalType.of(Kind.DATE);
                case TIME -> LogicalType.temporal(Kind.TIME, 3);
                case NONE -> LogicalType.of(Kind.INT);
                default -> null;
            };
            case INT64 -> switch (n) {
                case MICRO_TIME -> LogicalType.temporal(Kind.TIME, 6);
                case NANO_TIME -> LogicalType.temporal(Kind.TIME, 9);
                case TIMESTAMP -> LogicalType.temporal(Kind.TIMESTAMP, 3);
                case MICRO_TIMESTAMP -> LogicalType.temporal(Kind.TIMESTAMP, 6);
                case NANO_TIMESTAMP -> LogicalType.temporal(Kind.TIMESTAMP, 9);
                case NONE -> LogicalType.of(Kind.BIGINT);
                default -> null;
            };
            case FLOAT32 -> LogicalType.of(Kind.FLOAT);
            case FLOAT64 -> LogicalType.of(Kind.DOUBLE);
            case BYTES -> switch (n) {
                case DECIMAL -> {
                    int scale = Integer.parseInt(params.getOrDefault("scale", "0"));
                    String p = params.get("connect.decimal.precision");
                    int precision = p != null ? Integer.parseInt(p)
                            : port != null && port.kind() == Kind.DECIMAL ? port.precision() - port.scale() + scale : 38;
                    yield precision >= 1 && scale <= precision ? LogicalType.decimal(precision, scale) : null;
                }
                case NONE -> LogicalType.of(Kind.BYTES);
                default -> null;
            };
            case STRING -> switch (n) {
                case ZONED_TIMESTAMP -> LogicalType.temporal(Kind.TIMESTAMP_LTZ, 0);   // precision not carried
                case JSON -> LogicalType.of(Kind.JSON);
                case UUID -> LogicalType.string(36);
                case NONE -> {
                    String len = params.get(LENGTH);
                    if (len != null) {
                        long l = Long.parseLong(len);
                        yield LogicalType.string(l <= 0 || l >= Integer.MAX_VALUE ? -1 : (int) l);
                    }
                    yield port != null && port.kind() == Kind.STRING ? port : LogicalType.of(Kind.STRING);
                }
                default -> null;
            };
            default -> null;
        };
    }

    /**
     * Whether values of the column schema fit the port type. Debezium groups fractional seconds into classes
     * (millis for 0–3 digits, micros for 4–6), so a temporal fits when its class is not above the port's.
     */
    public static boolean fits(org.apache.kafka.connect.data.Schema s, LogicalType port) {
        LogicalType t = of(s, port);
        if (t == null) return false;
        if (t.kind() == port.kind()) {
            switch (t.kind()) {
                case TIME, TIMESTAMP, TIMESTAMP_LTZ -> {
                    return t.precision() == 0 || digitClass(t.precision()) <= digitClass(port.precision());
                }
                default -> {}
            }
        }
        return t.fitsInto(port);
    }

    private static int digitClass(int digits) { return digits <= 3 ? 3 : digits <= 6 ? 6 : 9; }
}
