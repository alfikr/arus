package dev.arus.connector.cdc.postgres;

import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import java.util.Map;

/**
 * The logical type a Debezium column schema stands for, to tell whether a change event still fits the port schema
 * read from the catalog when the job was built. Precision and length come from schema parameters when Debezium
 * gives them ({@code connect.decimal.precision}, and {@code __debezium.source.column.length} with
 * {@code column.propagate.source.type}); when it does not, they are assumed to be the port's.
 */
final class ColumnTypes {
    private ColumnTypes() {}

    static final String LENGTH = "__debezium.source.column.length";

    /** null when the column schema is not one this plugin reads. */
    static LogicalType of(org.apache.kafka.connect.data.Schema s, LogicalType port) {
        String n = s.name() == null ? "" : s.name();
        Map<String, String> params = s.parameters() == null ? Map.of() : s.parameters();
        return switch (s.type()) {
            case BOOLEAN -> LogicalType.of(Kind.BOOLEAN);
            case INT8, INT16 -> LogicalType.of(Kind.INT);
            case INT32 -> switch (n) {
                case "io.debezium.time.Date", "org.apache.kafka.connect.data.Date" -> LogicalType.of(Kind.DATE);
                case "io.debezium.time.Time", "org.apache.kafka.connect.data.Time" -> LogicalType.temporal(Kind.TIME, 3);
                case "" -> LogicalType.of(Kind.INT);
                default -> null;
            };
            case INT64 -> switch (n) {
                case "io.debezium.time.MicroTime" -> LogicalType.temporal(Kind.TIME, 6);
                case "io.debezium.time.NanoTime" -> LogicalType.temporal(Kind.TIME, 9);
                case "io.debezium.time.Timestamp", "org.apache.kafka.connect.data.Timestamp" -> LogicalType.temporal(Kind.TIMESTAMP, 3);
                case "io.debezium.time.MicroTimestamp" -> LogicalType.temporal(Kind.TIMESTAMP, 6);
                case "io.debezium.time.NanoTimestamp" -> LogicalType.temporal(Kind.TIMESTAMP, 9);
                case "" -> LogicalType.of(Kind.BIGINT);
                default -> null;
            };
            case FLOAT32 -> LogicalType.of(Kind.FLOAT);
            case FLOAT64 -> LogicalType.of(Kind.DOUBLE);
            case BYTES -> switch (n) {
                case "org.apache.kafka.connect.data.Decimal" -> {
                    int scale = Integer.parseInt(params.getOrDefault("scale", "0"));
                    String p = params.get("connect.decimal.precision");
                    int precision = p != null ? Integer.parseInt(p)
                            : port != null && port.kind() == Kind.DECIMAL ? port.precision() - port.scale() + scale : 38;
                    yield precision >= 1 && scale <= precision ? LogicalType.decimal(precision, scale) : null;
                }
                case "" -> LogicalType.of(Kind.BYTES);
                default -> null;
            };
            case STRING -> switch (n) {
                case "io.debezium.time.ZonedTimestamp" -> LogicalType.temporal(Kind.TIMESTAMP_LTZ, 0);   // precision not carried
                case "io.debezium.data.Json" -> LogicalType.of(Kind.JSON);
                case "io.debezium.data.Uuid" -> LogicalType.string(36);
                case "" -> {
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
    static boolean fits(org.apache.kafka.connect.data.Schema s, LogicalType port) {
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
