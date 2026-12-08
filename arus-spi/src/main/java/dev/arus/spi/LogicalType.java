package dev.arus.spi;

import java.io.Serializable;
import java.util.Objects;

/**
 * Arus logical type of a field (spec §5.8 "Pemetaan tipe"): ports carry these, never database types.
 *
 * Java value per kind: BOOLEAN Boolean, INT Integer, BIGINT Long, FLOAT Float, DOUBLE Double,
 * DECIMAL BigDecimal, STRING String, BYTES byte[], DATE LocalDate, TIME LocalTime (micros),
 * TIMESTAMP LocalDateTime (no zone), TIMESTAMP_LTZ Instant, JSON String (raw JSON text).
 */
public final class LogicalType implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Kind { BOOLEAN, INT, BIGINT, FLOAT, DOUBLE, DECIMAL, STRING, BYTES, DATE, TIME, TIMESTAMP, TIMESTAMP_LTZ, JSON }

    private final Kind kind;
    /** DECIMAL precision, or fractional-second digits for TIME/TIMESTAMP/TIMESTAMP_LTZ; -1 when unused. */
    private final int precision;
    /** DECIMAL scale; -1 when unused. */
    private final int scale;

    private LogicalType(Kind kind, int precision, int scale) {
        this.kind = Objects.requireNonNull(kind);
        this.precision = precision;
        this.scale = scale;
    }

    public static LogicalType of(Kind kind) {
        return switch (kind) {
            case DECIMAL -> throw new IllegalArgumentException("DECIMAL needs precision and scale");
            case TIME, TIMESTAMP, TIMESTAMP_LTZ -> new LogicalType(kind, 6, -1);
            default -> new LogicalType(kind, -1, -1);
        };
    }

    public static LogicalType decimal(int precision, int scale) {
        if (precision < 1 || scale < 0 || scale > precision)
            throw new IllegalArgumentException("invalid DECIMAL(" + precision + "," + scale + ")");
        return new LogicalType(Kind.DECIMAL, precision, scale);
    }

    public static LogicalType temporal(Kind kind, int fractionalDigits) {
        if (kind != Kind.TIME && kind != Kind.TIMESTAMP && kind != Kind.TIMESTAMP_LTZ)
            throw new IllegalArgumentException(kind + " has no fractional seconds");
        if (fractionalDigits < 0 || fractionalDigits > 9) throw new IllegalArgumentException("fractional digits 0..9");
        return new LogicalType(kind, fractionalDigits, -1);
    }

    public Kind kind() { return kind; }
    public int precision() { return precision; }
    public int scale() { return scale; }

    /**
     * Whether every value of this type fits {@code target} without losing information (spec §5.8:
     * lossy mappings are rejected at validation, never discovered at run time).
     */
    public boolean fitsInto(LogicalType target) {
        if (kind == target.kind) {
            return switch (kind) {
                case DECIMAL -> target.scale >= scale && target.precision - target.scale >= precision - scale;
                case TIME, TIMESTAMP, TIMESTAMP_LTZ -> target.precision >= precision;
                default -> true;
            };
        }
        return switch (kind) {
            case INT -> target.kind == Kind.BIGINT
                    || (target.kind == Kind.DECIMAL && target.precision - target.scale >= 10);
            case BIGINT -> target.kind == Kind.DECIMAL && target.precision - target.scale >= 19;
            case FLOAT -> target.kind == Kind.DOUBLE;
            case JSON -> target.kind == Kind.STRING;
            default -> false;
        };
    }

    @Override public boolean equals(Object o) {
        return o instanceof LogicalType t && t.kind == kind && t.precision == precision && t.scale == scale;
    }

    @Override public int hashCode() { return Objects.hash(kind, precision, scale); }

    @Override public String toString() {
        return switch (kind) {
            case DECIMAL -> "DECIMAL(" + precision + ", " + scale + ")";
            case TIME, TIMESTAMP, TIMESTAMP_LTZ -> kind + "(" + precision + ")";
            default -> kind.name();
        };
    }
}
