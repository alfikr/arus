package dev.arus.runtime.expr;

import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import org.apache.calcite.avatica.util.ByteString;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Arus logical types ↔ Calcite types and values. Calcite keeps temporal values as numbers: DATE days, TIME millis of
 * day, TIMESTAMP and TIMESTAMP_LTZ epoch millis; computed timestamps therefore have millisecond precision.
 */
final class Types {
    private Types() {}

    static RelDataType toCalcite(RelDataTypeFactory tf, LogicalType t) {
        return switch (t.kind()) {
            case BOOLEAN -> tf.createSqlType(SqlTypeName.BOOLEAN);
            case INT -> tf.createSqlType(SqlTypeName.INTEGER);
            case BIGINT -> tf.createSqlType(SqlTypeName.BIGINT);
            case FLOAT -> tf.createSqlType(SqlTypeName.REAL);
            case DOUBLE -> tf.createSqlType(SqlTypeName.DOUBLE);
            case DECIMAL -> tf.createSqlType(SqlTypeName.DECIMAL, t.precision(), t.scale());
            case STRING -> t.bounded() ? tf.createSqlType(SqlTypeName.VARCHAR, t.precision()) : tf.createSqlType(SqlTypeName.VARCHAR);
            case JSON -> tf.createSqlType(SqlTypeName.VARCHAR);
            case BYTES -> tf.createSqlType(SqlTypeName.VARBINARY);
            case DATE -> tf.createSqlType(SqlTypeName.DATE);
            case TIME -> tf.createSqlType(SqlTypeName.TIME, Math.min(3, t.precision()));
            case TIMESTAMP -> tf.createSqlType(SqlTypeName.TIMESTAMP, Math.min(3, t.precision()));
            case TIMESTAMP_LTZ -> tf.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, Math.min(3, t.precision()));
        };
    }

    static LogicalType fromCalcite(RelDataType t) {
        return switch (t.getSqlTypeName()) {
            case BOOLEAN -> LogicalType.of(Kind.BOOLEAN);
            case TINYINT, SMALLINT, INTEGER -> LogicalType.of(Kind.INT);
            case BIGINT -> LogicalType.of(Kind.BIGINT);
            case REAL, FLOAT -> LogicalType.of(Kind.FLOAT);
            case DOUBLE -> LogicalType.of(Kind.DOUBLE);
            case DECIMAL -> LogicalType.decimal(t.getPrecision(), t.getScale());
            // Flink: STRING is VARCHAR(Integer.MAX_VALUE); a literal is CHAR(n), and functions keep declared lengths
            case CHAR, VARCHAR -> LogicalType.string(t.getPrecision() == RelDataType.PRECISION_NOT_SPECIFIED
                    || t.getPrecision() >= FlinkTypeSystem.MAX_LENGTH ? -1 : t.getPrecision());
            case BINARY, VARBINARY -> LogicalType.of(Kind.BYTES);
            case DATE -> LogicalType.of(Kind.DATE);
            case TIME -> LogicalType.temporal(Kind.TIME, t.getPrecision());
            case TIMESTAMP -> LogicalType.temporal(Kind.TIMESTAMP, t.getPrecision());
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> LogicalType.temporal(Kind.TIMESTAMP_LTZ, t.getPrecision());
            default -> throw new IllegalArgumentException(t.toString());
        };
    }

    static Object toInternal(LogicalType t, Object v) {
        if (v == null) return null;
        return switch (t.kind()) {
            case FLOAT -> v;
            case BYTES -> new ByteString((byte[]) v);
            case DATE -> (int) ((LocalDate) v).toEpochDay();
            case TIME -> (int) (((LocalTime) v).toNanoOfDay() / 1_000_000L);
            case TIMESTAMP -> ((LocalDateTime) v).toInstant(ZoneOffset.UTC).toEpochMilli();
            case TIMESTAMP_LTZ -> ((Instant) v).toEpochMilli();
            default -> v;
        };
    }

    static Object fromInternal(LogicalType t, Object v) {
        return switch (t.kind()) {
            case BOOLEAN, STRING, JSON -> v;
            case INT -> ((Number) v).intValue();
            case BIGINT -> ((Number) v).longValue();
            case FLOAT -> ((Number) v).floatValue();
            case DOUBLE -> ((Number) v).doubleValue();
            case DECIMAL -> {
                BigDecimal d = v instanceof BigDecimal b ? b : new BigDecimal(v.toString());
                if (d.scale() != t.scale()) d = d.setScale(t.scale(), java.math.RoundingMode.HALF_UP);
                // Flink: a decimal result that does not fit its type is NULL
                yield d.precision() - d.scale() > t.precision() - t.scale() ? null : d;
            }
            case BYTES -> v instanceof ByteString b ? b.getBytes() : (byte[]) v;
            case DATE -> LocalDate.ofEpochDay(((Number) v).longValue());
            case TIME -> LocalTime.ofNanoOfDay(((Number) v).longValue() * 1_000_000L);
            case TIMESTAMP -> LocalDateTime.ofEpochSecond(Math.floorDiv(((Number) v).longValue(), 1000L),
                    (int) Math.floorMod(((Number) v).longValue(), 1000L) * 1_000_000, ZoneOffset.UTC);
            case TIMESTAMP_LTZ -> Instant.ofEpochMilli(((Number) v).longValue());
        };
    }
}
