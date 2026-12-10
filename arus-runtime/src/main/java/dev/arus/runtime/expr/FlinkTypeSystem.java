package dev.arus.runtime.expr;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;

/**
 * Result types as Flink SQL derives them (Flink {@code LogicalTypeMerging}), so an expression and a {@code sql} node
 * agree on types as well as values: DECIMAL up to 38 digits, Flink's rules for + - * / and MOD, and CASE over text
 * literals of different length giving VARCHAR instead of padded CHAR. Found by {@code FlinkParityTest}.
 */
final class FlinkTypeSystem extends RelDataTypeSystemImpl {
    static final FlinkTypeSystem INSTANCE = new FlinkTypeSystem();
    static final int MAX = 38, MIN_ADJUSTED_SCALE = 6;
    /** Flink's STRING is VARCHAR(Integer.MAX_VALUE), and a VARCHAR without length is STRING. */
    static final int MAX_LENGTH = Integer.MAX_VALUE;

    @Override
    public int getDefaultPrecision(SqlTypeName t) {
        return switch (t) {
            case VARCHAR, VARBINARY -> MAX_LENGTH;
            default -> super.getDefaultPrecision(t);
        };
    }

    @Override
    public int getMaxPrecision(SqlTypeName t) {
        return switch (t) {
            case CHAR, VARCHAR, BINARY, VARBINARY -> MAX_LENGTH;
            case DECIMAL -> MAX;
            case TIMESTAMP, TIMESTAMP_WITH_LOCAL_TIME_ZONE, TIME -> 9;
            default -> super.getMaxPrecision(t);
        };
    }

    @Override
    public int getMaxScale(SqlTypeName t) { return t == SqlTypeName.DECIMAL ? MAX : super.getMaxScale(t); }

    @Override public boolean shouldConvertRaggedUnionTypesToVarying() { return true; }

    private static boolean applies(RelDataType a, RelDataType b) {
        return SqlTypeUtil.isExactNumeric(a) && SqlTypeUtil.isExactNumeric(b) && (SqlTypeUtil.isDecimal(a) || SqlTypeUtil.isDecimal(b));
    }

    private static RelDataType decimal(RelDataTypeFactory tf, int p, int s, RelDataType a, RelDataType b) {
        int[] ps = adjust(p, s);
        RelDataType t = tf.createSqlType(SqlTypeName.DECIMAL, ps[0], ps[1]);
        return tf.createTypeWithNullability(t, a.isNullable() || b.isNullable());
    }

    /** Flink {@code adjustPrecisionScale}: above 38 digits keep the integer part and at least 6 decimals. */
    static int[] adjust(int p, int s) {
        if (p <= MAX) return new int[] {p, s};
        int intDigits = p - s;
        int minScale = Math.min(s, MIN_ADJUSTED_SCALE);
        return new int[] {MAX, Math.max(MAX - intDigits, minScale)};
    }

    @Override
    public RelDataType deriveDecimalPlusType(RelDataTypeFactory tf, RelDataType a, RelDataType b) {
        if (!applies(a, b)) return null;
        int s = Math.max(a.getScale(), b.getScale());
        return decimal(tf, Math.max(a.getPrecision() - a.getScale(), b.getPrecision() - b.getScale()) + s + 1, s, a, b);
    }

    @Override
    public RelDataType deriveDecimalMultiplyType(RelDataTypeFactory tf, RelDataType a, RelDataType b) {
        if (!applies(a, b)) return null;
        return decimal(tf, a.getPrecision() + b.getPrecision() + 1, a.getScale() + b.getScale(), a, b);
    }

    @Override
    public RelDataType deriveDecimalDivideType(RelDataTypeFactory tf, RelDataType a, RelDataType b) {
        if (!applies(a, b)) return null;
        int s = Math.max(MIN_ADJUSTED_SCALE, a.getScale() + b.getPrecision() + 1);
        return decimal(tf, a.getPrecision() - a.getScale() + b.getScale() + s, s, a, b);
    }

    @Override
    public RelDataType deriveDecimalModType(RelDataTypeFactory tf, RelDataType a, RelDataType b) {
        if (!applies(a, b)) return null;
        int s = Math.max(a.getScale(), b.getScale());
        return decimal(tf, Math.min(a.getPrecision() - a.getScale(), b.getPrecision() - b.getScale()) + s, s, a, b);
    }

    /** Flink {@code findRoundDecimalType}. */
    static int[] round(int p, int s, int r) {
        if (r >= s) return new int[] {p, s};
        if (r < 0) return new int[] {Math.min(MAX, 1 + p - s), 0};
        return new int[] {Math.min(MAX, 1 + p - s + r), r};
    }
}
