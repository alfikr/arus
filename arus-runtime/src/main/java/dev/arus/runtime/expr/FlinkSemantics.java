package dev.arus.runtime.expr;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.List;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.schema.ScalarFunction;
import org.apache.calcite.schema.impl.ScalarFunctionImpl;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;

/**
 * Where Calcite's runtime and Flink SQL's runtime disagree, the evaluator follows Flink (D.3: one language). Every
 * rewrite here was found by {@code FlinkParityTest}:
 * <ul>
 * <li>CAST to DECIMAL from DOUBLE, DECIMAL, integers and text: Flink rounds HALF_UP (doubles from their shortest
 *     decimal form) and gives NULL above p digits; Calcite truncates and does not check precision;</li>
 * <li>DECIMAL division: Flink divides with 34 significant digits, Calcite with 16;</li>
 * <li>ROUND(DECIMAL, n): Flink changes the type to DECIMAL(p - s + n + 1, n).</li>
 * </ul>
 */
public final class FlinkSemantics {   // public: called from generated code
    private FlinkSemantics() {}

    // --- runtime, called from generated code: boxed, null in → null out --------------------

    public static BigDecimal castDoubleToDecimal(Double v, int p, int s) {
        if (v == null || v.isNaN() || v.isInfinite()) return null;
        return fit(BigDecimal.valueOf(v), p, s);
    }

    public static BigDecimal castDecimalToDecimal(BigDecimal v, int p, int s) { return v == null ? null : fit(v, p, s); }

    public static BigDecimal castLongToDecimal(Long v, int p, int s) { return v == null ? null : fit(BigDecimal.valueOf(v), p, s); }

    /** Invalid text is an error (Flink fails the job; Arus turns it into NULL and counts it, spec §5.2). */
    public static BigDecimal castStringToDecimal(String v, int p, int s) {
        return v == null ? null : fit(new BigDecimal(v.trim()), p, s);
    }

    public static BigDecimal divideDecimal(BigDecimal a, BigDecimal b, int p, int s) {
        if (a == null || b == null) return null;
        return fit(a.divide(b, MathContext.DECIMAL128), p, s);
    }

    public static BigDecimal roundDecimal(BigDecimal v, int r, int p, int s) {
        if (v == null) return null;
        return fit(v.setScale(r, RoundingMode.HALF_UP), p, s);
    }

    static BigDecimal fit(BigDecimal v, int p, int s) {
        BigDecimal r = v.setScale(s, RoundingMode.HALF_UP);
        return r.precision() - r.scale() > p - s ? null : r;
    }

    // --- compile time ---------------------------------------------------------------------

    private static final ScalarFunction FROM_DOUBLE = fn("castDoubleToDecimal");
    private static final ScalarFunction FROM_DECIMAL = fn("castDecimalToDecimal");
    private static final ScalarFunction FROM_LONG = fn("castLongToDecimal");
    private static final ScalarFunction FROM_STRING = fn("castStringToDecimal");
    private static final ScalarFunction DIVIDE = fn("divideDecimal");
    private static final ScalarFunction ROUND = fn("roundDecimal");

    private static ScalarFunction fn(String name) { return ScalarFunctionImpl.create(FlinkSemantics.class, name); }

    static RexNode rewrite(RexNode rex, RexBuilder rb) {
        RelDataTypeFactory tf = rb.getTypeFactory();
        return rex.accept(new RexShuttle() {
            @Override
            public RexNode visitCall(RexCall call) {
                RexCall c = (RexCall) super.visitCall(call);
                SqlTypeName out = c.getType().getSqlTypeName();
                if (c.getKind() == SqlKind.CAST && out == SqlTypeName.DECIMAL) {
                    RexNode arg = c.getOperands().get(0);
                    ScalarFunction f = switch (arg.getType().getSqlTypeName()) {
                        case DOUBLE, FLOAT, REAL -> FROM_DOUBLE;
                        case DECIMAL -> FROM_DECIMAL;
                        case TINYINT, SMALLINT, INTEGER, BIGINT -> FROM_LONG;
                        case CHAR, VARCHAR -> FROM_STRING;
                        default -> null;
                    };
                    if (f == null) return c;
                    RexNode in = arg;
                    if (f == FROM_LONG) in = rb.makeCast(nullable(tf, tf.createSqlType(SqlTypeName.BIGINT)), arg);
                    if (f == FROM_DOUBLE && arg.getType().getSqlTypeName() != SqlTypeName.DOUBLE)
                        in = rb.makeCast(nullable(tf, tf.createSqlType(SqlTypeName.DOUBLE)), arg);
                    return call(rb, tf, "FLINK_CAST_DECIMAL", f, c.getType(), in, lit(rb, c.getType().getPrecision()),
                            lit(rb, c.getType().getScale()));
                }
                if (c.getKind() == SqlKind.DIVIDE && out == SqlTypeName.DECIMAL) {
                    RexNode a = toDecimal(rb, tf, c.getOperands().get(0)), b = toDecimal(rb, tf, c.getOperands().get(1));
                    return call(rb, tf, "FLINK_DIVIDE", DIVIDE, c.getType(), a, b, lit(rb, c.getType().getPrecision()),
                            lit(rb, c.getType().getScale()));
                }
                if ("ROUND".equals(c.getOperator().getName()) && out == SqlTypeName.DECIMAL && c.getOperands().size() == 2
                        && c.getOperands().get(1) instanceof RexLiteral l) {
                    RelDataType in = c.getOperands().get(0).getType();
                    int r = l.getValueAs(Integer.class);
                    int[] ps = FlinkTypeSystem.round(in.getPrecision(), in.getScale(), r);
                    RelDataType t = tf.createSqlType(SqlTypeName.DECIMAL, ps[0], ps[1]);
                    return call(rb, tf, "FLINK_ROUND", ROUND, t, c.getOperands().get(0), lit(rb, r), lit(rb, ps[0]), lit(rb, ps[1]));
                }
                return c;
            }
        });
    }

    private static RexNode toDecimal(RexBuilder rb, RelDataTypeFactory tf, RexNode n) {
        if (n.getType().getSqlTypeName() == SqlTypeName.DECIMAL) return n;
        return rb.makeCast(tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.DECIMAL, 19, 0), n.getType().isNullable()), n);
    }

    private static RelDataType nullable(RelDataTypeFactory tf, RelDataType t) { return tf.createTypeWithNullability(t, true); }

    private static RexNode lit(RexBuilder rb, int v) {
        return rb.makeLiteral(v, rb.getTypeFactory().createSqlType(SqlTypeName.INTEGER));
    }

    /** The result is nullable: these functions give NULL on overflow. */
    private static RexNode call(RexBuilder rb, RelDataTypeFactory tf, String name, ScalarFunction f, RelDataType type,
                                RexNode... args) {
        RelDataType t = tf.createTypeWithNullability(type, true);
        @SuppressWarnings("deprecation")
        SqlUserDefinedFunction op = new SqlUserDefinedFunction(new SqlIdentifier(name, SqlParserPos.ZERO),
                ReturnTypes.explicit(t), null, OperandTypes.VARIADIC, null, f);
        return rb.makeCall(t, op, List.of(args));
    }
}
