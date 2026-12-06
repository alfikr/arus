package arus.spike.expr;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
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
 * Where Calcite's runtime and Flink SQL's runtime disagree, the evaluator follows Flink: a `sql`
 * node and an expression must give the same answer (D.3: one language).
 *
 * Found so far: CAST to DECIMAL(p, s). Calcite truncates extra digits and does not check
 * precision; Flink (DecimalDataUtils.castFrom / castToDecimal) rounds HALF_UP from the shortest
 * decimal form of a double (BigDecimal.valueOf) and gives NULL when the value needs more than p digits.
 */
public final class FlinkSemantics {   // public: called from generated code
    private FlinkSemantics() {}

    // --- runtime, called from the generated code ---------------------------------------------

    // Primitive parameters: Janino does not box, and the generated code already returns NULL for a
    // NULL argument before calling (strict null policy).
    public static BigDecimal castDoubleToDecimal(double v, int p, int s) {
        if (Double.isNaN(v) || Double.isInfinite(v)) return null;
        return fit(BigDecimal.valueOf(v), p, s);
    }

    public static BigDecimal castDecimalToDecimal(BigDecimal v, int p, int s) {
        return v == null ? null : fit(v, p, s);
    }

    public static BigDecimal castLongToDecimal(long v, int p, int s) {
        return fit(BigDecimal.valueOf(v), p, s);
    }

    static BigDecimal fit(BigDecimal v, int p, int s) {
        BigDecimal r = v.setScale(s, RoundingMode.HALF_UP);
        return r.precision() > p ? null : r;
    }

    // --- compile time: rewrite the resolved tree ---------------------------------------------

    private static final ScalarFunction FROM_DOUBLE = ScalarFunctionImpl.create(FlinkSemantics.class, "castDoubleToDecimal");
    private static final ScalarFunction FROM_DECIMAL = ScalarFunctionImpl.create(FlinkSemantics.class, "castDecimalToDecimal");
    private static final ScalarFunction FROM_LONG = ScalarFunctionImpl.create(FlinkSemantics.class, "castLongToDecimal");

    static RexNode rewrite(RexNode rex, RexBuilder rb) {
        RelDataTypeFactory tf = rb.getTypeFactory();
        return rex.accept(new RexShuttle() {
            @Override
            public RexNode visitCall(RexCall call) {
                RexCall c = (RexCall) super.visitCall(call);
                if (c.getKind() != SqlKind.CAST || c.getType().getSqlTypeName() != SqlTypeName.DECIMAL) return c;
                RexNode arg = c.getOperands().get(0);
                ScalarFunction fn = switch (arg.getType().getSqlTypeName()) {
                    case DOUBLE, FLOAT, REAL -> FROM_DOUBLE;
                    case DECIMAL -> FROM_DECIMAL;
                    case TINYINT, SMALLINT, INTEGER, BIGINT -> FROM_LONG;
                    default -> null;
                };
                if (fn == null) return c;
                RelDataType target = tf.createTypeWithNullability(c.getType(), true);   // NULL on overflow
                SqlUserDefinedFunction op = new SqlUserDefinedFunction(
                        new SqlIdentifier("FLINK_CAST_DECIMAL", SqlParserPos.ZERO),
                        ReturnTypes.explicit(target), null, OperandTypes.ANY, List.of(), fn);
                RexNode in = fn == FROM_LONG ? rb.makeCast(tf.createTypeWithNullability(
                        tf.createSqlType(SqlTypeName.BIGINT), arg.getType().isNullable()), arg) : arg;
                return rb.makeCall(target, op, List.of(in,
                        rb.makeLiteral(c.getType().getPrecision(), tf.createSqlType(SqlTypeName.INTEGER)),
                        rb.makeLiteral(c.getType().getScale(), tf.createSqlType(SqlTypeName.INTEGER))));
            }
        });
    }
}
