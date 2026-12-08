package dev.arus.runtime.expr;

import java.util.Set;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;

/**
 * The allow-list of the expression subset (spec §5.2): every function here passed the parity test against Flink SQL
 * ({@code FlinkParityTest}). A function is added only together with its parity cases.
 */
final class Functions {
    private Functions() {}

    static final Set<SqlKind> KINDS = Set.of(
            SqlKind.AND, SqlKind.OR, SqlKind.NOT,
            SqlKind.EQUALS, SqlKind.NOT_EQUALS, SqlKind.LESS_THAN, SqlKind.LESS_THAN_OR_EQUAL,
            SqlKind.GREATER_THAN, SqlKind.GREATER_THAN_OR_EQUAL,
            SqlKind.IS_NULL, SqlKind.IS_NOT_NULL, SqlKind.IS_TRUE, SqlKind.IS_FALSE, SqlKind.IS_NOT_TRUE, SqlKind.IS_NOT_FALSE,
            SqlKind.PLUS, SqlKind.MINUS, SqlKind.TIMES, SqlKind.DIVIDE, SqlKind.MOD, SqlKind.MINUS_PREFIX, SqlKind.PLUS_PREFIX,
            SqlKind.CASE, SqlKind.COALESCE, SqlKind.NULLIF, SqlKind.IN, SqlKind.NOT_IN, SqlKind.BETWEEN,
            SqlKind.LIKE, SqlKind.CAST, SqlKind.TRIM, SqlKind.POSITION, SqlKind.EXTRACT, SqlKind.FLOOR, SqlKind.CEIL);

    static final Set<String> NAMES = Set.of(
            "||", "UPPER", "LOWER", "CHAR_LENGTH", "CHARACTER_LENGTH", "SUBSTRING", "ABS", "MOD", "REPLACE",
            "NOT BETWEEN", "NOT LIKE", "ROUND", "NULLIF", "COALESCE", "TRIM", "POSITION", "FLOOR", "CEIL", "CEILING");

    static void check(SqlCall call) {
        if (KINDS.contains(call.getKind()) || NAMES.contains(call.getOperator().getName().toUpperCase())) return;
        throw new Expr.CompileError("function " + call.getOperator().getName() + " is not in the expression subset");
    }

    /** Keywords that the parser keeps as identifiers inside some calls. */
    static boolean isSymbolOperand(SqlCall parent, SqlIdentifier id) {
        return parent.getKind() == SqlKind.EXTRACT || parent.getKind() == SqlKind.TRIM
                || parent.getKind() == SqlKind.FLOOR || parent.getKind() == SqlKind.CEIL;
    }
}
