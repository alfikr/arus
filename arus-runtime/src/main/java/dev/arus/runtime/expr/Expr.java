package dev.arus.runtime.expr;

import dev.arus.spi.LogicalType;
import dev.arus.spi.Protection;
import dev.arus.spi.Schema;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TimeZone;
import org.apache.calcite.DataContext;
import org.apache.calcite.adapter.java.JavaTypeFactory;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.QueryProvider;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutable;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;

/**
 * One pipeline expression (spec §5.2 "Ekspresi"): the SQL expression subset, compiled once to bytecode with Calcite
 * and evaluated per record inside any Arus operator, without the Flink planner (spike sql-expr, D.3).
 *
 * <ol>
 * <li>parse exactly one expression; subqueries and OVER are refused;</li>
 * <li>check the expression <em>as written</em>: only functions of the allow-list ({@link Functions}), only fields of
 *     the port, protected fields only passed through or tested for NULL (spec §5.10); record what it reads;</li>
 * <li>validate {@code SELECT <expr> FROM R} against the port schema with implicit casts off;</li>
 * <li>rewrite functions whose Calcite runtime differs from Flink SQL ({@link FlinkSemantics});</li>
 * <li>Janino bytecode.</li>
 * </ol>
 * A {@link Compiled} is cheap to keep but not serializable; operators keep the text and compile in {@code open()}.
 */
public final class Expr {
    private Expr() {}

    /** Where the expression runs. {@code DERIVE} runs in the protect operator and reads plaintext (spec §5.10). */
    public enum Use { FILTER, MAP, DERIVE }

    public static final class CompileError extends RuntimeException {
        public CompileError(String m) { super(m); }
    }

    static final SqlParser.Config PARSER = SqlParser.config()
            .withCaseSensitive(true)
            .withUnquotedCasing(Casing.UNCHANGED)
            .withQuotedCasing(Casing.UNCHANGED);

    /**
     * @param fields the input fields; for {@code DERIVE} protected fields are read as their plain type
     */
    public static Compiled compile(String sql, List<Schema.Field> fields, Use use) {
        SqlNode expr;
        try {
            expr = SqlParser.create(sql, PARSER).parseExpression();
        } catch (SqlParseException e) {
            throw new CompileError("syntax: " + firstLine(e.getMessage()));
        }
        Set<String> reads = new LinkedHashSet<>();
        checkWritten(expr, null, fields, use, reads);

        SchemaPlus root = Frameworks.createRootSchema(false);
        root.add("R", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory tf) {
                RelDataTypeFactory.Builder b = tf.builder();
                for (Schema.Field f : fields) {
                    LogicalType t = f.isProtected() && use == Use.DERIVE ? f.protection().plainType() : f.type();
                    b.add(f.name(), tf.createTypeWithNullability(Types.toCalcite(tf, t), f.nullable()));
                }
                return b.build();
            }
        });
        // Flink's names for unbounded text and bytes
        root.add("STRING", tf -> tf.createSqlType(SqlTypeName.VARCHAR, Integer.MAX_VALUE));
        root.add("BYTES", tf -> tf.createSqlType(SqlTypeName.VARBINARY, Integer.MAX_VALUE));
        FrameworkConfig cfg = Frameworks.newConfigBuilder().defaultSchema(root).parserConfig(PARSER)
                .typeSystem(FlinkTypeSystem.INSTANCE)
                // no implicit casts: "amount + status" is a type error, not a cast at runtime
                .sqlValidatorConfig(SqlValidator.Config.DEFAULT.withTypeCoercionEnabled(false))
                .build();
        Planner planner = Frameworks.getPlanner(cfg);
        RelNode rel;
        try {
            // the expression on its own line, so a trailing "--" comment cannot swallow FROM
            rel = planner.rel(planner.validate(planner.parse("SELECT\n" + sql + "\nFROM R"))).project();
        } catch (Exception e) {
            throw new CompileError(firstLine(rootCause(e)));
        }
        RexNode rex;
        RelDataType input;
        if (rel instanceof Project p && p.getInput() instanceof TableScan) {
            rex = p.getProjects().get(0);
            input = p.getInput().getRowType();
        } else if (rel instanceof TableScan s) {
            rex = s.getCluster().getRexBuilder().makeInputRef(s, 0);
            input = s.getRowType();
        } else {
            throw new CompileError("not a per-record expression");
        }
        checkResolved(rex);
        if (use == Use.FILTER && rex.getType().getSqlTypeName() != SqlTypeName.BOOLEAN)
            throw new CompileError("a filter must be BOOLEAN, not " + rex.getType().getSqlTypeName());
        if (use == Use.DERIVE) {
            RexNode core = stripIdentity(rex);
            if (core instanceof RexInputRef r && fields.get(r.getIndex()).isProtected())
                throw new CompileError("the derived value is the whole protected field " + fields.get(r.getIndex()).name());
        }
        RexBuilder rb = rel.getCluster().getRexBuilder();
        boolean canFail = canFail(rex);
        rex = FlinkSemantics.rewrite(rex, rb);
        LogicalType type;
        try {
            type = Types.fromCalcite(rex.getType());
        } catch (IllegalArgumentException e) {
            throw new CompileError("result type " + rex.getType() + " is not supported");
        }
        int bare = rex instanceof RexInputRef r ? r.getIndex() : -1;
        boolean nullable = rex.getType().isNullable() || canFail;
        return new Compiled(sql, use, fields, type, nullable, Set.copyOf(reads), bare, rb, rex, input);
    }

    /** A compiled expression: result type, fields read, and an evaluator. */
    public static final class Compiled {
        public final String sql;
        public final Use use;
        public final LogicalType type;
        /** Null is possible: by type, or because a runtime error turns the result into NULL (spec §5.2). */
        public final boolean nullable;
        public final Set<String> reads;
        /** Index of the input field when the expression is just that field, else -1. */
        public final int bareField;
        private final List<Schema.Field> fields;
        private final RexBuilder rb;
        private final RexNode rex;
        private final RelDataType input;

        Compiled(String sql, Use use, List<Schema.Field> fields, LogicalType type, boolean nullable, Set<String> reads,
                 int bareField, RexBuilder rb, RexNode rex, RelDataType input) {
            this.sql = sql;
            this.use = use;
            this.fields = fields;
            this.type = type;
            this.nullable = nullable;
            this.reads = reads;
            this.bareField = bareField;
            this.rb = rb;
            this.rex = rex;
            this.input = input;
        }

        /** A new evaluator (bytecode); not thread-safe, one per operator subtask. */
        public Evaluator evaluator() {
            return new Evaluator(RexExecutorImpl.getExecutable(rb, List.of(rex), input), fields, use, type, reads);
        }
    }

    /** Evaluates one compiled expression over Arus rows. */
    public static final class Evaluator {
        private final RexExecutable exe;
        private final RowContext ctx = new RowContext();
        private final LogicalType[] inTypes;
        private final int[] readIdx;
        private final LogicalType out;
        private final Object[] row;

        Evaluator(RexExecutable exe, List<Schema.Field> fields, Use use, LogicalType out, Set<String> reads) {
            this.exe = exe;
            exe.setDataContext(ctx);
            this.inTypes = fields.stream().map(f -> f.isProtected() && use == Use.DERIVE
                    ? f.protection().plainType() : f.type()).toArray(LogicalType[]::new);
            this.readIdx = java.util.stream.IntStream.range(0, fields.size())
                    .filter(i -> reads.contains(fields.get(i).name())).toArray();
            this.out = out;
            this.row = new Object[fields.size()];
        }

        /** The value in Arus representation, or null. Runtime errors throw {@link EvalError}. */
        public Object eval(Object[] values) {
            for (int i : readIdx) row[i] = Types.toInternal(inTypes[i], values[i]);
            ctx.row = row;
            Object[] r;
            try {
                r = exe.execute();
            } catch (RuntimeException e) {
                throw EvalError.of(e);
            }
            return r == null || r[0] == null ? null : Types.fromInternal(out, r[0]);
        }
    }

    /** A runtime error in an expression; its kind goes to metrics and evidence, never the values. */
    public static final class EvalError extends RuntimeException {
        public final String kind;
        /** Class of the underlying exception, for diagnosis; its message may hold values and is dropped. */
        public final String detail;

        private EvalError(String kind, Throwable t) {
            super(kind, null, false, false);
            this.kind = kind;
            this.detail = t.getClass().getName();
        }

        static EvalError of(Throwable e) {
            Throwable t = e;
            while (t.getCause() != null && t.getCause() != t) t = t.getCause();
            String m = String.valueOf(t.getMessage()).toLowerCase(Locale.ROOT);
            if (t instanceof ArithmeticException && (m.contains("zero") || m.contains("/ by")))
                return new EvalError("DIVISION_BY_ZERO", t);
            if (t instanceof ArithmeticException) return new EvalError("OVERFLOW", t);
            if (t instanceof NumberFormatException || m.contains("cast") || m.contains("invalid"))
                return new EvalError("INVALID_CAST", t);
            return new EvalError("EVALUATION_ERROR", t);
        }
    }

    // ------------------------------------------------------------------ checks

    private static void checkWritten(SqlNode n, SqlCall parent, List<Schema.Field> fields, Use use, Set<String> reads) {
        if (n == null || n instanceof SqlLiteral) return;
        if (n instanceof SqlIdentifier id) {
            if (id.names.size() != 1) throw new CompileError("qualified names are not allowed: " + id);
            String name = id.names.get(0);
            Schema.Field f = fields.stream().filter(x -> x.name().equals(name)).findFirst().orElse(null);
            if (f == null) {
                if (parent != null && Functions.isSymbolOperand(parent, id)) return;   // EXTRACT(HOUR FROM ..), TRIM(BOTH ..)
                throw new CompileError("unknown field " + name);
            }
            reads.add(name);
            if (f.isProtected() && use != Use.DERIVE && f.protection().mode() != Protection.Mode.REDACT) {
                boolean ok = parent == null ? use == Use.MAP
                        : parent.getKind() == SqlKind.IS_NULL || parent.getKind() == SqlKind.IS_NOT_NULL;
                if (!ok)
                    throw new CompileError("protected field " + name + " (" + f.protection().mode().name().toLowerCase()
                            + ") can only be passed on or tested with IS [NOT] NULL"
                            + (parent == null ? "" : "; here it is used in " + parent.getOperator().getName()));
            }
            return;
        }
        if (n instanceof SqlNodeList list) {   // CASE keeps WHEN/THEN as lists under the same call
            for (SqlNode op : list) checkWritten(op, parent, fields, use, reads);
            return;
        }
        if (n instanceof SqlCall call) {
            if (call.getKind().belongsTo(SqlKind.QUERY)) throw new CompileError("subqueries are not allowed");
            if (call.getKind() == SqlKind.OVER) throw new CompileError("window functions (OVER) are not allowed");
            Functions.check(call);
            for (SqlNode op : call.getOperandList()) checkWritten(op, call, fields, use, reads);
        }
    }

    private static void checkResolved(RexNode n) {
        if (n instanceof RexCall call) {
            if (call.getOperator().isDynamicFunction())
                throw new CompileError("functions of time or session are not allowed: " + call.getOperator().getName());
            if (!call.getOperator().isDeterministic())
                throw new CompileError("non-deterministic function: " + call.getOperator().getName());
            for (RexNode op : call.getOperands()) checkResolved(op);
        }
    }

    /** Calls that can fail at runtime, so their result may be NULL even when the type says NOT NULL (spec §5.2). */
    private static boolean canFail(RexNode n) {
        if (n instanceof RexCall c) {
            SqlKind k = c.getKind();
            if (k == SqlKind.DIVIDE || k == SqlKind.MOD || "MOD".equals(c.getOperator().getName())) {
                RexNode d = c.getOperands().get(1);
                if (!(d instanceof RexLiteral l) || l.isNull() || isZero(l)) return true;
            }
            if (k == SqlKind.CAST && !c.getOperands().get(0).getType().getSqlTypeName().equals(c.getType().getSqlTypeName()))
                return true;
            if (k == SqlKind.CAST && c.getType().getSqlTypeName() == SqlTypeName.DECIMAL) return true;
            for (RexNode op : c.getOperands()) if (canFail(op)) return true;
        }
        return false;
    }

    private static boolean isZero(RexLiteral l) {
        Object v = l.getValue();
        return v instanceof java.math.BigDecimal d && d.signum() == 0;
    }

    /** Peels casts and case/space changes that keep the value whole. */
    private static RexNode stripIdentity(RexNode n) {
        while (n instanceof RexCall c && !c.getOperands().isEmpty()
                && (c.getKind() == SqlKind.CAST || c.getKind() == SqlKind.TRIM
                    || "UPPER".equals(c.getOperator().getName()) || "LOWER".equals(c.getOperator().getName()))) {
            n = c.getOperands().get(c.getOperands().size() - 1);
        }
        return n;
    }

    private static String firstLine(String s) {
        if (s == null) return "?";
        int i = s.indexOf('\n');
        return i < 0 ? s : s.substring(0, i);
    }

    private static String rootCause(Throwable e) {
        while (e.getCause() != null && e.getCause() != e) e = e.getCause();
        return e.getMessage() == null ? e.toString() : e.getMessage();
    }

    /** Generated code reads only the current row; the session zone is UTC. */
    static final class RowContext implements DataContext {
        Object[] row;
        private final JavaTypeFactory tf = new JavaTypeFactoryImpl();

        @Override public SchemaPlus getRootSchema() { return null; }
        @Override public JavaTypeFactory getTypeFactory() { return tf; }
        @Override public QueryProvider getQueryProvider() { return null; }

        @Override
        public Object get(String name) {
            if ("inputRecord".equals(name)) return row;
            if (Variable.TIME_ZONE.camelName.equals(name)) return TimeZone.getTimeZone("UTC");
            if (Variable.LOCALE.camelName.equals(name)) return Locale.ROOT;
            return null;
        }
    }
}
