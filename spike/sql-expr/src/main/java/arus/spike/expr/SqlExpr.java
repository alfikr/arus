package arus.spike.expr;

import java.util.ArrayList;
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
import org.apache.calcite.plan.RelOptUtil;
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
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;

/**
 * One Arus expression (spec §5.2, SQL expression subset), compiled once and evaluated per record
 * inside any operator, without the Flink planner:
 *
 *   parse (single expression) → validate against the port schema → RexNode
 *   → subset and protected-field checks → Janino bytecode (Calcite RexExecutorImpl).
 *
 * Row values use Calcite's internal representation: BIGINT Long, DOUBLE Double, VARCHAR String,
 * BOOLEAN Boolean, TIMESTAMP Long (epoch millis, UTC), protected fields outside DERIVE ByteString.
 * Not thread-safe: one instance per operator subtask.
 */
public final class SqlExpr {
    /** Where the expression runs. DERIVE runs in the source operator and may read plaintext (§5.10). */
    public enum Use { FILTER, MAP, DERIVE }

    public static final class CompileError extends RuntimeException {
        CompileError(String m) { super(m); }
    }

    public final String sql;
    public final Use use;
    public final String resultType;
    public final Set<String> reads;
    public final long compileMs;
    private final RexExecutable exe;
    private final RowContext ctx;

    private SqlExpr(String sql, Use use, String resultType, Set<String> reads, RexExecutable exe, long compileMs) {
        this.sql = sql;
        this.use = use;
        this.resultType = resultType;
        this.reads = reads;
        this.exe = exe;
        this.compileMs = compileMs;
        this.ctx = new RowContext();
        exe.setDataContext(ctx);
    }

    public Object eval(Object[] row) {
        ctx.row = row;
        Object[] out = exe.execute();
        return out == null ? null : out[0];
    }

    // ------------------------------------------------------------------ compile

    static final SqlParser.Config PARSER = SqlParser.config()
            .withCaseSensitive(true)
            .withUnquotedCasing(Casing.UNCHANGED)
            .withQuotedCasing(Casing.UNCHANGED);

    public static SqlExpr compile(String sql, ExprSchema schema, Use use) {
        long t0 = System.nanoTime();

        // 1. Exactly one expression. Rejects "a > 1 FROM t", trailing clauses, multiple items.
        SqlNode expr;
        try {
            expr = SqlParser.create(sql, PARSER).parseExpression();
        } catch (SqlParseException e) {
            throw new CompileError("sintaks: " + firstLine(e.getMessage()));
        }
        expr.accept(new SqlShuttle() {
            @Override
            public SqlNode visit(SqlCall call) {
                if (call.getKind().belongsTo(SqlKind.QUERY)) throw new CompileError("subquery tidak diizinkan");
                if (call.getKind() == SqlKind.OVER) throw new CompileError("fungsi jendela (OVER) tidak diizinkan");
                return super.visit(call);
            }
        });

        // 1b. Field rules on the expression AS WRITTEN (before Calcite simplifies anything away), and
        //     the fields it reads (for lineage).
        Set<String> reads = new LinkedHashSet<>();
        checkWritten(expr, null, schema.fields(), use, reads);

        // 2. Validate as SELECT <expr> FROM R against the port schema. The expression sits on its own
        //    line so a trailing "--" comment cannot swallow the FROM clause.
        List<ExprSchema.Field> fields = schema.fields();
        SchemaPlus root = Frameworks.createRootSchema(false);
        root.add("R", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory tf) {
                RelDataTypeFactory.Builder b = tf.builder();
                for (ExprSchema.Field f : fields) {
                    RelDataType t = f.isProtected() && use != Use.DERIVE
                            ? tf.createSqlType(SqlTypeName.VARBINARY)   // ciphertext outside the source
                            : sqlType(tf, f.type());
                    b.add(f.name(), tf.createTypeWithNullability(t, f.nullable()));
                }
                return b.build();
            }
        });
        FrameworkConfig cfg = Frameworks.newConfigBuilder().defaultSchema(root).parserConfig(PARSER)
                // No implicit casts: "amount + status" is a type error, not a runtime cast of 'PAID'.
                .sqlValidatorConfig(SqlValidator.Config.DEFAULT.withTypeCoercionEnabled(false))
                .build();
        Planner planner = Frameworks.getPlanner(cfg);
        RelNode rel;
        try {
            SqlNode q = planner.parse("SELECT\n" + sql + "\nFROM R");
            rel = planner.rel(planner.validate(q)).project();
        } catch (Exception e) {
            throw new CompileError("validasi: " + firstLine(e.getMessage() == null ? e.toString() : rootCause(e)));
        }

        // 3. Shape: a projection over the table scan, nothing else (no aggregate, no window).
        RexNode rex;
        RelDataType input;
        if (rel instanceof Project p && p.getInput() instanceof TableScan) {
            rex = p.getProjects().get(0);
            input = p.getInput().getRowType();
        } else if (rel instanceof TableScan s && s.getRowType().getFieldCount() == 1) {
            rex = s.getCluster().getRexBuilder().makeInputRef(s, 0);
            input = s.getRowType();
        } else {
            throw new CompileError("bukan ekspresi per record (agregasi atau jendela tidak diizinkan):\n"
                    + RelOptUtil.toString(rel));
        }

        // 4. Subset and field rules on the resolved tree (catches implicit casts the validator added).
        check(rex, null, fields, use, new LinkedHashSet<>());
        if (use == Use.FILTER && rex.getType().getSqlTypeName() != SqlTypeName.BOOLEAN)
            throw new CompileError("filter harus menghasilkan BOOLEAN, bukan " + rex.getType());
        if (use == Use.DERIVE) {
            RexNode core = stripIdentity(rex);
            if (core instanceof RexInputRef r && fields.get(r.getIndex()).isProtected())
                throw new CompileError("turunan mengembalikan nilai utuh field terlindungi "
                        + fields.get(r.getIndex()).name());
        }

        // 5. Flink SQL semantics where Calcite's runtime differs (FlinkSemantics), then bytecode.
        RexBuilder rb = rel.getCluster().getRexBuilder();
        rex = FlinkSemantics.rewrite(rex, rb);
        RexExecutable exe = RexExecutorImpl.getExecutable(rb, List.of(rex), input);
        long ms = (System.nanoTime() - t0) / 1_000_000;
        return new SqlExpr(sql, use, rex.getType().getFullTypeString(), reads, exe, ms);
    }

    private static void check(RexNode n, RexCall parent, List<ExprSchema.Field> fields, Use use, Set<String> reads) {
        if (n instanceof RexSubQuery) throw new CompileError("subquery tidak diizinkan");
        if (n instanceof RexOver) throw new CompileError("fungsi jendela (OVER) tidak diizinkan");
        if (n instanceof RexInputRef ref) {
            ExprSchema.Field f = fields.get(ref.getIndex());
            reads.add(f.name());
            if (f.isProtected() && use != Use.DERIVE && !protectedUseAllowed(f, parent, fields, use))
                throw new CompileError("field terlindungi " + f.name() + " (" + f.protection()
                        + ") hanya boleh diteruskan, dicek NULL"
                        + (f.protection() == ExprSchema.Protection.DETERMINISTIC
                                ? ", atau dibandingkan dengan field deterministic lain" : "")
                        + (parent == null ? "" : "; dipakai di " + parent.getOperator().getName()));
            return;
        }
        if (n instanceof RexCall call) {
            if (call.getOperator().isDynamicFunction())
                throw new CompileError("fungsi bergantung waktu/sesi tidak diizinkan: " + call.getOperator().getName());
            if (!call.getOperator().isDeterministic())
                throw new CompileError("fungsi tidak deterministik: " + call.getOperator().getName());
            for (RexNode op : call.getOperands()) check(op, call, fields, use, reads);
        }
    }

    private static void checkWritten(SqlNode n, SqlCall parent, List<ExprSchema.Field> fields, Use use, Set<String> reads) {
        if (n instanceof SqlIdentifier id) {
            String name = id.names.get(id.names.size() - 1);
            for (ExprSchema.Field f : fields) {
                if (!f.name().equals(name)) continue;
                reads.add(name);
                if (f.isProtected() && use != Use.DERIVE && !writtenUseAllowed(f, parent, fields, use))
                    throw new CompileError("field terlindungi " + name + " (" + f.protection()
                            + ") hanya boleh diteruskan, dicek NULL"
                            + (f.protection() == ExprSchema.Protection.DETERMINISTIC
                                    ? ", atau dibandingkan dengan field deterministic lain" : "")
                            + (parent == null ? "" : "; ditulis di " + parent.getOperator().getName()));
            }
            return;
        }
        if (n instanceof SqlNodeList list) {   // CASE keeps WHEN/THEN as lists: same parent call
            for (SqlNode op : list) if (op != null) checkWritten(op, parent, fields, use, reads);
            return;
        }
        if (n instanceof SqlCall call) {
            for (SqlNode op : call.getOperandList()) if (op != null) checkWritten(op, call, fields, use, reads);
        }
    }

    private static boolean writtenUseAllowed(ExprSchema.Field f, SqlCall parent, List<ExprSchema.Field> fields, Use use) {
        if (parent == null) return use == Use.MAP;
        SqlKind k = parent.getKind();
        if (k == SqlKind.IS_NULL || k == SqlKind.IS_NOT_NULL) return true;
        if (f.protection() == ExprSchema.Protection.DETERMINISTIC && (k == SqlKind.EQUALS || k == SqlKind.NOT_EQUALS)) {
            for (SqlNode op : parent.getOperandList()) {
                if (!(op instanceof SqlIdentifier id)) return false;
                String nm = id.names.get(id.names.size() - 1);
                if (fields.stream().noneMatch(x -> x.name().equals(nm)
                        && x.protection() == ExprSchema.Protection.DETERMINISTIC)) return false;
            }
            return true;
        }
        return false;
    }

    private static boolean protectedUseAllowed(ExprSchema.Field f, RexCall parent, List<ExprSchema.Field> fields, Use use) {
        if (parent == null) return use == Use.MAP;   // the whole expression is the field: pass-through
        SqlKind k = parent.getKind();
        if (k == SqlKind.IS_NULL || k == SqlKind.IS_NOT_NULL) return true;
        if (f.protection() == ExprSchema.Protection.DETERMINISTIC && (k == SqlKind.EQUALS || k == SqlKind.NOT_EQUALS)) {
            for (RexNode op : parent.getOperands()) {
                if (!(op instanceof RexInputRef r)
                        || fields.get(r.getIndex()).protection() != ExprSchema.Protection.DETERMINISTIC) return false;
            }
            return true;
        }
        return false;
    }

    /** Peel casts and case/space changes that keep the value whole. */
    private static RexNode stripIdentity(RexNode n) {
        while (n instanceof RexCall c && c.getOperands().size() == 1
                && (c.getKind() == SqlKind.CAST || c.getKind() == SqlKind.TRIM
                    || "UPPER".equals(c.getOperator().getName()) || "LOWER".equals(c.getOperator().getName()))) {
            n = c.getOperands().get(0);
        }
        if (n instanceof RexCall c && c.getKind() == SqlKind.TRIM) n = c.getOperands().get(c.getOperands().size() - 1);
        return n;
    }

    private static RelDataType sqlType(RelDataTypeFactory tf, ExprSchema.Type t) {
        return switch (t) {
            case BIGINT -> tf.createSqlType(SqlTypeName.BIGINT);
            case DOUBLE -> tf.createSqlType(SqlTypeName.DOUBLE);
            case VARCHAR -> tf.createSqlType(SqlTypeName.VARCHAR);
            case BOOLEAN -> tf.createSqlType(SqlTypeName.BOOLEAN);
            case TIMESTAMP -> tf.createSqlType(SqlTypeName.TIMESTAMP, 3);
        };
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

    /** The only variable generated code reads is the current row; time zone is fixed to UTC. */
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

    static List<String> names(List<ExprSchema.Field> fs) {
        List<String> n = new ArrayList<>();
        fs.forEach(f -> n.add(f.name()));
        return n;
    }
}
