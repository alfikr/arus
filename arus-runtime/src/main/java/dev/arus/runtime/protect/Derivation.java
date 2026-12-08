package dev.arus.runtime.protect;

import dev.arus.runtime.expr.Expr;
import dev.arus.spi.Schema;
import java.io.Serializable;
import java.util.List;

/**
 * One {@code derive} expression of one table (spec §5.10 "Turunan"): an expression of the evaluator, computed from
 * plaintext in the protect operator; the result is an ordinary field. The compiler refuses an expression whose value
 * is a whole protected field ({@link Expr.Use#DERIVE}); on the task, a result equal to the whole value of a protected
 * field it reads (say {@code SUBSTRING(card FROM 1 FOR 6)} of a 6-digit value) is withheld: NULL, and counted.
 *
 * @param fields  the source table's fields, protected ones marked, as the expression was compiled against
 * @param guarded indexes of the protected fields the expression reads
 */
public record Derivation(String name, String sql, List<Schema.Field> fields, int[] guarded) implements Serializable {

    /** Compiles {@code sql} against one table; throws {@link Expr.CompileError}. */
    static Derivation compile(String name, String sql, List<Schema.Field> fields) {
        Expr.Compiled c = Expr.compile(sql, fields, Expr.Use.DERIVE);
        int[] guarded = java.util.stream.IntStream.range(0, fields.size())
                .filter(i -> fields.get(i).isProtected() && c.reads.contains(fields.get(i).name())).toArray();
        return new Derivation(name, sql, fields, guarded);
    }

    Expr.Compiled compiled() { return Expr.compile(sql, fields, Expr.Use.DERIVE); }

    /** The value to emit: null when the result is null, empty text, or the whole value of a protected field. */
    Object apply(Object result, Object[] plainRow) {
        if (result == null || result instanceof String s && s.isEmpty()) return null;
        return opensWhole(result, plainRow) ? null : result;
    }

    boolean opensWhole(Object result, Object[] plainRow) {
        if (result == null) return false;
        String r = result.toString();
        for (int i : guarded) if (plainRow[i] != null && r.equals(plainRow[i].toString())) return true;
        return false;
    }
}
