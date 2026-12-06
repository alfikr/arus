package arus.spike.expr;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/** Schema of a port as the expression compiler sees it (Arus logical types, spec §5.2). */
public final class ExprSchema implements Serializable {
    public enum Type { BIGINT, DOUBLE, VARCHAR, BOOLEAN, TIMESTAMP }

    /** Field protection, spec §5.10. */
    public enum Protection { NONE, RANDOMIZED, DETERMINISTIC }

    public record Field(String name, Type type, boolean nullable, Protection protection) implements Serializable {
        boolean isProtected() { return protection != Protection.NONE; }
    }

    private final List<Field> fields = new ArrayList<>();

    public ExprSchema field(String name, Type type, boolean nullable) {
        fields.add(new Field(name, type, nullable, Protection.NONE));
        return this;
    }

    public ExprSchema protectedField(String name, Type plainType, boolean nullable, Protection p) {
        fields.add(new Field(name, plainType, nullable, p));
        return this;
    }

    public List<Field> fields() { return fields; }
}
