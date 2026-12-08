package dev.arus.runtime.transform;

import dev.arus.runtime.expr.Expr;
import dev.arus.spi.Problem;
import dev.arus.spi.Schema;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * One built-in transform node of a pipeline (spec §5.2): {@code filter}, {@code map} or {@code schema_cast}. Planned
 * at compile time against the schema of its input, so every expression is checked and typed before a job exists;
 * the operator ({@link TransformFunction}) compiles the same expressions again on the task.
 *
 * <pre>
 * - { id: active,  type: filter,      where: "status &lt;&gt; 'deleted'", tables: [orders] }
 * - { id: shape,   type: map,         set: { total: "amount * qty" }, drop: [notes] }
 * - { id: fit,     type: schema_cast, casts: { lossy: "DECIMAL(12, 1)" } }
 * </pre>
 *
 * Protected fields (spec §5.10) follow the rules of {@link Expr}: they pass on unchanged or are tested with
 * IS [NOT] NULL. They cannot be copied under another name or cast, because their ciphertext is bound to the column
 * name. Primary key columns cannot be replaced, cast or dropped: the record id and the sink's key depend on them.
 */
public final class TransformNode implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Type { FILTER, MAP, SCHEMA_CAST }

    public static final Set<String> TYPES = Set.of("filter", "map", "schema_cast");

    /** What one table goes through. Per output column: the input index to copy, or -1 and an expression. */
    record TableStep(String where, int[] copy, String[] exprs) implements Serializable {}

    private final String id;
    private final Type type;
    private final Schema input, output;
    /** By table name; a table without a step passes unchanged. */
    private final Map<String, TableStep> steps;

    private TransformNode(String id, Type type, Schema input, Schema output, Map<String, TableStep> steps) {
        this.id = id;
        this.type = type;
        this.input = input;
        this.output = output;
        this.steps = steps;
    }

    public String id() { return id; }
    public Type type() { return type; }
    public Schema input() { return input; }
    public Schema output() { return output; }
    Map<String, TableStep> steps() { return steps; }

    public record Result(TransformNode node, List<Problem> problems) {}

    private static final Set<String> KEYS = Set.of("id", "type", "tables", "where", "set", "drop", "casts");
    /** A Flink SQL type name with optional (p) or (p, s); nothing else reaches the CAST. */
    private static final Pattern TYPE = Pattern.compile("[A-Za-z][A-Za-z_ ]*[A-Za-z](\\s*\\(\\s*\\d+\\s*(,\\s*\\d+\\s*)?\\))?");

    public static Result plan(String path, Schema input, Map<String, Object> raw) {
        List<Problem> p = new ArrayList<>();
        String id = String.valueOf(raw.get("id"));
        String t = String.valueOf(raw.get("type"));
        for (String k : raw.keySet())
            if (!KEYS.contains(k))
                p.add(Problem.error(path + "." + k, "unknown key " + k + " for a " + t + " node"
                        + (Set.of("connector", "parallelism").contains(k) ? " (built-in nodes run at the source's parallelism)" : "")));
        Type type = switch (t) {
            case "filter" -> Type.FILTER;
            case "map" -> Type.MAP;
            case "schema_cast" -> Type.SCHEMA_CAST;
            default -> null;
        };
        if (type == null) {
            p.add(Problem.error(path + ".type", "unknown node type " + t + "; built-in types are " + TYPES));
            return new Result(null, p);
        }
        List<Schema.Table> tables = tables(path, input, raw.get("tables"), p);
        if (tables == null) return new Result(null, p);
        boolean all = raw.get("tables") == null;
        Map<String, TableStep> steps = new LinkedHashMap<>();
        List<Schema.Table> out = new ArrayList<>();
        int before = p.size();
        for (Schema.Table table : input.tables()) {
            if (!tables.contains(table)) {
                out.add(table);
                continue;
            }
            String where = path + (all ? "" : "[" + table.name() + "]");
            Schema.Table o = switch (type) {
                case FILTER -> filter(where, table, raw, steps, all, p);
                case MAP -> map(where, table, raw, steps, all, p);
                case SCHEMA_CAST -> cast(where, table, raw, steps, all, p);
            };
            out.add(o == null ? table : o);
        }
        if (p.size() > before && p.subList(before, p.size()).stream().anyMatch(x -> x.severity() == Problem.Severity.ERROR))
            return new Result(null, p);
        return new Result(new TransformNode(id, type, input, new Schema(out), steps), p);
    }

    private static List<Schema.Table> tables(String path, Schema input, Object o, List<Problem> p) {
        if (o == null) return input.tables();
        if (!(o instanceof List<?> l) || l.isEmpty()) {
            p.add(Problem.error(path + ".tables", "must be a non-empty list of tables"));
            return null;
        }
        List<Schema.Table> r = new ArrayList<>();
        for (Object n : l) {
            Schema.Table t = input.tables().stream().filter(x -> x.name().equals(String.valueOf(n))).findFirst().orElse(null);
            if (t == null) p.add(Problem.error(path + ".tables", "unknown table " + n));
            else r.add(t);
        }
        return p.stream().anyMatch(x -> x.path().equals(path + ".tables")) ? null : r;
    }

    private static Expr.Compiled compile(String path, String sql, Schema.Table t, Expr.Use use, boolean all, List<Problem> p) {
        try {
            return Expr.compile(sql, t.fields(), use);
        } catch (Expr.CompileError e) {
            String m = e.getMessage();
            p.add(Problem.error(path, m + (all && m.startsWith("unknown field")
                    ? " (in table " + t.name() + "; limit the node with tables:)" : "")));
            return null;
        }
    }

    private static Schema.Table filter(String path, Schema.Table t, Map<String, Object> raw, Map<String, TableStep> steps,
                                       boolean all, List<Problem> p) {
        for (String k : List.of("set", "drop", "casts"))
            if (raw.containsKey(k)) p.add(Problem.error(path + "." + k, "a filter has where: only"));
        Object w = raw.get("where");
        if (!(w instanceof String sql) || sql.isBlank()) {
            p.add(Problem.error(path + ".where", "a filter needs where: <boolean expression>"));
            return null;
        }
        if (compile(path + ".where", sql, t, Expr.Use.FILTER, all, p) == null) return null;
        steps.put(t.name(), new TableStep(sql, null, null));
        return t;
    }

    private static Schema.Table map(String path, Schema.Table t, Map<String, Object> raw, Map<String, TableStep> steps,
                                    boolean all, List<Problem> p) {
        for (String k : List.of("where", "casts"))
            if (raw.containsKey(k)) p.add(Problem.error(path + "." + k, "a map has set: and drop: only"));
        Map<String, Object> set = mapOf(path + ".set", raw.get("set"), p);
        List<String> drop = listOf(path + ".drop", raw.get("drop"), p);
        if (set == null || drop == null) return null;
        if (set.isEmpty() && drop.isEmpty()) {
            p.add(Problem.error(path, "a map needs set: or drop:"));
            return null;
        }
        List<Schema.Field> fields = new ArrayList<>();
        List<Integer> copy = new ArrayList<>();
        List<String> exprs = new ArrayList<>();
        for (String d : drop) {
            if (t.indexOf(d) < 0) p.add(Problem.error(path + ".drop", "unknown field " + d + (all ? " in table " + t.name() : "")));
            else if (t.primaryKey().contains(d)) p.add(Problem.error(path + ".drop", d + " is part of the primary key of " + t.name()));
            if (set.containsKey(d)) p.add(Problem.error(path + ".drop", d + " is both set and dropped"));
        }
        int errorsBefore = p.size();
        Map<String, Expr.Compiled> compiled = new LinkedHashMap<>();
        for (var e : set.entrySet()) {
            String name = e.getKey(), at = path + ".set." + name;
            if (!(e.getValue() instanceof String sql) || sql.isBlank()) {
                p.add(Problem.error(at, "must be an expression (text)"));
                continue;
            }
            if (t.primaryKey().contains(name)) {
                p.add(Problem.error(at, name + " is part of the primary key of " + t.name() + " and cannot be replaced"));
                continue;
            }
            Expr.Compiled c = compile(at, sql, t, Expr.Use.MAP, all, p);
            if (c == null) continue;
            if (c.bareField >= 0 && t.fields().get(c.bareField).isProtected() && !t.fields().get(c.bareField).name().equals(name)) {
                p.add(Problem.error(at, "protected field " + t.fields().get(c.bareField).name() + " cannot be copied under "
                        + "another name: its ciphertext is bound to the column name"));
                continue;
            }
            compiled.put(name, c);
        }
        if (p.size() > errorsBefore || drop.stream().anyMatch(d -> t.indexOf(d) < 0 || t.primaryKey().contains(d))) return null;
        // existing columns keep their place (replaced in place when set), new ones follow in the order written
        for (int i = 0; i < t.fields().size(); i++) {
            Schema.Field f = t.fields().get(i);
            if (drop.contains(f.name())) continue;
            Expr.Compiled c = compiled.get(f.name());
            if (c == null || c.bareField == i) {
                fields.add(f);
                copy.add(i);
                exprs.add(null);
            } else {
                fields.add(field(f.name(), c, t));
                copy.add(-1);
                exprs.add(c.sql);
            }
        }
        for (var e : compiled.entrySet()) {
            if (t.indexOf(e.getKey()) >= 0) continue;
            Expr.Compiled c = e.getValue();
            fields.add(field(e.getKey(), c, t));
            copy.add(c.bareField >= 0 ? c.bareField : -1);
            exprs.add(c.bareField >= 0 ? null : c.sql);
        }
        steps.put(t.name(), new TableStep(null, copy.stream().mapToInt(Integer::intValue).toArray(), exprs.toArray(String[]::new)));
        return new Schema.Table(t.name(), fields, t.primaryKey());
    }

    private static Schema.Field field(String name, Expr.Compiled c, Schema.Table t) {
        if (c.bareField >= 0) {   // a plain copy keeps type, nullability (and the mark of a redacted field)
            Schema.Field f = t.fields().get(c.bareField);
            return new Schema.Field(name, f.type(), f.nullable(), f.protection());
        }
        return new Schema.Field(name, c.type, c.nullable);
    }

    private static Schema.Table cast(String path, Schema.Table t, Map<String, Object> raw, Map<String, TableStep> steps,
                                     boolean all, List<Problem> p) {
        for (String k : List.of("where", "set", "drop"))
            if (raw.containsKey(k)) p.add(Problem.error(path + "." + k, "a schema_cast has casts: only"));
        Map<String, Object> casts = mapOf(path + ".casts", raw.get("casts"), p);
        if (casts == null) return null;
        if (casts.isEmpty()) {
            p.add(Problem.error(path + ".casts", "a schema_cast needs casts: { field: TYPE }"));
            return null;
        }
        Map<String, Expr.Compiled> compiled = new LinkedHashMap<>();
        for (var e : casts.entrySet()) {
            String name = e.getKey(), at = path + ".casts." + name, type = String.valueOf(e.getValue()).trim();
            int i = t.indexOf(name);
            if (i < 0) {
                if (!all) p.add(Problem.error(at, "unknown field " + name + " in table " + t.name()));
                continue;   // without tables:, a cast applies to the tables that have the field
            }
            Schema.Field f = t.fields().get(i);
            if (f.isProtected()) {
                p.add(Problem.error(at, name + " is protected (" + f.protection().mode().name().toLowerCase()
                        + "); its value on the wire is ciphertext and cannot be cast"));
                continue;
            }
            if (t.primaryKey().contains(name)) {
                p.add(Problem.error(at, name + " is part of the primary key of " + t.name() + " and cannot be cast"));
                continue;
            }
            if (!TYPE.matcher(type).matches()) {
                p.add(Problem.error(at, "not a type: " + type + " (e.g. DECIMAL(12, 1), BIGINT, STRING, TIMESTAMP(3))"));
                continue;
            }
            Expr.Compiled c = compile(at, "CAST(\"" + name.replace("\"", "\"\"") + "\" AS " + type + ")", t, Expr.Use.MAP, false, p);
            if (c == null) continue;
            compiled.put(name, c);
        }
        if (compiled.isEmpty()) return null;   // no field of this table is cast
        List<Schema.Field> fields = new ArrayList<>();
        int[] copy = new int[t.fields().size()];
        String[] exprs = new String[t.fields().size()];
        for (int i = 0; i < t.fields().size(); i++) {
            Schema.Field f = t.fields().get(i);
            Expr.Compiled c = compiled.get(f.name());
            copy[i] = c == null ? i : -1;
            exprs[i] = c == null ? null : c.sql;
            fields.add(c == null ? f : new Schema.Field(f.name(), c.type, c.nullable));
        }
        steps.put(t.name(), new TableStep(null, copy, exprs));
        return new Schema.Table(t.name(), fields, t.primaryKey());
    }

    /** Fields named in casts: that no table has; checked once over all tables. */
    public static List<Problem> unknownCasts(String path, Schema input, Map<String, Object> raw) {
        List<Problem> p = new ArrayList<>();
        if (!(raw.get("casts") instanceof Map<?, ?> m) || raw.get("tables") != null) return p;
        for (Object k : m.keySet())
            if (input.tables().stream().noneMatch(t -> t.indexOf(String.valueOf(k)) >= 0))
                p.add(Problem.error(path + ".casts." + k, "unknown field " + k));
        return p;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> mapOf(String path, Object o, List<Problem> p) {
        if (o == null) return Map.of();
        if (o instanceof Map<?, ?> m) return (Map<String, Object>) m;
        p.add(Problem.error(path, "must be a map"));
        return null;
    }

    private static List<String> listOf(String path, Object o, List<Problem> p) {
        if (o == null) return List.of();
        if (o instanceof List<?> l) return l.stream().map(String::valueOf).toList();
        p.add(Problem.error(path, "must be a list of fields"));
        return null;
    }
}
