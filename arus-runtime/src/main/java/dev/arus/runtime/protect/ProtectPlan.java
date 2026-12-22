package dev.arus.runtime.protect;

import dev.arus.spi.LogicalType;
import dev.arus.spi.Problem;
import dev.arus.spi.Protection;
import dev.arus.spi.Schema;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What the protect operator does to each table of a source (spec §5.10), worked out on the client from the source's
 * catalog marks and the pipeline's {@code protect} block. Holds no key, only the reference to it.
 *
 * <pre>
 * protect:
 *   key: ${file:/run/secrets/pii-key}        # reference; arus keygen writes the content
 *   fields:                                  # column, or table.column
 *     card_number: { mode: randomized }
 *     nik: deterministic
 *     password: drop
 *     complaint: { mode: redact, patterns: [nik, card, email, phone] }
 *     phone: { mode: scramble, keep_first: 4 } # fake value of the same type and shape
 *     birth_date: { mode: scramble, shift_days: 90 }
 *     profile: { mode: scramble, keys: [nik, email] } # jsonb: only the values under these keys
 *   derive:                                  # expressions over plaintext (dev.arus.runtime.expr)
 *     card_bin: "SUBSTRING(card_number FROM 1 FOR 6)"
 * </pre>
 */
public final class ProtectPlan implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * A mark: mode {@code drop}, {@code redact} (with patterns), {@code scramble} (with what it keeps) or one of the
     * encryption modes. {@code shiftDays} 0 means the default; {@code keys} (JSON) empty means every leaf.
     */
    public record Rule(String mode, List<String> patterns, int keepFirst, int keepLast, int shiftDays, List<String> keys)
            implements Serializable {
        public Rule {
            patterns = patterns == null ? List.of() : List.copyOf(patterns);
            keys = keys == null ? List.of() : List.copyOf(keys);
        }

        public Rule(String mode, List<String> patterns) { this(mode, patterns, 0, 0, 0, List.of()); }

        public Rule(String mode, List<String> patterns, int keepFirst, int keepLast, int shiftDays) {
            this(mode, patterns, keepFirst, keepLast, shiftDays, List.of());
        }

        static Rule of(String mode) { return new Rule(mode, List.of()); }

        int shift() { return shiftDays <= 0 ? Scrambler.DEFAULT_SHIFT_DAYS : shiftDays; }
    }

    static final byte COPY = 0, ENCRYPT = 1, REDACT = 2, DERIVE = 3, SCRAMBLE = 4;

    /** Per output field of one table: where it comes from and what happens to it. */
    record TablePlan(String name, String[] names, byte[] ops, int[] source, Protection.Mode[] modes,
                     LogicalType[] plainTypes, Derivation[] derivations, List<String>[] patterns,
                     boolean pkProtected, int[] pkOut, boolean hashRecordId, LogicalType[] sourceTypes,
                     Scrambler[] scramblers)
            implements Serializable {}

    final String keyReference;
    final boolean needsKey;
    final Map<String, TablePlan> tables;
    private final Schema output;

    private ProtectPlan(String keyReference, boolean needsKey, Map<String, TablePlan> tables, Schema output) {
        this.keyReference = keyReference;
        this.needsKey = needsKey;
        this.tables = tables;
        this.output = output;
    }

    /** Schema after protection: the port schema every later node and the sink see. */
    public Schema outputSchema() { return output; }

    /** True when at least one field of any table is protected, dropped or derived. */
    public boolean active() {
        return tables.values().stream().anyMatch(t -> {
            for (byte o : t.ops) if (o != COPY) return true;
            return t.names.length != t.sourceTypes.length;
        });
    }

    public String keyReference() { return keyReference; }

    public boolean needsKey() { return needsKey; }

    public record Result(ProtectPlan plan, List<Problem> problems) {}

    /**
     * @param catalog marks per table (column → rule) from the source's schema catalog; the pipeline may only add or
     *                tighten them
     * @param protect the node's {@code protect} block as written (secret references unresolved), or null
     */
    @SuppressWarnings("unchecked")
    public static Result plan(String path, Schema source, Map<String, Map<String, Rule>> catalog, Object protect) {
        List<Problem> p = new ArrayList<>();
        Map<String, Object> block = protect == null ? Map.of() : protect instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        if (block == null) {
            p.add(Problem.error(path, "protect must be a map"));
            return new Result(null, p);
        }
        for (String k : block.keySet())
            if (!List.of("key", "fields", "derive").contains(k)) p.add(Problem.error(path + "." + k, "unknown key"));
        Map<String, Rule> pipeline = new LinkedHashMap<>();
        Object fields = block.get("fields");
        if (fields != null && !(fields instanceof Map<?, ?>)) p.add(Problem.error(path + ".fields", "must be a map"));
        else if (fields != null)
            ((Map<String, Object>) fields).forEach((k, v) -> {
                Rule r = rule(path + ".fields." + k, v, p);
                if (r != null) pipeline.put(k, r);
            });
        Map<String, String> derive = new LinkedHashMap<>();
        Object d = block.get("derive");
        if (d != null && !(d instanceof Map<?, ?>)) p.add(Problem.error(path + ".derive", "must be a map"));
        else if (d != null)
            ((Map<String, Object>) d).forEach((k, v) -> {
                if (v instanceof String sql && !sql.isBlank()) derive.put(k, sql);
                else p.add(Problem.error(path + ".derive." + k, "must be an expression (text)"));
            });
        Map<String, String> deriveMiss = new LinkedHashMap<>();   // name → why no table could take it

        // pipeline marks must name a column of some table
        for (String k : pipeline.keySet())
            if (source.tables().stream().noneMatch(t -> appliesTo(k, t) != null))
                p.add(Problem.error(path + ".fields." + k, "no table of the source has this column"));

        Map<String, TablePlan> plans = new LinkedHashMap<>();
        List<Schema.Table> out = new ArrayList<>();
        boolean needsKey = false;
        for (Schema.Table t : source.tables()) {
            Map<String, Rule> marks = catalog.getOrDefault(t.name(), Map.of());
            List<String> names = new ArrayList<>();
            List<Byte> ops = new ArrayList<>();
            List<Integer> src = new ArrayList<>();
            List<Protection.Mode> modes = new ArrayList<>();
            List<LogicalType> plain = new ArrayList<>();
            List<Derivation> ders = new ArrayList<>();
            List<List<String>> pats = new ArrayList<>();
            List<Scrambler> scr = new ArrayList<>();
            List<Schema.Field> fieldsOut = new ArrayList<>();
            boolean anyProtection = false;
            for (int i = 0; i < t.fields().size(); i++) {
                Schema.Field f = t.fields().get(i);
                String at = path + ".fields." + f.name();
                Rule fromCatalog = marks.get(f.name());
                Rule fromPipeline = null;
                for (var e : pipeline.entrySet()) if (f.name().equals(appliesTo(e.getKey(), t))) fromPipeline = e.getValue();
                Rule r = effective(at, t.name() + "." + f.name(), fromCatalog, fromPipeline, p);
                boolean pk = t.primaryKey().contains(f.name());
                if (r == null) {
                    names.add(f.name()); ops.add(COPY); src.add(i); modes.add(null); plain.add(null); ders.add(null); pats.add(null);
                    scr.add(null);
                    fieldsOut.add(f);
                    continue;
                }
                anyProtection = true;
                if (r.mode().equals("drop")) {
                    if (pk) p.add(Problem.error(at, "primary key column " + t.name() + "." + f.name() + " cannot be dropped"));
                    continue;
                }
                Protection.Mode m = Protection.Mode.valueOf(r.mode().toUpperCase());
                if (pk && m == Protection.Mode.SCRAMBLE)
                    p.add(Problem.error(at, "primary key column " + t.name() + "." + f.name() + " cannot be scrambled: "
                            + "two keys can scramble to the same value and their rows would merge; use deterministic or token"));
                else if (pk && !m.preservesEquality())
                    p.add(Problem.error(at, "primary key column " + t.name() + "." + f.name() + " can only be deterministic "
                            + "or token: rows are matched by key, and " + r.mode() + " changes it on every write"));
                names.add(f.name()); src.add(i); modes.add(m); plain.add(f.type()); ders.add(null);
                scr.add(null);
                if (m == Protection.Mode.SCRAMBLE) {
                    LogicalType.Kind k = f.type().kind();
                    boolean json = k == LogicalType.Kind.JSON;
                    if (!Scrambler.supports(k))
                        p.add(Problem.error(at, "scramble applies to text, JSON, INT, BIGINT, DECIMAL, DATE and timestamps; "
                                + t.name() + "." + f.name() + " is " + f.type()));
                    else if (!json && !r.keys().isEmpty())
                        p.add(Problem.error(at + ".keys", "keys applies to JSON fields; " + t.name() + "." + f.name()
                                + " is " + f.type()));
                    else if (Scrambler.temporal(k) && (r.keepFirst() > 0 || r.keepLast() > 0))
                        p.add(Problem.error(at, "keep_first and keep_last apply to text and numbers; " + t.name() + "."
                                + f.name() + " is " + f.type() + ", which scramble shifts by up to shift_days"));
                    else if (!Scrambler.temporal(k) && !json && r.shiftDays() > 0)
                        p.add(Problem.error(at + ".shift_days", "shift_days applies to dates, timestamps and JSON; " + t.name()
                                + "." + f.name() + " is " + f.type()));
                    needsKey = true;
                    ops.add(SCRAMBLE); pats.add(null);
                    scr.set(scr.size() - 1, new Scrambler(r.keepFirst(), r.keepLast(), r.shift(), r.keys()));
                    fieldsOut.add(new Schema.Field(f.name(), f.type(), f.nullable(), new Protection(m, f.type())));
                } else if (m == Protection.Mode.REDACT) {
                    if (f.type().kind() != LogicalType.Kind.STRING && f.type().kind() != LogicalType.Kind.JSON)
                        p.add(Problem.error(at, "redact applies to text; " + t.name() + "." + f.name() + " is " + f.type()));
                    List<String> ps = r.patterns().isEmpty() ? Redactor.PATTERNS : r.patterns();
                    try {
                        new Redactor(ps);
                    } catch (IllegalArgumentException e) {
                        p.add(Problem.error(at + ".patterns", e.getMessage()));
                    }
                    ops.add(REDACT); pats.add(ps);
                    // a marker can be longer than the text it replaces: redacted text has no length bound
                    LogicalType rt = f.type().kind() == LogicalType.Kind.STRING ? LogicalType.of(LogicalType.Kind.STRING) : f.type();
                    fieldsOut.add(new Schema.Field(f.name(), rt, f.nullable(), new Protection(m, rt)));
                } else {
                    needsKey = true;
                    ops.add(ENCRYPT); pats.add(null);
                    fieldsOut.add(new Schema.Field(f.name(), LogicalType.of(LogicalType.Kind.BYTES), f.nullable(),
                            new Protection(m, f.type())));
                }
            }
            // derive reads the plaintext row, with the marks this plan gives it
            List<Schema.Field> marked = new ArrayList<>();
            for (int i = 0; i < t.fields().size(); i++) {
                Schema.Field f = t.fields().get(i);
                int o = names.indexOf(f.name());
                Protection.Mode m = o >= 0 ? modes.get(o) : null;
                boolean dropped = o < 0;
                marked.add(m != null || dropped
                        ? new Schema.Field(f.name(), f.type(), f.nullable(), new Protection(m == null ? Protection.Mode.RANDOMIZED : m, f.type()))
                        : f);
            }
            for (var e : derive.entrySet()) {
                String at = path + ".derive." + e.getKey();
                Derivation dv;
                try {
                    dv = Derivation.compile(e.getKey(), e.getValue(), marked);
                } catch (dev.arus.runtime.expr.Expr.CompileError x) {
                    if (x.getMessage().startsWith("unknown field")) {   // not a field of this table: derive does not apply here
                        if (!deriveMiss.containsKey(e.getKey())) deriveMiss.put(e.getKey(), x.getMessage());
                        continue;
                    }
                    p.add(Problem.error(at, x.getMessage()));
                    continue;
                }
                deriveMiss.put(e.getKey(), null);
                if (t.indexOf(dv.name()) >= 0)
                    p.add(Problem.error(at, "table " + t.name() + " already has a column " + dv.name()));
                names.add(dv.name()); ops.add(DERIVE); src.add(-1); modes.add(null); plain.add(null); ders.add(dv); pats.add(null);
                scr.add(null);
                fieldsOut.add(new Schema.Field(dv.name(), dv.compiled().type, true));
                anyProtection = true;
            }
            Schema.Table ot = new Schema.Table(t.name(), fieldsOut, t.primaryKey().stream()
                    .filter(k -> fieldsOut.stream().anyMatch(f -> f.name().equals(k))).toList());
            out.add(ot);
            boolean pkProtected = t.primaryKey().stream().anyMatch(k -> {
                Schema.Field f = ot.field(k);
                return f != null && f.isProtected();
            });
            int[] pkOut = ot.primaryKey().stream().mapToInt(ot::indexOf).toArray();
            @SuppressWarnings("rawtypes") List[] patArr = pats.toArray(new List[0]);
            byte[] opArr = new byte[ops.size()];
            for (int i = 0; i < opArr.length; i++) opArr[i] = ops.get(i);
            plans.put(t.name(), new TablePlan(t.name(), names.toArray(String[]::new), opArr,
                    src.stream().mapToInt(Integer::intValue).toArray(), modes.toArray(Protection.Mode[]::new),
                    plain.toArray(LogicalType[]::new), ders.toArray(Derivation[]::new), patArr, pkProtected, pkOut,
                    t.primaryKey().isEmpty() && anyProtection,
                    t.fields().stream().map(Schema.Field::type).toArray(LogicalType[]::new),
                    scr.toArray(Scrambler[]::new)));
        }
        if (hashNeedsKey(plans)) needsKey = true;
        deriveMiss.forEach((k, why) -> {
            if (why != null) p.add(Problem.error(path + ".derive." + k, why + " (no table of the source has every field it reads)"));
        });

        Object key = block.get("key");
        if (needsKey && key == null)
            p.add(Problem.error(path + ".key", "protected fields need a key: a secret reference such as ${file:/run/secrets/pii-key}"));
        else if (key != null && !dev.arus.spi.Secrets.isReference(String.valueOf(key)))
            p.add(Problem.error(path + ".key", "the key must be a secret reference (${env:...} or ${file:...}), never the key itself"));
        if (p.stream().anyMatch(x -> x.severity() == Problem.Severity.ERROR)) return new Result(null, p);
        return new Result(new ProtectPlan(key == null ? null : String.valueOf(key), needsKey, plans, new Schema(out)), p);
    }

    private static boolean hashNeedsKey(Map<String, TablePlan> plans) {
        return plans.values().stream().anyMatch(TablePlan::hashRecordId);
    }

    /**
     * Reads a schema catalog file (until the control plane owns it, M4): table → column → mode, or
     * {@code { mode: redact, patterns: [...] }}.
     */
    @SuppressWarnings("unchecked")
    public static Map<String, Map<String, Rule>> catalog(Map<String, Object> yaml) {
        Map<String, Map<String, Rule>> out = new LinkedHashMap<>();
        List<Problem> p = new ArrayList<>();
        yaml.forEach((table, cols) -> {
            if (!(cols instanceof Map<?, ?> m)) {
                p.add(Problem.error("catalog." + table, "must be a map of column to mode"));
                return;
            }
            Map<String, Rule> rules = new LinkedHashMap<>();
            ((Map<String, Object>) m).forEach((col, v) -> {
                Rule r = rule("catalog." + table + "." + col, v, p);
                if (r != null) rules.put(col, r);
            });
            out.put(table, rules);
        });
        if (!p.isEmpty()) throw new IllegalArgumentException(p.toString());
        return out;
    }

    /** The column a field key names in table t, or null: {@code col} applies to every table, {@code table.col} to one. */
    static String appliesTo(String key, Schema.Table t) {
        if (t.indexOf(key) >= 0) return key;
        String prefix = t.name() + ".";
        if (key.startsWith(prefix) && t.indexOf(key.substring(prefix.length())) >= 0) return key.substring(prefix.length());
        return null;
    }

    @SuppressWarnings("unchecked")
    static Rule rule(String at, Object v, List<Problem> p) {
        String mode;
        List<String> patterns = List.of();
        int keepFirst = 0, keepLast = 0, shiftDays = 0;
        List<String> keys = List.of();
        if (v instanceof String s) mode = s;
        else if (v instanceof Map<?, ?> m) {
            for (Object k : m.keySet())
                if (!List.of("mode", "patterns", "keep_first", "keep_last", "shift_days", "keys").contains(String.valueOf(k)))
                    p.add(Problem.error(at + "." + k, "unknown key"));
            mode = m.get("mode") == null ? "randomized" : String.valueOf(m.get("mode"));
            Object ps = m.get("patterns");
            if (ps instanceof List<?> l) patterns = l.stream().map(String::valueOf).toList();
            else if (ps != null) p.add(Problem.error(at + ".patterns", "must be a list"));
            keepFirst = count(at + ".keep_first", m.get("keep_first"), 0, 64, p);
            keepLast = count(at + ".keep_last", m.get("keep_last"), 0, 64, p);
            shiftDays = count(at + ".shift_days", m.get("shift_days"), 1, 36_500, p);
            Object ks = m.get("keys");
            if (ks instanceof List<?> l && !l.isEmpty()) keys = l.stream().map(String::valueOf).toList();
            else if (ks != null) p.add(Problem.error(at + ".keys", "must be a non-empty list of JSON keys"));
            if (!mode.equals("scramble"))
                for (String k : List.of("keep_first", "keep_last", "shift_days", "keys"))
                    if (m.containsKey(k)) p.add(Problem.error(at + "." + k, k + " applies to mode scramble"));
        } else {
            p.add(Problem.error(at, "must be a mode or { mode: ..., patterns: [...] }"));
            return null;
        }
        if (!List.of("randomized", "deterministic", "token", "redact", "scramble", "drop").contains(mode)) {
            p.add(Problem.error(at, "unknown mode " + mode + "; use randomized, deterministic, token, redact, scramble or drop"));
            return null;
        }
        if (!patterns.isEmpty() && !mode.equals("redact")) p.add(Problem.error(at + ".patterns", "patterns apply to mode redact"));
        return new Rule(mode, patterns, keepFirst, keepLast, shiftDays, keys);
    }

    /** A whole number in [min, max], or 0 when absent. */
    private static int count(String at, Object v, int min, int max, List<Problem> p) {
        if (v == null) return 0;
        if (v instanceof Integer i && i >= min && i <= max) return i;
        p.add(Problem.error(at, "must be a whole number from " + min + " to " + max));
        return 0;
    }

    /**
     * Spec §5.10 "Siapa yang menandai": the pipeline may add a mark or tighten the catalog's: redact → any encryption,
     * deterministic → token or randomized, any → drop. Anything else loosens it and is refused.
     */
    static Rule effective(String at, String column, Rule catalog, Rule pipeline, List<Problem> p) {
        if (pipeline == null) return catalog;
        if (catalog == null) return pipeline;
        String c = catalog.mode(), q = pipeline.mode();
        boolean ok = c.equals(q) || q.equals("drop")
                || c.equals("redact") && List.of("randomized", "deterministic", "token", "scramble").contains(q)
                || c.equals("scramble") && List.of("token", "randomized").contains(q)
                || c.equals("deterministic") && List.of("token", "randomized").contains(q);
        if (!ok) {
            p.add(Problem.error(at, "the catalog marks " + column + " as " + c + "; a pipeline may only tighten that "
                    + "(redact → scramble or encryption, scramble → token or randomized, deterministic → token or "
                    + "randomized, any → drop), not change it to " + q));
            return catalog;
        }
        if (c.equals("scramble") && q.equals("scramble") && (pipeline.keepFirst() > catalog.keepFirst()
                || pipeline.keepLast() > catalog.keepLast() || pipeline.shift() < catalog.shift())) {
            p.add(Problem.error(at, "the catalog scrambles " + column + " keeping " + catalog.keepFirst() + " first and "
                    + catalog.keepLast() + " last characters, shifting dates up to " + catalog.shift() + " days; a "
                    + "pipeline may keep less and shift further, not keep more or shift less"));
            return catalog;
        }
        if (c.equals("scramble") && q.equals("scramble") && !pipeline.keys().isEmpty()
                && (catalog.keys().isEmpty() || !pipeline.keys().containsAll(catalog.keys()))) {
            p.add(Problem.error(at + ".keys", "the catalog scrambles " + (catalog.keys().isEmpty() ? "every value of "
                    + column : column + " under " + catalog.keys()) + "; a pipeline may add keys, not remove them"));
            return catalog;
        }
        if (c.equals("redact") && q.equals("redact") && !pipeline.patterns().containsAll(catalog.patterns().isEmpty()
                ? Redactor.PATTERNS : catalog.patterns())) {
            p.add(Problem.error(at + ".patterns", "the catalog redacts " + column + " with " + (catalog.patterns().isEmpty()
                    ? Redactor.PATTERNS : catalog.patterns()) + "; a pipeline may add patterns, not remove them"));
            return catalog;
        }
        return pipeline;
    }

    // ------------------------------------------------------------------ decrypt at a sink

    public record DecryptView(Schema schema, dev.arus.spi.RecordDecryptor decryptor, List<Problem> problems) {}

    /**
     * The sink's view of its input for {@code decrypt: [fields]}: those fields get their plain type back and lose the
     * mark; the returned decryptor turns wire records into that view. Refuses unprotected fields and tokens.
     *
     * @param input the sink's input: the output of this plan after the transform nodes (which keep protected fields
     *              under their own name, so the column name still is the associated data)
     */
    public DecryptView decryptView(String path, Schema input, List<String> fields) {
        Schema output = input;
        List<Problem> p = new ArrayList<>();
        Map<String, int[]> idx = new LinkedHashMap<>();
        List<Schema.Table> view = new ArrayList<>();
        for (String k : fields)
            if (output.tables().stream().noneMatch(t -> appliesTo(k, t) != null))
                p.add(Problem.error(path + ".decrypt", k + " is not a field of the input"));
        for (Schema.Table t : output.tables()) {
            List<Schema.Field> fs = new ArrayList<>(t.fields());
            List<Integer> di = new ArrayList<>();
            for (String k : fields) {
                String col = appliesTo(k, t);
                if (col == null) continue;
                int i = t.indexOf(col);
                Schema.Field f = t.fields().get(i);
                if (!f.isProtected()) {
                    p.add(Problem.error(path + ".decrypt", t.name() + "." + col + " is not protected; there is nothing to decrypt"));
                } else if (!f.protection().mode().decryptable()) {
                    p.add(Problem.error(path + ".decrypt", t.name() + "." + col + " is " + f.protection().mode().name()
                            .toLowerCase() + ", which cannot be decrypted" + (f.protection().mode() == Protection.Mode.TOKEN
                            ? "; sinks always receive the token" : "")));
                } else {
                    fs.set(i, new Schema.Field(f.name(), f.protection().plainType(), f.nullable()));
                    di.add(i);
                }
            }
            view.add(new Schema.Table(t.name(), fs, t.primaryKey()));
            if (!di.isEmpty()) idx.put(t.name(), di.stream().mapToInt(Integer::intValue).toArray());
        }
        if (p.stream().anyMatch(x -> x.severity() == Problem.Severity.ERROR) || idx.isEmpty())
            return new DecryptView(new Schema(view), dev.arus.spi.RecordDecryptor.NONE, p);
        return new DecryptView(new Schema(view), new FieldDecryptor(keyReference, output, idx), p);
    }
}
