package dev.arus.spi;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Schema of a port: one or more tables (a CDC source may read several), each an ordered list of fields
 * with an optional primary key. Table order is stable and is part of the record serialization.
 */
public final class Schema implements Serializable {
    private static final long serialVersionUID = 1L;

    /** {@code protection} is null for an ordinary field (spec §5.10). */
    public record Field(String name, LogicalType type, boolean nullable, Protection protection) implements Serializable {
        public Field {
            Objects.requireNonNull(name);
            Objects.requireNonNull(type);
        }

        public Field(String name, LogicalType type, boolean nullable) { this(name, type, nullable, null); }

        public boolean isProtected() { return protection != null; }
    }

    public record Table(String name, List<Field> fields, List<String> primaryKey) implements Serializable {
        public Table {
            Objects.requireNonNull(name);
            fields = List.copyOf(fields);
            primaryKey = List.copyOf(primaryKey);
            for (String k : primaryKey)
                if (fields.stream().noneMatch(f -> f.name().equals(k)))
                    throw new IllegalArgumentException("primary key column " + k + " not in table " + name);
        }

        public int indexOf(String field) {
            for (int i = 0; i < fields.size(); i++) if (fields.get(i).name().equals(field)) return i;
            return -1;
        }

        public Field field(String name) {
            int i = indexOf(name);
            return i < 0 ? null : fields.get(i);
        }
    }

    private final List<Table> tables;
    private final Map<String, Integer> index;

    public Schema(List<Table> tables) {
        this.tables = List.copyOf(tables);
        Map<String, Integer> idx = new LinkedHashMap<>();
        for (int i = 0; i < this.tables.size(); i++)
            if (idx.put(this.tables.get(i).name(), i) != null)
                throw new IllegalArgumentException("duplicate table " + this.tables.get(i).name());
        this.index = Collections.unmodifiableMap(idx);
    }

    public List<Table> tables() { return tables; }

    public Table table(String name) {
        Integer i = index.get(name);
        return i == null ? null : tables.get(i);
    }

    public int tableIndex(String name) {
        Integer i = index.get(name);
        if (i == null) throw new IllegalArgumentException("unknown table " + name);
        return i;
    }

    public static Builder builder() { return new Builder(); }

    public static final class Builder {
        private final List<Table> tables = new ArrayList<>();
        private String name;
        private List<Field> fields;
        private List<String> pk;

        public Builder table(String name) {
            flush();
            this.name = name;
            this.fields = new ArrayList<>();
            this.pk = List.of();
            return this;
        }

        public Builder field(String name, LogicalType type, boolean nullable) {
            fields.add(new Field(name, type, nullable));
            return this;
        }

        public Builder primaryKey(String... cols) {
            pk = List.of(cols);
            return this;
        }

        public Schema build() {
            flush();
            return new Schema(tables);
        }

        private void flush() {
            if (name != null) tables.add(new Table(name, fields, pk));
            name = null;
        }
    }

    @Override public boolean equals(Object o) { return o instanceof Schema s && s.tables.equals(tables); }
    @Override public int hashCode() { return tables.hashCode(); }
    @Override public String toString() { return "Schema" + tables; }
}
