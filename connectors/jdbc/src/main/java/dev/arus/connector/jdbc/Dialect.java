package dev.arus.connector.jdbc;

import dev.arus.spi.LogicalType;
import dev.arus.spi.LogicalType.Kind;
import java.util.List;
import java.util.stream.Collectors;

/** What differs between target databases: identifier quoting, upsert syntax, and type names. */
enum Dialect {
    POSTGRES {
        @Override String quote(String id) { return "\"" + id.replace("\"", "\"\"") + "\""; }

        @Override
        String upsert(String table, List<String> cols, List<String> placeholders, List<String> key) {
            return upsertFrom(table, cols, "VALUES (" + String.join(", ", placeholders) + ")", key);
        }

        @Override
        String upsertFrom(String table, List<String> cols, String source, List<String> key) {
            String insert = "INSERT INTO " + table + " (" + join(cols) + ") " + source;
            List<String> rest = cols.stream().filter(c -> !key.contains(c)).toList();
            String conflict = " ON CONFLICT (" + join(key) + ") ";
            if (rest.isEmpty()) return insert + conflict + "DO NOTHING";
            return insert + conflict + "DO UPDATE SET "
                    + rest.stream().map(c -> quote(c) + " = EXCLUDED." + quote(c)).collect(Collectors.joining(", "));
        }

        @Override
        String placeholder(String targetType) {
            // pgjdbc sends strings as varchar; these column types need an explicit cast.
            return switch (targetType) {
                case "json", "jsonb", "uuid" -> "CAST(? AS " + targetType + ")";
                default -> "?";
            };
        }

        @Override
        LogicalType map(String type, Integer precision, Integer scale, Integer dtPrecision, String columnType, Integer length) {
            return switch (type) {
                case "bool" -> LogicalType.of(Kind.BOOLEAN);
                case "int2", "int4" -> LogicalType.of(Kind.INT);
                case "int8" -> LogicalType.of(Kind.BIGINT);
                case "float4" -> LogicalType.of(Kind.FLOAT);
                case "float8" -> LogicalType.of(Kind.DOUBLE);
                case "numeric" -> precision == null ? LogicalType.decimal(1000, 500) : LogicalType.decimal(precision, scale == null ? 0 : scale);
                case "varchar", "bpchar" -> LogicalType.string(length == null ? -1 : length);
                case "uuid" -> LogicalType.string(36);
                case "name" -> LogicalType.string(63);
                case "text", "citext" -> LogicalType.of(Kind.STRING);
                case "json", "jsonb" -> LogicalType.of(Kind.JSON);
                case "bytea" -> LogicalType.of(Kind.BYTES);
                case "date" -> LogicalType.of(Kind.DATE);
                case "time" -> LogicalType.temporal(Kind.TIME, dt(dtPrecision));
                case "timestamp" -> LogicalType.temporal(Kind.TIMESTAMP, dt(dtPrecision));
                case "timestamptz" -> LogicalType.temporal(Kind.TIMESTAMP_LTZ, dt(dtPrecision));
                default -> null;
            };
        }

        @Override
        String ddlType(LogicalType t) {
            return switch (t.kind()) {
                case BOOLEAN -> "boolean";
                case INT -> "integer";
                case BIGINT -> "bigint";
                case FLOAT -> "real";
                case DOUBLE -> "double precision";
                case DECIMAL -> "numeric(" + t.precision() + ", " + t.scale() + ")";
                case STRING -> t.bounded() ? "varchar(" + t.precision() + ")" : "text";
                case JSON -> "jsonb";
                case BYTES -> "bytea";
                case DATE -> "date";
                case TIME -> t.precision() <= 6 ? "time(" + t.precision() + ")" : null;
                case TIMESTAMP -> t.precision() <= 6 ? "timestamp(" + t.precision() + ")" : null;
                case TIMESTAMP_LTZ -> t.precision() <= 6 ? "timestamptz(" + t.precision() + ")" : null;
            };
        }

        @Override String columnsQuery() {
            return "SELECT column_name, udt_name, is_nullable, numeric_precision, numeric_scale, datetime_precision, data_type, "
                    + "character_maximum_length FROM information_schema.columns WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position";
        }

        @Override String keyQuery() {
            return "SELECT a.attname FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid "
                    + "JOIN pg_namespace n ON n.oid = t.relnamespace "
                    + "JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true "
                    + "JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum "
                    + "WHERE i.indisprimary AND n.nspname = ? AND t.relname = ? ORDER BY k.ord";
        }
    },

    MYSQL {
        @Override String quote(String id) { return "`" + id.replace("`", "``") + "`"; }

        @Override
        String upsert(String table, List<String> cols, List<String> placeholders, List<String> key) {
            String insert = "INSERT INTO " + table + " (" + join(cols) + ") VALUES (" + String.join(", ", placeholders) + ") AS new";
            List<String> rest = cols.stream().filter(c -> !key.contains(c)).toList();
            List<String> set = rest.isEmpty() ? List.of(key.get(0)) : rest;   // no-op update keeps the statement valid
            return insert + " ON DUPLICATE KEY UPDATE "
                    + set.stream().map(c -> quote(c) + " = new." + quote(c)).collect(Collectors.joining(", "));
        }

        @Override String placeholder(String targetType) { return "?"; }

        @Override
        LogicalType map(String type, Integer precision, Integer scale, Integer dtPrecision, String columnType, Integer length) {
            return switch (type) {
                case "tinyint" -> columnType.startsWith("tinyint(1)") ? LogicalType.of(Kind.BOOLEAN) : LogicalType.of(Kind.INT);
                case "bit" -> columnType.equals("bit(1)") ? LogicalType.of(Kind.BOOLEAN) : null;
                case "smallint", "mediumint", "int" -> LogicalType.of(Kind.INT);
                case "bigint" -> LogicalType.of(Kind.BIGINT);
                case "float" -> LogicalType.of(Kind.FLOAT);
                case "double" -> LogicalType.of(Kind.DOUBLE);
                case "decimal" -> LogicalType.decimal(precision, scale == null ? 0 : scale);
                case "char", "varchar" -> LogicalType.string(length == null ? -1 : length);   // length in characters
                // text types are sized in bytes; utf8mb4 needs up to 4 per character
                case "tinytext" -> LogicalType.string(63);
                case "text" -> LogicalType.string(16383);
                // 16 MiB and more: above max_record_bytes, so no record that reaches the sink is too long
                case "mediumtext", "longtext" -> LogicalType.of(Kind.STRING);
                case "json" -> LogicalType.of(Kind.JSON);
                case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob" -> LogicalType.of(Kind.BYTES);
                case "date" -> LogicalType.of(Kind.DATE);
                case "time" -> LogicalType.temporal(Kind.TIME, dt0(dtPrecision));
                case "datetime" -> LogicalType.temporal(Kind.TIMESTAMP, dt0(dtPrecision));
                case "timestamp" -> LogicalType.temporal(Kind.TIMESTAMP_LTZ, dt0(dtPrecision));
                default -> null;
            };
        }

        @Override
        String ddlType(LogicalType t) {
            return switch (t.kind()) {
                case BOOLEAN -> "tinyint(1)";
                case INT -> "int";
                case BIGINT -> "bigint";
                case FLOAT -> "float";
                case DOUBLE -> "double";
                case DECIMAL -> t.precision() <= 65 && t.scale() <= 30 ? "decimal(" + t.precision() + ", " + t.scale() + ")" : null;
                case STRING -> t.bounded() && t.precision() <= 16383 ? "varchar(" + t.precision() + ")" : "longtext";
                case JSON -> "json";
                case BYTES -> "longblob";
                case DATE -> "date";
                case TIME -> t.precision() <= 6 ? "time(" + t.precision() + ")" : null;
                case TIMESTAMP -> t.precision() <= 6 ? "datetime(" + t.precision() + ")" : null;
                case TIMESTAMP_LTZ -> t.precision() <= 6 ? "timestamp(" + t.precision() + ") NULL" : null;
            };
        }

        @Override String columnsQuery() {
            return "SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale, datetime_precision, column_type, "
                    + "character_maximum_length FROM information_schema.columns WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position";
        }

        @Override String keyQuery() {
            return "SELECT column_name FROM information_schema.key_column_usage "
                    + "WHERE table_schema = ? AND table_name = ? AND constraint_name = 'PRIMARY' ORDER BY ordinal_position";
        }

        @Override String bytesType() { return "longblob"; }

        @Override String defaultSchema(java.sql.Connection conn) throws java.sql.SQLException { return conn.getCatalog(); }

        @Override boolean schemaIsCatalog() { return true; }
    },

    /**
     * SQL Server 2017 and later. The upsert is a MERGE with HOLDLOCK, which locks the key range so that a concurrent
     * insert of the same key waits instead of failing (without it MERGE is not atomic against other sessions).
     *
     * Lengths are counted conservatively, so validation never accepts a value that the target could refuse or alter:
     * nchar/nvarchar(n) hold n UTF-16 code units, and a character outside the Basic Multilingual Plane takes two, so
     * they hold n/2 characters for certain; char/varchar store bytes in the column's code page and are accepted only
     * with a UTF-8 collation (up to 4 bytes a character, n/4), since other code pages replace what they cannot
     * represent with '?'. datetime keeps 1/300 s, which is exact for 2 fractional digits.
     */
    SQLSERVER {
        @Override String quote(String id) { return "[" + id.replace("]", "]]") + "]"; }

        @Override
        String upsert(String table, List<String> cols, List<String> placeholders, List<String> key) {
            String src = "VALUES (" + String.join(", ", placeholders) + ")";
            List<String> rest = cols.stream().filter(c -> !key.contains(c)).toList();
            StringBuilder b = new StringBuilder("MERGE INTO ").append(table).append(" WITH (HOLDLOCK) AS t USING (")
                    .append(src).append(") AS s (").append(join(cols)).append(") ON ")
                    .append(key.stream().map(k -> "t." + quote(k) + " = s." + quote(k)).collect(Collectors.joining(" AND ")));
            if (!rest.isEmpty())
                b.append(" WHEN MATCHED THEN UPDATE SET ")
                        .append(rest.stream().map(c -> "t." + quote(c) + " = s." + quote(c)).collect(Collectors.joining(", ")));
            return b.append(" WHEN NOT MATCHED THEN INSERT (").append(join(cols)).append(") VALUES (")
                    .append(cols.stream().map(c -> "s." + quote(c)).collect(Collectors.joining(", "))).append(");").toString();
        }

        @Override String placeholder(String targetType) { return "?"; }

        @Override
        LogicalType map(String type, Integer precision, Integer scale, Integer dtPrecision, String collation, Integer length) {
            return switch (type) {
                case "bit" -> LogicalType.of(Kind.BOOLEAN);
                case "tinyint", "smallint", "int" -> LogicalType.of(Kind.INT);
                case "bigint" -> LogicalType.of(Kind.BIGINT);
                case "real" -> LogicalType.of(Kind.FLOAT);
                case "float" -> precision != null && precision <= 24 ? LogicalType.of(Kind.FLOAT) : LogicalType.of(Kind.DOUBLE);
                case "decimal", "numeric" -> LogicalType.decimal(precision, scale == null ? 0 : scale);
                case "money" -> LogicalType.decimal(19, 4);
                case "smallmoney" -> LogicalType.decimal(10, 4);
                case "nchar", "nvarchar" -> length == null || length < 0 ? LogicalType.of(Kind.STRING) : LogicalType.string(length / 2);
                case "char", "varchar" -> !collation.contains("_utf8") ? null
                        : length == null || length < 0 ? LogicalType.of(Kind.STRING) : LogicalType.string(length / 4);
                case "uniqueidentifier" -> LogicalType.string(36);
                case "binary", "varbinary" -> LogicalType.of(Kind.BYTES);
                case "date" -> LogicalType.of(Kind.DATE);
                case "time" -> LogicalType.temporal(Kind.TIME, dt7(dtPrecision));
                case "datetime2" -> LogicalType.temporal(Kind.TIMESTAMP, dt7(dtPrecision));
                case "datetime" -> LogicalType.temporal(Kind.TIMESTAMP, 2);
                case "datetimeoffset" -> LogicalType.temporal(Kind.TIMESTAMP_LTZ, dt7(dtPrecision));
                default -> null;
            };
        }

        @Override
        String ddlType(LogicalType t) {
            return switch (t.kind()) {
                case BOOLEAN -> "bit";
                case INT -> "int";
                case BIGINT -> "bigint";
                case FLOAT -> "real";
                case DOUBLE -> "float";
                case DECIMAL -> t.precision() <= 38 ? "decimal(" + t.precision() + ", " + t.scale() + ")" : null;
                case STRING -> t.bounded() && t.precision() <= 2000 ? "nvarchar(" + Math.max(1, 2 * t.precision()) + ")" : "nvarchar(max)";
                case JSON -> "nvarchar(max)";
                case BYTES -> "varbinary(max)";
                case DATE -> "date";
                case TIME -> t.precision() <= 7 ? "time(" + t.precision() + ")" : null;
                case TIMESTAMP -> t.precision() <= 7 ? "datetime2(" + t.precision() + ")" : null;
                case TIMESTAMP_LTZ -> t.precision() <= 7 ? "datetimeoffset(" + t.precision() + ")" : null;
            };
        }

        @Override String columnsQuery() {
            return "SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale, datetime_precision, "
                    + "COALESCE(collation_name, ''), character_maximum_length FROM information_schema.columns "
                    + "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position";
        }

        @Override String keyQuery() {
            return "SELECT k.column_name FROM information_schema.table_constraints c JOIN information_schema.key_column_usage k "
                    + "ON k.constraint_schema = c.constraint_schema AND k.constraint_name = c.constraint_name "
                    + "WHERE c.constraint_type = 'PRIMARY KEY' AND c.table_schema = ? AND c.table_name = ? ORDER BY k.ordinal_position";
        }

        @Override
        String createIfAbsent(String schemaDotTable, String columns) {
            return "IF OBJECT_ID(N'" + table(schemaDotTable).replace("'", "''") + "', N'U') IS NULL CREATE TABLE "
                    + table(schemaDotTable) + " (" + columns + ")";
        }

        @Override String bytesType() { return "varbinary(max)"; }

        @Override String limit(String select, String param) { return select + " OFFSET 0 ROWS FETCH NEXT " + param + " ROWS ONLY"; }

        @Override String addColumn(String table, String column, String type) { return "ALTER TABLE " + table + " ADD " + column + " " + type; }

        @Override String defaultSchema(java.sql.Connection conn) throws java.sql.SQLException {
            String s = conn.getSchema();
            return s == null ? "dbo" : s;
        }
    };


    abstract String quote(String id);

    abstract String upsert(String table, List<String> cols, List<String> placeholders, List<String> key);

    abstract String placeholder(String targetType);

    /** The upsert with its rows from {@code source}, a VALUES list or a SELECT ({@link PgCopy}). */
    String upsertFrom(String table, List<String> cols, String source, List<String> key) {
        throw new UnsupportedOperationException(name() + " has no upsert from a query");
    }

    /** Target column → logical type; null = not supported. */
    abstract LogicalType map(String type, Integer precision, Integer scale, Integer dtPrecision, String columnType, Integer length);

    /** Column type for a new column holding values of {@code t} without loss; null when there is none. */
    abstract String ddlType(LogicalType t);

    abstract String columnsQuery();

    abstract String keyQuery();

    /** Creates {@code schemaDotTable} unless it exists; {@code columns} is the column list of CREATE TABLE. */
    String createIfAbsent(String schemaDotTable, String columns) {
        return "CREATE TABLE IF NOT EXISTS " + table(schemaDotTable) + " (" + columns + ")";
    }

    /** Column type for binary data of any length. */
    String bytesType() { return "bytea"; }

    /** {@code select} (which ends in ORDER BY) limited to as many rows as the parameter {@code param} says. */
    String limit(String select, String param) { return select + " LIMIT " + param; }

    String addColumn(String table, String column, String type) { return "ALTER TABLE " + table + " ADD COLUMN " + column + " " + type; }

    /** The schema of a table named without one. */
    String defaultSchema(java.sql.Connection conn) throws java.sql.SQLException { return "public"; }

    /** Whether {@link java.sql.DatabaseMetaData} names the schema as the catalog (MySQL: schema = database). */
    boolean schemaIsCatalog() { return false; }

    String join(List<String> cols) { return cols.stream().map(this::quote).collect(Collectors.joining(", ")); }

    String table(String schemaDotTable) {
        int i = schemaDotTable.indexOf('.');
        return i < 0 ? quote(schemaDotTable) : quote(schemaDotTable.substring(0, i)) + "." + quote(schemaDotTable.substring(i + 1));
    }

    static Dialect of(String url) {
        if (url.startsWith("jdbc:postgresql:")) return POSTGRES;
        if (url.startsWith("jdbc:mysql:")) return MYSQL;
        if (url.startsWith("jdbc:sqlserver:")) return SQLSERVER;
        throw new IllegalArgumentException("unsupported JDBC url " + masked(url) + " (postgresql, mysql and sqlserver are supported)");
    }

    /**
     * Opens a connection whose session reads and writes instants in UTC. Without it MySQL Connector/J converts
     * an instant to the JVM's local zone before sending it, which shifts TIMESTAMP columns by the zone offset.
     */
    static java.sql.Connection connect(String url, String user, String password) throws java.sql.SQLException {
        java.util.Properties p = new java.util.Properties();
        p.setProperty("user", user);
        p.setProperty("password", password == null ? "" : password);
        if (of(url) == MYSQL) {
            p.setProperty("connectionTimeZone", "UTC");
            p.setProperty("forceConnectionTimeZoneToSession", "true");
            p.setProperty("preserveInstants", "true");
        }
        return Drivers.connect(url, p);
    }

    /** The URL without credentials: user:password@ in the authority, or SQL Server's password=... property. */
    static String masked(String url) {
        return url.replaceAll("//[^@/]*@", "//***@").replaceAll("(?i)(password|pwd)=[^;&]*", "$1=***");
    }

    private static int dt7(Integer p) { return p == null ? 7 : p; }

    private static int dt(Integer p) { return p == null ? 6 : p; }

    private static int dt0(Integer p) { return p == null ? 0 : p; }
}
