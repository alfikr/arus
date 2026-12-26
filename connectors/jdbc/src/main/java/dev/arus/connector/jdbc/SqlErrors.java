package dev.arus.connector.jdbc;

import java.sql.BatchUpdateException;
import java.sql.SQLException;

/**
 * Describes a failed write without the values involved. Database messages often quote the row ("Failing row
 * contains (...)", "Duplicate entry '...'"), and in the committer that row may hold fields decrypted for this sink
 * (spec §5.10). So only the SQLState, a reason name, and the column, table or constraint as the driver reports them
 * structurally are kept. Message text is kept only for classes that are about the connection, credentials, an
 * unsupported feature or the statement itself, never about data.
 */
final class SqlErrors {
    private SqlErrors() {}

    /** The SQLException that carries the cause: the next exception of a batch failure, or the innermost one. */
    static SQLException root(Throwable e) {
        SQLException found = null;
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof SQLException s) {
                found = s;
                if (s instanceof BatchUpdateException && s.getNextException() != null) found = s.getNextException();
            }
        }
        return found;
    }

    /** What trying a failed write again can do. */
    enum Kind {
        /** The connection, a lock, a deadlock or a failover: the same write is likely to pass a moment later. */
        TRANSIENT,
        /**
         * The target refuses the data: a constraint, a type, a length. Only a change elsewhere helps: another sink
         * subtask committing first (a UNIQUE value that moves between rows), or someone fixing the target.
         */
        DATA,
        /** Anything else, e.g. credentials or a statement the target does not know: left to a restart of the job. */
        OTHER
    }

    static final java.util.Set<String> TRANSIENT_STATES = java.util.Set.of(
            "40001", "40P01", "40003",        // serialization failure, deadlock, statement completion unknown
            "55P03",                          // PostgreSQL lock_not_available (lock_timeout)
            "57P01", "57P02", "57P03",        // PostgreSQL admin/crash shutdown, cannot connect now (failover)
            "53300",                          // too many connections
            "HYT00", "HYT01");                // timeouts
    /**
     * Vendor codes of transient failures. MySQL: 1205 lock wait timeout, 1213 deadlock, 2006/2013 server gone or
     * connection lost. SQL Server: 1205 deadlock victim, 1222 lock timeout, and Azure SQL's failover and throttling
     * codes. 1222 is a MySQL code as well, but for a SELECT the sink does not run.
     */
    static final java.util.Set<Integer> TRANSIENT_CODES = java.util.Set.of(1205, 1213, 2006, 2013, 1222, 40613, 40197,
            40501, 49918, 49919, 49920, 10928, 10929);
    static final java.util.Set<String> DATA_REASONS = java.util.Set.of("not_null_violation", "unique_violation",
            "foreign_key_violation", "check_violation", "integrity_violation", "value_too_long",
            "numeric_value_out_of_range", "data_exception");

    static Kind kind(SQLException e) {
        if (e == null) return Kind.OTHER;
        String state = e.getSQLState() == null ? "" : e.getSQLState();
        if (e instanceof java.sql.SQLTransientException || e instanceof java.sql.SQLRecoverableException
                || state.startsWith("08") || TRANSIENT_STATES.contains(state) || TRANSIENT_CODES.contains(e.getErrorCode()))
            return Kind.TRANSIENT;
        return DATA_REASONS.contains(reason(e)) ? Kind.DATA : Kind.OTHER;
    }

    /** Reason label for {@code arus_sink_rejected_total{reason}}. */
    static String reason(SQLException e) {
        if (e == null) return "other";
        String state = e.getSQLState() == null ? "" : e.getSQLState();
        // MySQL folds most integrity errors into 23000; its vendor code tells them apart
        switch (e.getErrorCode()) {
            case 1213: return "deadlock";
            case 1048: return "not_null_violation";
            case 1062: return "unique_violation";
            case 1406: return "value_too_long";
            case 1264: return "numeric_value_out_of_range";
            case 1452: return "foreign_key_violation";
            // SQL Server (SQLState 23000 and others); none of these numbers is a MySQL code
            case 515: return "not_null_violation";
            case 2601, 2627: return "unique_violation";
            case 547: return "integrity_violation";   // foreign key or check constraint, the message tells which
            case 2628, 8152: return "value_too_long";
            case 8115: return "numeric_value_out_of_range";
            default: break;
        }
        return switch (state) {
            case "23502" -> "not_null_violation";
            case "23505" -> "unique_violation";
            case "23503" -> "foreign_key_violation";
            case "23514" -> "check_violation";
            case "22001" -> "value_too_long";
            case "22003" -> "numeric_value_out_of_range";
            case "40001" -> "serialization_failure";
            case "40P01" -> "deadlock";
            case "55P03" -> "lock_timeout";
            case "57P01", "57P02", "57P03" -> "server_shutdown";
            case "53300" -> "too_many_connections";
            default -> {
                if (state.startsWith("08")) yield "connection";
                if (state.startsWith("28")) yield "authorization";
                if (state.startsWith("42")) yield "statement";
                if (state.startsWith("22")) yield "data_exception";
                if (state.startsWith("23")) yield "integrity_violation";
                yield "other";
            }
        };
    }

    static String describe(Throwable e) {
        SQLException s = root(e);
        if (s == null) return e.getClass().getSimpleName();
        String state = s.getSQLState() == null ? "?" : s.getSQLState();
        StringBuilder b = new StringBuilder("SQLState ").append(state).append(" (").append(reason(s)).append(')');
        if (s.getErrorCode() != 0) b.append(", vendor code ").append(s.getErrorCode());
        if (s instanceof org.postgresql.util.PSQLException p && p.getServerErrorMessage() != null) {
            var m = p.getServerErrorMessage();
            if (m.getTable() != null) b.append(", table ").append(m.getSchema() == null ? "" : m.getSchema() + ".").append(m.getTable());
            if (m.getColumn() != null) b.append(", column ").append(m.getColumn());
            if (m.getConstraint() != null) b.append(", constraint ").append(m.getConstraint());
        }
        if (state.startsWith("08") || state.startsWith("0A") || state.startsWith("28") || state.startsWith("3D")
                || state.startsWith("42"))
            b.append(": ").append(s.getMessage());
        return b.toString();
    }
}
