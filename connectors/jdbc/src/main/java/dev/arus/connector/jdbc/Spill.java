package dev.arus.connector.jdbc;

import java.io.Serializable;

/**
 * The table in the target that holds the changes a writer could not keep in memory ({@code max_buffered_rows}).
 *
 * A writer whose buffer is full writes it here as one batch, in its wire form (protected fields still protected),
 * and commits; the committable then names the batch instead of holding its rows. After the checkpoint completes the
 * committer applies the batch to the target tables and deletes it, in one transaction, so the target tables still
 * never hold a change the restored job does not know about. A batch whose checkpoint never completed is never
 * applied; it is purged after {@link #RETENTION_DAYS}, like {@link CommitMarks}.
 */
record Spill(String table, String create, String insert, String count, String select, String delete, String purge)
        implements Serializable {
    static final long RETENTION_DAYS = 30;

    static Spill of(Dialect d, String table) {
        String t = d.table(table);
        String batch = d.quote("batch"), seq = d.quote("seq"), at = d.quote("created_at"), data = d.quote("data");
        return new Spill(table,
                "CREATE TABLE IF NOT EXISTS " + t + " (" + batch + " varchar(36) NOT NULL, " + seq + " integer NOT NULL, "
                        + at + " bigint NOT NULL, " + data + " " + (d == Dialect.MYSQL ? "longblob" : "bytea") + " NOT NULL, "
                        + "PRIMARY KEY (" + batch + ", " + seq + "))",
                "INSERT INTO " + t + " (" + batch + ", " + seq + ", " + at + ", " + data + ") VALUES (?, ?, ?, ?)",
                "SELECT count(*) FROM " + t + " WHERE " + batch + " = ?",
                "SELECT " + seq + ", " + data + " FROM " + t + " WHERE " + batch + " = ? AND " + seq + " >= ? ORDER BY " + seq
                        + " LIMIT ?",
                "DELETE FROM " + t + " WHERE " + batch + " = ?",
                "DELETE FROM " + t + " WHERE " + at + " < ?");
    }

    /** A batch of one writer: its id and how many changes it holds. */
    record Batch(String id, int rows) implements Serializable {}
}
