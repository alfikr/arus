package dev.arus.connector.jdbc;

import java.io.Serializable;

/**
 * {@code write_mode: ordered}: the table in the target that records which committables were applied, in the same
 * transaction as their changes. A committable committed again after a restore is then skipped instead of replayed:
 * replaying a sequence of changes onto the state it led to can pass through states a constraint refuses, which an
 * upsert of one change per row cannot.
 *
 * Rows older than {@link #RETENTION_DAYS} are purged; a committable is committed again only on a restore from the
 * checkpoint or savepoint that holds it.
 */
record CommitMarks(String table, String create, String select, String insert, String purge) implements Serializable {
    static final long RETENTION_DAYS = 30;

    static CommitMarks of(Dialect d, String table) {
        String t = d.table(table);
        return new CommitMarks(table,
                "CREATE TABLE IF NOT EXISTS " + t + " (" + d.quote("id") + " varchar(36) NOT NULL PRIMARY KEY, "
                        + d.quote("committed_at") + " bigint NOT NULL)",
                "SELECT 1 FROM " + t + " WHERE " + d.quote("id") + " = ?",
                "INSERT INTO " + t + " (" + d.quote("id") + ", " + d.quote("committed_at") + ") VALUES (?, ?)",
                "DELETE FROM " + t + " WHERE " + d.quote("committed_at") + " < ?");
    }
}
