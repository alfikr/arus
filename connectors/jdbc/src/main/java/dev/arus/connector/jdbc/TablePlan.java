package dev.arus.connector.jdbc;

import dev.arus.spi.LogicalType;
import java.io.Serializable;

/**
 * Statements for one source table, prepared on the client when the job is built, so the writer only binds
 * values. {@code columns[i]} is source field i; {@code key} are indexes into the source row. {@code truncateSql}
 * removes every row as {@code on_delete} removes one (soft delete binds the time); null: truncates are not applied.
 * {@code copy}: upserts in bulk through a staging table ({@code bulk_write: copy}); null: row by row.
 */
record TablePlan(String source, String target, String upsertSql, String deleteSql, String softDeleteSql,
                 String truncateSql, LogicalType[] types, int[] key, PgCopy.Plan copy) implements Serializable {

    TablePlan(String source, String target, String upsertSql, String deleteSql, String softDeleteSql,
              String truncateSql, LogicalType[] types, int[] key) {
        this(source, target, upsertSql, deleteSql, softDeleteSql, truncateSql, types, key, null);
    }

    TablePlan(String source, String target, String upsertSql, String deleteSql, String softDeleteSql, LogicalType[] types,
              int[] key) {
        this(source, target, upsertSql, deleteSql, softDeleteSql, null, types, key, null);
    }
}
