package dev.arus.connector.jdbc;

import dev.arus.spi.LogicalType;
import java.io.Serializable;

/**
 * Statements for one source table, prepared on the client when the job is built, so the writer only binds
 * values. {@code columns[i]} is source field i; {@code key} are indexes into the source row.
 */
record TablePlan(String source, String target, String upsertSql, String deleteSql, String softDeleteSql,
                 LogicalType[] types, int[] key) implements Serializable {}
