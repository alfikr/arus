package dev.arus.connector.cdc.sqlserver;

import dev.arus.spi.PipelineStop;
import io.debezium.connector.sqlserver.Lsn;
import java.sql.SQLException;
import org.apache.flink.cdc.connectors.base.config.JdbcSourceConfig;
import org.apache.flink.cdc.connectors.base.relational.connection.JdbcConnectionPoolFactory;
import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitBase;
import org.apache.flink.cdc.connectors.base.source.reader.external.FetchTask;
import org.apache.flink.cdc.connectors.sqlserver.source.config.SqlServerSourceConfig;
import org.apache.flink.cdc.connectors.sqlserver.source.dialect.SqlServerDialect;
import org.apache.flink.cdc.connectors.sqlserver.source.dialect.SqlServerPooledDataSourceFactory;

/**
 * Flink CDC's SQL Server dialect, plus the check SQL Server needs before the stream starts: that the changes after
 * the stream's starting position are all still in the change tables.
 *
 * SQL Server keeps no position per reader. Its cleanup job deletes changes older than the retention, together with
 * their entries in {@code cdc.lsn_time_mapping}, whether anyone read them or not; Debezium then reads on from the
 * oldest change left, and the pipeline would continue with a gap. The stream's starting offset is always the commit
 * LSN of a transaction the capture job recorded (a watermark from {@code lsn_time_mapping}, or a change event's), so
 * when it lies below the oldest LSN left in {@code lsn_time_mapping}, the cleanup has passed it, and changes the
 * pipeline has not read may be gone: the pipeline stops with SOURCE_LOST instead (spec §5.6). A fresh start is never
 * affected: its offset is the newest LSN in the mapping, read moments before.
 *
 * The check is conservative: SQL Server does not say whether the deleted range held changes of the pipeline's tables.
 * The position advances only with changes of those tables, so a pipeline whose tables had no change for longer than
 * the retention, while other tables of the database did, also stops with SOURCE_LOST on its next restore, though it
 * missed nothing; a new snapshot is then needed all the same.
 *
 * Positions compare by commit LSN, so the snapshot filter of Flink CDC's stream reader is right here, unlike with
 * PostgreSQL (defect M1.4 no. 1): a change committed after a chunk was read has a commit LSN above that chunk's
 * watermark, which was read before the chunk. The filter assumes the target holds no rows of a chunk read again
 * after a restore beyond what the new read gives; {@code WholeChunkReader} keeps a checkpoint from committing part of
 * a chunk (roadmap M1.5 finding 22).
 */
final class CheckingDialect extends SqlServerDialect {
    private static final long serialVersionUID = 1L;

    private final SqlServerSourceConfig config;
    private final boolean encrypt, trustServerCertificate;

    CheckingDialect(SqlServerSourceConfig config, boolean encrypt, boolean trustServerCertificate) {
        super(config);
        this.config = config;
        this.encrypt = encrypt;
        this.trustServerCertificate = trustServerCertificate;
    }

    /** Flink CDC's connection pool for the snapshot, with the TLS settings its URL leaves out. */
    @Override
    public JdbcConnectionPoolFactory getPooledDataSourceFactory() {
        boolean e = encrypt, t = trustServerCertificate;
        return new SqlServerPooledDataSourceFactory() {
            @Override
            public String getJdbcUrl(JdbcSourceConfig c) {
                return super.getJdbcUrl(c) + ";encrypt=" + e + ";trustServerCertificate=" + t + ";applicationName=arus";
            }
        };
    }

    @Override
    public FetchTask<SourceSplitBase> createFetchTask(SourceSplitBase split) {
        if (split.isStreamSplit()) checkAvailable(split.asStreamSplit().getStartingOffset());
        return super.createFetchTask(split);
    }

    private void checkAvailable(Offset start) {
        String commit = start == null ? null : start.getOffset().get("commit_lsn");
        Lsn from = commit == null ? null : Lsn.valueOf(commit);
        if (from == null || !from.isAvailable()) return;
        byte[] oldest;
        try (var conn = openJdbcConnection(config)) {
            oldest = conn.queryAndMap("SELECT MIN(start_lsn) FROM " + "[" + config.getDatabaseList().get(0).replace("]", "]]")
                    + "].cdc.lsn_time_mapping", rs -> rs.next() ? rs.getBytes(1) : null);
        } catch (SQLException e) {
            throw new IllegalStateException("cannot read cdc.lsn_time_mapping to check the starting position: " + e.getMessage(), e);
        }
        Lsn min = oldest == null ? null : Lsn.valueOf(oldest);
        if (min == null || !min.isAvailable() || from.compareTo(min) < 0)
            throw new PipelineStop(PipelineStop.Status.SOURCE_LOST, null, "the change tables may no longer hold all changes "
                    + "after the pipeline's position " + from + " (oldest left: " + (min == null ? "none" : min) + "): the CDC "
                    + "cleanup job deleted what is older than its retention, so the pipeline cannot continue without a "
                    + "possible gap; start without --restore for a new snapshot");
    }
}
