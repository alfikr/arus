package dev.arus.connector.cdc.postgres;

import org.apache.flink.cdc.connectors.base.config.JdbcSourceConfig;
import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.base.source.reader.external.JdbcSourceFetchTaskContext;
import org.apache.flink.cdc.connectors.postgres.source.PostgresDialect;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfig;
import org.apache.flink.cdc.connectors.postgres.source.fetch.PostgresSourceFetchTaskContext;
import org.apache.flink.cdc.connectors.postgres.source.offset.PostgresOffset;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * Flink CDC's Postgres dialect with the stream reader's snapshot filter turned off, so no change is lost to it
 * (defect M1.4 no. 1, docs/roadmap.md).
 *
 * After the snapshot, Flink CDC's stream reader starts at the oldest chunk's low watermark and drops a change of a
 * row whose chunk was read, unless the change's position lies after that chunk's high watermark (with backfill
 * skipped, its low watermark): the change counts as already contained in what the snapshot read. But the position
 * of a Postgres change event is the LSN of the change, not of its transaction's commit. A transaction that changes a
 * row before the chunk is read and commits after has a position below the watermark, though the snapshot did not see
 * the change: the filter drops it, and the target keeps the old value, or a deleted row, for good. Short transactions
 * hit it too, whenever a chunk read falls between their first change and their commit.
 *
 * The event carries no commit LSN to compare instead, so the filter is not corrected but bypassed. The fetch
 * context's {@code getStreamOffset} is called only by that filter ({@code IncrementalSourceStreamFetcher.shouldEmit}
 * and {@code hasEnterPureStreamPhase} in Flink CDC 3.4); answering {@link PostgresOffset#NO_STOPPING_OFFSET} puts
 * every captured table into the pure stream phase, which emits each change. Offsets that are checkpointed come from
 * the records themselves, not from this method, so positions and restores are unchanged.
 *
 * Correctness then rests on the stream alone: it starts at or before every chunk's low watermark and delivers whole
 * transactions in commit order, so each row ends at its last committed state whatever the snapshot read. The price:
 * changes the snapshot already contained are delivered again (the WAL from the oldest low watermark was read anyway,
 * now it is also written), and until the stream catches up a row can show an older value than its snapshot row.
 * Arus sinks upsert by key and are at-least-once already (validate warns {@code at_least_once}), so both are
 * harmless there.
 */
final class ReplayingDialect extends PostgresDialect {
    private static final long serialVersionUID = 1L;

    ReplayingDialect(PostgresSourceConfig config) { super(config); }

    @Override
    public JdbcSourceFetchTaskContext createFetchTaskContext(JdbcSourceConfig config) {
        return new PostgresSourceFetchTaskContext(config, this) {
            @Override
            public Offset getStreamOffset(SourceRecord record) {
                return PostgresOffset.NO_STOPPING_OFFSET;
            }
        };
    }
}
