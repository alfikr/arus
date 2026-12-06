package arus.spike;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.cdc.connectors.base.config.SourceConfig;
import org.apache.flink.cdc.connectors.base.source.IncrementalSource;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceRecords;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitState;
import org.apache.flink.cdc.connectors.base.source.metrics.SourceReaderMetrics;
import org.apache.flink.cdc.connectors.base.source.reader.IncrementalSourceRecordEmitter;
import org.apache.flink.cdc.connectors.base.utils.SourceRecordUtils;
import org.apache.flink.cdc.connectors.postgres.source.PostgresDialect;
import org.apache.flink.cdc.connectors.postgres.source.PostgresSourceBuilder.PostgresIncrementalSource;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfig;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfigFactory;
import org.apache.flink.cdc.connectors.postgres.source.offset.PostgresOffsetFactory;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * What the Arus cdc-postgres plugin would add on top of Flink CDC: the capability
 * {@code snapshot.end_marker} (spec §5.7, appendix D.10).
 *
 * Flink CDC reads Debezium heartbeats (heartbeatInterval) but drops them in
 * IncrementalSourceRecordEmitter. A heartbeat seen while the reader is on the stream split means
 * every snapshot split is finished, whether or not the table has new rows. This source forwards
 * such heartbeats downstream as a control record, so the decoder can send snapshot_end even on an
 * idle table. After a restore the marker is derived again from the next heartbeat, so nothing
 * about it needs to be checkpointed.
 *
 * Debezium dispatches a heartbeat only once the offset has a completely processed position, i.e.
 * after at least one WAL message since streaming started (PostgresStreamingChangeEventSource,
 * hasCompletelyProcessedPosition). On an idle table that never happens. So the reader also makes
 * a small WAL write every heartbeat interval; that gives Debezium a processed position and keeps
 * heartbeats flowing (and keeps the slot advancing on an idle database). Two variants:
 *   table   : upsert into public.arus_heartbeat, a table in the publication but not captured;
 *             Debezium filters its changes before they reach Flink CDC.
 *   message : pg_logical_emit_message (WAL only, no table). Breaks the snapshot: a message inside
 *             a chunk's backfill window has no table, and Flink CDC 3.4 fails with an NPE in
 *             ChunkUtils.getSplitColumn (isChangeRecordInChunkRange).
 *
 * Spike shortcut: the control record is a JSON string, so T must be String.
 */
public class ArusPostgresSource extends PostgresIncrementalSource<String> {
    public static final String CONTROL_PREFIX = "{\"arus_control\":";

    private final long walPingMs;
    private final String walPingSql;

    public ArusPostgresSource(PostgresIncrementalSource<String> built, long walPingMs, String walPing) {
        super((PostgresSourceConfigFactory) field(built, "configFactory"),
                deserializer(built),
                (PostgresOffsetFactory) field(built, "offsetFactory"),
                (PostgresDialect) field(built, "dataSourceDialect"));
        this.walPingMs = walPingMs;
        this.walPingSql = switch (walPing) {
            case "table" -> "INSERT INTO public.arus_heartbeat (id, at) VALUES (1, now())"
                    + " ON CONFLICT (id) DO UPDATE SET at = excluded.at";
            case "message" -> "SELECT pg_logical_emit_message(false, 'arus.heartbeat', '')";
            case "none" -> null;
            default -> throw new IllegalArgumentException("--cdc-wal-ping table|message|none");
        };
    }

    /** One daemon thread per reader: pg_logical_emit_message every walPingMs. */
    private void startWalPing(SourceConfig cfg) {
        if (walPingMs <= 0 || walPingSql == null) return;
        PostgresSourceConfig pg = (PostgresSourceConfig) cfg;
        String url = "jdbc:postgresql://" + pg.getHostname() + ":" + pg.getPort() + "/" + pg.getDatabaseList().get(0);
        ScheduledExecutorService ex = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "arus-wal-ping");
            t.setDaemon(true);
            return t;
        });
        long[] pings = {0};
        ex.scheduleWithFixedDelay(() -> {
            try (Connection c = DriverManager.getConnection(url, pg.getUsername(), pg.getPassword());
                 Statement st = c.createStatement()) {
                st.execute(walPingSql);
                if (pings[0]++ == 0) System.out.println("[cdc] wal ping started every " + walPingMs + " ms: " + walPingSql);
            } catch (Exception e) {
                System.out.println("[cdc] wal ping failed: " + e.getMessage());
            }
        }, walPingMs, walPingMs, TimeUnit.MILLISECONDS);
    }

    @Override
    protected RecordEmitter<SourceRecords, String, SourceSplitState> createRecordEmitter(
            SourceConfig sourceConfig, SourceReaderMetrics metrics) {
        startWalPing(sourceConfig);
        return new IncrementalSourceRecordEmitter<>(deserializationSchema, metrics,
                sourceConfig.isIncludeSchemaChanges(), offsetFactory) {
            @Override
            protected void processElement(SourceRecord e, SourceOutput<String> out, SourceSplitState split)
                    throws Exception {
                if (SourceRecordUtils.isHeartbeatEvent(e) && split.isStreamSplitState()) {
                    out.collect(CONTROL_PREFIX + "\"heartbeat\",\"at\":" + System.currentTimeMillis() + "}");
                }
                super.processElement(e, out, split);
            }
        };
    }

    @SuppressWarnings("unchecked")
    private static DebeziumDeserializationSchema<String> deserializer(Object built) {
        return (DebeziumDeserializationSchema<String>) field(built, "deserializationSchema");
    }

    private static Object field(Object o, String name) {
        try {
            Field f = IncrementalSource.class.getDeclaredField(name);
            f.setAccessible(true);
            return f.get(o);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException("Flink CDC internals changed: " + name, ex);
        }
    }
}
