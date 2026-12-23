package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
import dev.arus.spi.RecordDecryptor;
import dev.arus.spi.Schema;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.SupportsCommitter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;

/**
 * Sink V2 for {@link JdbcSinkPlugin}: {@link JdbcWriter} collects per checkpoint, {@link JdbcCommitter} writes
 * after the checkpoint completes.
 */
final class JdbcSink implements Sink<ArusRecord>, SupportsCommitter<Changes> {
    private static final long serialVersionUID = 1L;

    /** url, username, password as written: secret references, resolved by the committer on the task. */
    private final Map<String, Object> connection;
    private final List<TablePlan> plans;
    private final int batchSize;
    private final Schema wireSchema;
    private final RecordDecryptor decryptor;
    /** {@code write_mode: ordered}; null under {@code upsert}. */
    private final CommitMarks marks;
    /** Run once per connection, e.g. to turn foreign key checks off; null for none. */
    private final String sessionSetup;
    private final String onTruncate;
    /** {@code max_buffered_rows}; 0 and a null spill: no bound. */
    private final int maxBuffered;
    private final Spill spill;

    JdbcSink(Map<String, Object> connection, List<TablePlan> plans, int batchSize, Schema wireSchema, RecordDecryptor decryptor,
             CommitMarks marks, String sessionSetup, String onTruncate) {
        this(connection, plans, batchSize, wireSchema, decryptor, marks, sessionSetup, onTruncate, 0, null);
    }

    JdbcSink(Map<String, Object> connection, List<TablePlan> plans, int batchSize, Schema wireSchema, RecordDecryptor decryptor,
             CommitMarks marks, String sessionSetup, String onTruncate, int maxBuffered, Spill spill) {
        this.maxBuffered = maxBuffered;
        this.spill = spill;
        this.onTruncate = onTruncate;
        this.marks = marks;
        this.sessionSetup = sessionSetup;
        this.connection = connection;
        this.plans = plans;
        this.batchSize = batchSize;
        this.wireSchema = wireSchema;
        this.decryptor = decryptor;
    }

    @Override
    public SinkWriter<ArusRecord> createWriter(WriterInitContext context) {
        // what the job left in DriverManager would keep its classloader after the job (roadmap M1.5 finding 20)
        context.getUserCodeClassLoader().registerReleaseHookIfAbsent("arus.jdbc.release", Drivers::deregisterAll);
        return writer(context.metricGroup());
    }

    @Override
    @SuppressWarnings("deprecation")
    public SinkWriter<ArusRecord> createWriter(InitContext context) { return writer(context.metricGroup()); }

    private JdbcWriter writer(MetricGroup metrics) {
        SpillWriter spiller = spill == null || maxBuffered == 0 ? null
                : new SpillWriter.Jdbc(connection, spill, batchSize, new Changes.Serializer(wireSchema));
        JdbcWriter w = new JdbcWriter(plans, marks != null, onTruncate, maxBuffered, spiller,
                metrics.counter("arus_sink_spilled_rows_total"));
        metrics.gauge("arus_sink_buffered_rows", (Gauge<Integer>) w::buffered);
        return w;
    }

    @Override
    public Committer<Changes> createCommitter(CommitterInitContext context) {
        return new JdbcCommitter(connection, plans, batchSize, decryptor, marks, sessionSetup, context.metricGroup(), spill,
                new Changes.Serializer(wireSchema));
    }

    @Override
    public SimpleVersionedSerializer<Changes> getCommittableSerializer() { return new Changes.Serializer(wireSchema); }
}
