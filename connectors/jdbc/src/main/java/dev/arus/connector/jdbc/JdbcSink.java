package dev.arus.connector.jdbc;

import dev.arus.spi.ArusRecord;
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

/**
 * Sink V2 for {@link JdbcSinkPlugin}: {@link JdbcWriter} collects per checkpoint, {@link JdbcCommitter} writes
 * after the checkpoint completes.
 */
final class JdbcSink implements Sink<ArusRecord>, SupportsCommitter<Changes> {
    private static final long serialVersionUID = 1L;

    // TODO(M1.2): resolve the password in the committer from a secret reference instead of carrying it in the job graph.
    private final Map<String, Object> connection;
    private final List<TablePlan> plans;
    private final int batchSize;
    private final Schema schema;

    JdbcSink(Map<String, Object> connection, List<TablePlan> plans, int batchSize, Schema schema) {
        this.connection = connection;
        this.plans = plans;
        this.batchSize = batchSize;
        this.schema = schema;
    }

    @Override
    public SinkWriter<ArusRecord> createWriter(WriterInitContext context) { return new JdbcWriter(plans); }

    @Override
    @SuppressWarnings("deprecation")
    public SinkWriter<ArusRecord> createWriter(InitContext context) { return new JdbcWriter(plans); }

    @Override
    public Committer<Changes> createCommitter(CommitterInitContext context) {
        return new JdbcCommitter(connection, plans, batchSize, context.metricGroup());
    }

    @Override
    public SimpleVersionedSerializer<Changes> getCommittableSerializer() { return new Changes.Serializer(schema); }
}
