package dev.arus.spi;

import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;

/** A sink connector: a Sink V2 of {@link ArusRecord} (spec §5.7). */
public interface SinkPlugin extends ConnectorPlugin {
    /** Whether the sink can take records of this schema without losing information (spec §5.8). */
    List<Problem> acceptsSchema(Config config, Schema schema);

    Sink<ArusRecord> createSink(ConnectorContext ctx);
}
