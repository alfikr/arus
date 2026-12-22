package dev.arus.spi;

import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;

/** A sink connector: a Sink V2 of {@link ArusRecord} (spec §5.7). */
public interface SinkPlugin extends ConnectorPlugin {
    /** Whether the sink can take records of this schema without losing information (spec §5.8). */
    List<Problem> acceptsSchema(Config config, Schema schema);

    /**
     * {@link #acceptsSchema(Config, Schema)} knowing the sink's parallelism: changes of rows that go to different
     * subtasks reach the target in different transactions, which some targets cannot take (constraints across rows).
     * Defaults to the call without it, so existing plugins keep working.
     */
    default List<Problem> acceptsSchema(Config config, Schema schema, int parallelism) {
        return acceptsSchema(config, schema);
    }

    Sink<ArusRecord> createSink(ConnectorContext ctx);

    /**
     * {@code schema_change: evolve} (spec §5.8): adds {@code columns} of {@code table}, a table of the sink's input
     * schema, to the target as nullable columns. Columns that already exist with a type the values fit are left
     * alone, so a repeated call does nothing. Only for sinks with capability {@code schema_evolution: add_column}.
     *
     * @return the columns actually added
     */
    default List<String> addColumns(Config config, Schema.Table table, List<String> columns) {
        throw new UnsupportedOperationException(id() + " cannot add columns");
    }
}
