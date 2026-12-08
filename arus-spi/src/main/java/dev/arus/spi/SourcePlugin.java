package dev.arus.spi;

import org.apache.flink.api.connector.source.Source;

/** A source connector: a FLIP-27 {@link Source} of {@link ArusRecord} (spec §5.7). */
public interface SourcePlugin extends ConnectorPlugin {
    /** Schema of the output port, used by the compiler to check the DAG. May connect to read a catalog. */
    Schema outputSchema(Config config);

    Source<ArusRecord, ?, ?> createSource(ConnectorContext ctx);
}
