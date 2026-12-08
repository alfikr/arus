package dev.arus.spi;

/**
 * What the compiler hands a plugin when it builds the job (spec §5.7): config with secrets resolved, the
 * node id (the plugin must not set operator UIDs itself; internal operators derive theirs from this one),
 * and parallelism. For sinks, {@code schema} is the schema of the input port; for sources, the output schema.
 */
public record ConnectorContext(String nodeId, Config config, int parallelism, Schema schema) {
    /** UID for an operator a plugin adds internally: {@code <node_id>/<suffix>}. */
    public String uid(String suffix) { return nodeId + "/" + suffix; }
}
