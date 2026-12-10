package dev.arus.spi;

/**
 * What the compiler hands a plugin when it builds the job (spec §5.7): config with secrets resolved (use
 * {@link Config#reference} for anything that goes into the job graph), the node id (the plugin must not set operator
 * UIDs itself; internal operators derive theirs from this one), and parallelism.
 *
 * {@code schema} is the schema the plugin works with: for sources the output schema as the plugin reads it (before
 * protection), for sinks the input schema as written (after {@code decrypt}). {@code wireSchema} is the schema of
 * the records that actually flow: for sinks the records still hold ciphertext in the fields of {@code decrypt}, and
 * {@link #decryptor()} turns one into the other. A sink that keeps records in state serializes them with
 * {@code wireSchema}.
 *
 * {@code schemaChange} tells a source how to react to a schema change of a table it reads (spec §5.8).
 */
public record ConnectorContext(String nodeId, Config config, int parallelism, Schema schema, Schema wireSchema,
                               RecordDecryptor decryptor, SchemaChange schemaChange) {

    public ConnectorContext(String nodeId, Config config, int parallelism, Schema schema) {
        this(nodeId, config, parallelism, schema, schema, RecordDecryptor.NONE, SchemaChange.FAIL);
    }

    public ConnectorContext(String nodeId, Config config, int parallelism, Schema schema, SchemaChange schemaChange) {
        this(nodeId, config, parallelism, schema, schema, RecordDecryptor.NONE, schemaChange);
    }

    /** UID for an operator a plugin adds internally: {@code <node_id>/<suffix>}. */
    public String uid(String suffix) { return nodeId + "/" + suffix; }
}
