package dev.arus.spi;

/**
 * How a pipeline reacts when a source table's schema changes (spec §5.8 "Perubahan schema di sumber"). The sink's
 * {@code schema_change} sets it; the compiler hands it to the source, which is where a change shows.
 */
public enum SchemaChange {
    /** Stop with {@link PipelineStop.Status#SCHEMA_CHANGED}. */
    FAIL,
    /**
     * A new nullable column stops the job with {@link PipelineStop.Status#SCHEMA_EVOLVED}; the engine adds it to the
     * target and continues from the last checkpoint with the new schema. Anything else is handled as {@link #FAIL}.
     */
    EVOLVE,
    /** New columns are dropped and counted ({@code schema_dropped_columns_total}); anything else as {@link #FAIL}. */
    IGNORE;

    public static SchemaChange of(String s) {
        return switch (s) {
            case "fail" -> FAIL;
            case "evolve" -> EVOLVE;
            case "ignore" -> IGNORE;
            default -> throw new IllegalArgumentException("schema_change must be fail, evolve or ignore, got " + s);
        };
    }
}
