package dev.arus.spi;

import java.util.List;
import org.apache.flink.runtime.execution.SuppressRestartsException;

/**
 * Thrown by a connector when the pipeline must stop instead of being restarted by Flink: restarting the same job
 * would hit the same condition again, or continue with a gap in the data. The engine reports {@link #status()}
 * as the pipeline status (spec §5.6, §5.8).
 *
 * The message names tables and columns only, never values.
 */
public class PipelineStop extends SuppressRestartsException {
    private static final long serialVersionUID = 1L;

    public enum Status {
        /** The source schema changed in a way the pipeline does not follow; a new pipeline version is needed. */
        SCHEMA_CHANGED,
        /** New nullable columns under {@code schema_change: evolve}; see {@link #added()}. */
        SCHEMA_EVOLVED,
        /** The source cannot continue without a gap, e.g. a replication slot that was invalidated. */
        SOURCE_LOST,
        /** A source table was truncated and the sink does not follow truncates ({@code on_truncate: fail}). */
        TRUNCATED,
        /**
         * The target refuses a change for what it holds, e.g. a constraint or a column too narrow, also after the sink
         * tried again. The changes stay in the last checkpoint: once the target or the pipeline is fixed, a restore
         * writes them again.
         */
        REJECTED
    }

    private final Status status;
    private final String table;
    private final String detail;
    private final List<Schema.Field> added;

    public PipelineStop(Status status, String table, String detail, List<Schema.Field> added) {
        super(new IllegalStateException(status + (table == null ? "" : " " + table) + ": " + detail));
        this.status = status;
        this.table = table;
        this.detail = detail;
        this.added = List.copyOf(added);
    }

    public PipelineStop(Status status, String table, String detail) { this(status, table, detail, List.of()); }

    public Status status() { return status; }

    /** Source table, or null when the stop is not about one table. */
    public String table() { return table; }

    public String detail() { return detail; }

    /** Columns added at the source, as the source reads them; set for {@link Status#SCHEMA_EVOLVED}. */
    public List<Schema.Field> added() { return added; }

    @Override public String getMessage() { return status + (table == null ? "" : " " + table) + ": " + detail; }
}
