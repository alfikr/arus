package dev.arus.spi;

import java.util.Map;

/**
 * A periodic check that runs outside the Flink job (spec §5.7 "Monitor"), because the failures it watches for,
 * such as a replication slot holding WAL, matter most while the job is down. The control plane (for now the CLI)
 * runs {@link #check()} on a schedule and turns results into events {@link #event()} and the pipeline status.
 */
public interface Monitor extends AutoCloseable {
    enum Level {
        OK,
        WARN,
        CRITICAL,
        /** The source cannot continue without a gap: the pipeline stops with {@link PipelineStop.Status#SOURCE_LOST}. */
        LOST,
        /** What the monitor watches does not exist yet, e.g. a slot that the first start creates. */
        ABSENT
    }

    /** {@code detail} and {@code metrics} must not hold secrets or row values. */
    record Result(Level level, String detail, Map<String, Number> metrics) {}

    /** Name as listed in the descriptor's {@code monitors}, e.g. {@code slot_lag}. */
    String name();

    /** Event type for results above {@link Level#OK}, e.g. {@code arus.source.slot_lagging}. */
    default String event() { return "arus.source." + name(); }

    Result check() throws Exception;

    @Override default void close() throws Exception {}
}
