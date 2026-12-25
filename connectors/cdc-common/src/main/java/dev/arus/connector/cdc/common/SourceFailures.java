package dev.arus.connector.cdc.common;

import dev.arus.spi.PipelineStop;
import java.io.Serializable;

/**
 * What a source failure means for the pipeline: a {@link PipelineStop} for a failure that a restart would only repeat,
 * so Flink stops the job instead of restarting it until its attempts run out. Null for any other failure, which the
 * reader rethrows unchanged. The function goes to the task with the source, so it must be serializable.
 */
@FunctionalInterface
public interface SourceFailures extends Serializable {
    SourceFailures NONE = failure -> null;

    /** @return the stop for {@code failure}, or null to rethrow it */
    PipelineStop stop(Throwable failure);

    /** {@code t} and its causes, until a cause repeats. */
    static Iterable<Throwable> chain(Throwable t) {
        java.util.List<Throwable> out = new java.util.ArrayList<>();
        java.util.Set<Throwable> seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        for (Throwable c = t; c != null && seen.add(c); c = c.getCause()) out.add(c);
        return out;
    }
}
