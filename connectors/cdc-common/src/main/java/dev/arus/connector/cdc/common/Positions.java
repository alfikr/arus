package dev.arus.connector.cdc.common;

import java.io.Serializable;
import org.apache.kafka.connect.data.Struct;

/**
 * Where a change event lies in the source's change log, read from its Debezium {@code source} block. Positions are
 * strings of fixed width per source, so that they order as the positions do; {@link RecordConverter} compares them
 * with the position when the job was built, and the sink keeps the last change per row by them.
 */
public interface Positions extends Serializable {
    /** Null when the event carries no position. */
    String of(Struct source);
}
