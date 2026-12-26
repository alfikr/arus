package dev.arus.connector.cdc.postgres;

import dev.arus.connector.cdc.common.SourceFailures;
import dev.arus.spi.PipelineStop;
import java.sql.SQLException;

/**
 * A slot whose changes cannot be decoded because the publication did not exist at a change's position ("publication
 * \"x\" does not exist", SQLState 42704, in pgoutput's change callback): the slot was made before the publication, or
 * the publication was dropped and created again while changes came. pgoutput looks the publication up as of each
 * change, so every restart fails at the same change: the pipeline stops with SOURCE_LOST instead of restarting until
 * its attempts run out (roadmap M1.5 finding 24). Probe reports the same before a start ({@code slot_decoding}).
 */
record PublicationFailures(String slot, String publication) implements SourceFailures {
    @Override
    public PipelineStop stop(Throwable failure) {
        for (Throwable t : SourceFailures.chain(failure)) {
            if (!missingPublication(t)) continue;
            return new PipelineStop(PipelineStop.Status.SOURCE_LOST, null, "slot " + slot + " cannot decode its changes: "
                    + "publication " + publication + " did not exist at a change's position (the slot was created before "
                    + "it, or it was dropped and created again); every restart fails the same way. Drop the slot "
                    + "(SELECT pg_drop_replication_slot('" + slot + "')) and start without --restore for a new snapshot");
        }
        return null;
    }

    /**
     * The server's error: SQLState 42704 (undefined object) naming the publication. The message is not read for its
     * words, which follow the server's {@code lc_messages}; the publication's name is never translated. A wrapper
     * that kept only the message counts too, in English only.
     */
    boolean missingPublication(Throwable t) {
        String m = t.getMessage();
        if (m == null || !m.contains(publication)) return false;
        if (t instanceof SQLException s) return "42704".equals(s.getSQLState());
        return m.contains("publication \"" + publication + "\"") && m.contains("does not exist");
    }
}
