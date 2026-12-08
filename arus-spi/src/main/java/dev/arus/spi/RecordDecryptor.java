package dev.arus.spi;

import java.io.Serializable;

/**
 * Decrypts the fields a sink lists in {@code decrypt} (spec §5.10 "Dekripsi"). The engine hands one to the sink in
 * {@link ConnectorContext#decryptor()}; the sink calls it as late as it can, right before writing, so plaintext
 * never sits in its state or checkpoint. The key is resolved in {@link #open()} on the task, not in the job graph.
 *
 * Records passed in follow {@link ConnectorContext#wireSchema()}; records returned follow
 * {@link ConnectorContext#schema()}.
 */
public interface RecordDecryptor extends Serializable {
    void open() throws Exception;

    ArusRecord decrypt(ArusRecord r);

    /** For sinks without {@code decrypt}: records pass unchanged. */
    RecordDecryptor NONE = new RecordDecryptor() {
        @Override public void open() {}
        @Override public ArusRecord decrypt(ArusRecord r) { return r; }
    };
}
