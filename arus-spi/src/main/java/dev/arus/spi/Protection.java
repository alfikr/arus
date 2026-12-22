package dev.arus.spi;

import java.io.Serializable;
import java.util.Objects;

/**
 * Marks a field of a port schema as protected (spec §5.10). For the encryption modes the field's type in the
 * schema is {@code BYTES} (ciphertext or token) and {@code plainType} is the type before protection; for
 * {@code REDACT} and {@code SCRAMBLE} the field keeps its type. {@code drop} has no marker: the field is not in the schema at all.
 */
public record Protection(Mode mode, LogicalType plainType) implements Serializable {
    public enum Mode {
        /** AEAD with a 192-bit nonce: equal values give different ciphertext. */
        RANDOMIZED,
        /** AES-SIV: equal values give equal ciphertext; decryptable. */
        DETERMINISTIC,
        /** HMAC-SHA256: equal values give equal tokens; never decryptable. */
        TOKEN,
        /** Free text with PII patterns replaced; readable, best effort. */
        REDACT,
        /** A keyed fake value of the same type and shape; readable, not reversible, not one-to-one. */
        SCRAMBLE;

        /** The value on the wire is ciphertext or a token ({@code BYTES}); otherwise it keeps its type and is readable. */
        public boolean encrypted() { return this != REDACT && this != SCRAMBLE; }

        /** Equal plaintext gives equal protected value, so equality, keys and joins still work. */
        public boolean preservesEquality() { return this == DETERMINISTIC || this == TOKEN; }

        public boolean decryptable() { return this == RANDOMIZED || this == DETERMINISTIC; }
    }

    public Protection {
        Objects.requireNonNull(mode);
        Objects.requireNonNull(plainType);
    }
}
