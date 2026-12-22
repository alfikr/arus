package dev.arus.runtime.protect;

import dev.arus.spi.LogicalType;
import dev.arus.spi.Protection;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;

/**
 * Encryption, decryption and tokens of single field values. The field name (column name, not qualified by table,
 * so the same column in two tables can be compared and joined) is the associated data: a ciphertext moved to
 * another field fails to decrypt. Errors never carry the value.
 */
public final class FieldCrypto {
    private final Keyring keys;

    public FieldCrypto(Keyring keys) { this.keys = keys; }

    public byte[] protect(Protection.Mode mode, String field, LogicalType type, Object value) {
        if (value == null) return null;
        byte[] plain = PlainCodec.encode(type, value);
        byte[] ad = ad(field);
        try {
            return switch (mode) {
                case RANDOMIZED -> keys.randomized.encrypt(plain, ad);
                case DETERMINISTIC -> keys.deterministic.encryptDeterministically(plain, ad);
                case TOKEN -> keys.token.computeMac(concat(ad, plain));
                case REDACT, SCRAMBLE -> throw new IllegalArgumentException(mode + " is not encryption");
            };
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("protecting field " + field + " failed: " + e.getClass().getSimpleName());
        }
    }

    public Object decrypt(Protection.Mode mode, String field, LogicalType type, byte[] cipher) {
        if (cipher == null) return null;
        try {
            byte[] plain = switch (mode) {
                case RANDOMIZED -> keys.randomized.decrypt(cipher, ad(field));
                case DETERMINISTIC -> keys.deterministic.decryptDeterministically(cipher, ad(field));
                default -> throw new IllegalArgumentException(mode + " cannot be decrypted");
            };
            return PlainCodec.decode(type, plain);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("decrypting field " + field + " failed (wrong key, or a ciphertext of "
                    + "another field): " + e.getClass().getSimpleName());
        }
    }

    /** Keyed hash for record ids of tables without a primary key, so the id leaks nothing about protected values. */
    byte[] recordHash(byte[] rowBytes) {
        try {
            return keys.token.computeMac(concat(ad("\u0000record_id"), rowBytes));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("record id hash failed: " + e.getClass().getSimpleName());
        }
    }

    /**
     * Block {@code counter} of the keyed stream that scrambles one value of one field: HMAC with the token key over
     * field, plaintext and counter, without Tink's key prefix (which is the same for every value).
     */
    byte[] scrambleBlock(String field, LogicalType type, Object value, int counter) {
        byte[] plain = PlainCodec.encode(type, value);
        byte[] c = {(byte) (counter >>> 24), (byte) (counter >>> 16), (byte) (counter >>> 8), (byte) counter};
        try {
            byte[] mac = keys.token.computeMac(concat(ad("\u0000scramble:" + field), concat(c, plain)));
            return java.util.Arrays.copyOfRange(mac, mac.length - 32, mac.length);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("scrambling field " + field + " failed: " + e.getClass().getSimpleName());
        }
    }

    private static byte[] ad(String field) { return field.getBytes(StandardCharsets.UTF_8); }

    /** Length-prefixed so that ("ab", "c") and ("a", "bc") differ. */
    private static byte[] concat(byte[] a, byte[] b) {
        byte[] r = new byte[4 + a.length + b.length];
        r[0] = (byte) (a.length >>> 24);
        r[1] = (byte) (a.length >>> 16);
        r[2] = (byte) (a.length >>> 8);
        r[3] = (byte) a.length;
        System.arraycopy(a, 0, r, 4, a.length);
        System.arraycopy(b, 0, r, 4 + a.length, b.length);
        return r;
    }
}
