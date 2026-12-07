package arus.spike.protect;

import com.google.crypto.tink.Aead;
import com.google.crypto.tink.DeterministicAead;
import com.google.crypto.tink.InsecureSecretKeyAccess;
import com.google.crypto.tink.KeysetHandle;
import com.google.crypto.tink.Mac;
import com.google.crypto.tink.RegistryConfiguration;
import com.google.crypto.tink.TinkProtoKeysetFormat;
import com.google.crypto.tink.aead.AeadConfig;
import com.google.crypto.tink.daead.DeterministicAeadConfig;
import com.google.crypto.tink.mac.MacConfig;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;

/**
 * Field protection at the source boundary (spec §5.10), with Google Tink keysets:
 *   randomized    AES256_GCM          (Aead)              nonce per call: same value, different ciphertext
 *   deterministic AES256_SIV          (DeterministicAead) same value, same ciphertext; still decryptable
 *   hmac          HMAC_SHA256 256-bit (Mac)               same value, same token; NOT decryptable
 *
 * Every ciphertext starts with Tink's 5-byte prefix (version byte + 4-byte key id), which is the
 * key_id the spec asks for: after a rotation the keyset still decrypts older ciphertext.
 * The field name is the associated data, so a ciphertext copied into another field fails to decrypt.
 *
 * Keysets travel to the operator as serialized bytes (spike only: a real runtime fetches them from
 * the secret store by reference in open(), and never ships key material in the job graph).
 */
public final class Protector implements Serializable {
    private final byte[] randomizedKeyset, deterministicKeyset, macKeyset;
    private transient Aead aead;
    private transient DeterministicAead daead;
    private transient Mac mac;

    static {
        try {
            AeadConfig.register();
            DeterministicAeadConfig.register();
            MacConfig.register();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Forces the static Tink registration above (needed before generating keys). */
    public static void init() {}

    public Protector(KeysetHandle randomized, KeysetHandle deterministic, KeysetHandle hmac) {
        this.randomizedKeyset = bytes(randomized);
        this.deterministicKeyset = bytes(deterministic);
        this.macKeyset = bytes(hmac);
    }

    static byte[] bytes(KeysetHandle h) {
        try {
            return h == null ? null : TinkProtoKeysetFormat.serializeKeyset(h, InsecureSecretKeyAccess.get());
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    static KeysetHandle parse(byte[] b) throws GeneralSecurityException {
        return TinkProtoKeysetFormat.parseKeyset(b, InsecureSecretKeyAccess.get());
    }

    public Protector open() {
        try {
            if (randomizedKeyset != null)
                aead = parse(randomizedKeyset).getPrimitive(RegistryConfiguration.get(), Aead.class);
            if (deterministicKeyset != null)
                daead = parse(deterministicKeyset).getPrimitive(RegistryConfiguration.get(), DeterministicAead.class);
            if (macKeyset != null)
                mac = parse(macKeyset).getPrimitive(RegistryConfiguration.get(), Mac.class);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
        return this;
    }

    private static byte[] ad(String field) { return field.getBytes(StandardCharsets.UTF_8); }

    public byte[] randomized(String field, String v) throws GeneralSecurityException {
        return v == null ? null : aead.encrypt(v.getBytes(StandardCharsets.UTF_8), ad(field));
    }

    public byte[] deterministic(String field, String v) throws GeneralSecurityException {
        return v == null ? null : daead.encryptDeterministically(v.getBytes(StandardCharsets.UTF_8), ad(field));
    }

    public byte[] hmac(String field, String v) throws GeneralSecurityException {
        return v == null ? null : mac.computeMac(ad(field + "\0" + v));
    }

    public String decryptRandomized(String field, byte[] c) throws GeneralSecurityException {
        return c == null ? null : new String(aead.decrypt(c, ad(field)), StandardCharsets.UTF_8);
    }

    public String decryptDeterministic(String field, byte[] c) throws GeneralSecurityException {
        return c == null ? null : new String(daead.decryptDeterministically(c, ad(field)), StandardCharsets.UTF_8);
    }
}
