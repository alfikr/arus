package dev.arus.runtime.protect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.crypto.tink.Aead;
import com.google.crypto.tink.DeterministicAead;
import com.google.crypto.tink.InsecureSecretKeyAccess;
import com.google.crypto.tink.KeyTemplates;
import com.google.crypto.tink.KeysetHandle;
import com.google.crypto.tink.Mac;
import com.google.crypto.tink.RegistryConfiguration;
import com.google.crypto.tink.TinkJsonProtoKeysetFormat;
import com.google.crypto.tink.aead.AeadConfig;
import com.google.crypto.tink.daead.DeterministicAeadConfig;
import com.google.crypto.tink.mac.MacConfig;
import java.io.IOException;
import java.security.GeneralSecurityException;

/**
 * The keys of one source (spec §5.10 "Kunci"): three separate Tink keysets for {@code randomized}
 * (XChaCha20-Poly1305), {@code deterministic} (AES-256-SIV) and {@code token} (HMAC-SHA256). Every ciphertext and
 * token starts with the 5-byte Tink prefix that names its key, so a rotated keyset still decrypts old data.
 *
 * The secret holds JSON: {@code {"version": 1, "randomized": <keyset>, "deterministic": <keyset>, "token": <keyset>}}
 * where each keyset is Tink's JSON keyset format. {@code arus keygen} writes a new one.
 */
public final class Keyring {
    private static final ObjectMapper JSON = new ObjectMapper();

    static {
        try {
            AeadConfig.register();
            DeterministicAeadConfig.register();
            MacConfig.register();
        } catch (GeneralSecurityException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    final Aead randomized;
    final DeterministicAead deterministic;
    final Mac token;

    private Keyring(Aead randomized, DeterministicAead deterministic, Mac token) {
        this.randomized = randomized;
        this.deterministic = deterministic;
        this.token = token;
    }

    /** Parses the secret's content. Error messages never contain key material. */
    public static Keyring parse(String json) {
        JsonNode root;
        try {
            root = JSON.readTree(json);
        } catch (IOException e) {
            throw new IllegalArgumentException("the protect key is not valid JSON");
        }
        if (root == null || !root.isObject() || root.path("version").asInt() != 1)
            throw new IllegalArgumentException("the protect key must be a JSON object with \"version\": 1");
        try {
            return new Keyring(
                    handle(root, "randomized").getPrimitive(RegistryConfiguration.get(), Aead.class),
                    handle(root, "deterministic").getPrimitive(RegistryConfiguration.get(), DeterministicAead.class),
                    handle(root, "token").getPrimitive(RegistryConfiguration.get(), Mac.class));
        } catch (GeneralSecurityException e) {
            throw new IllegalArgumentException("the protect key holds a keyset of the wrong type: " + e.getClass().getSimpleName());
        }
    }

    private static KeysetHandle handle(JsonNode root, String name) {
        JsonNode k = root.get(name);
        if (k == null) throw new IllegalArgumentException("the protect key has no \"" + name + "\" keyset");
        try {
            return TinkJsonProtoKeysetFormat.parseKeyset(k.toString(), InsecureSecretKeyAccess.get());
        } catch (GeneralSecurityException e) {
            throw new IllegalArgumentException("the \"" + name + "\" keyset of the protect key cannot be read");
        }
    }

    /** A fresh key secret for {@code arus keygen}. */
    public static String generate() throws GeneralSecurityException {
        ObjectNode root = JSON.createObjectNode();
        root.put("version", 1);
        root.set("randomized", keyset("XCHACHA20_POLY1305"));
        root.set("deterministic", keyset("AES256_SIV"));
        root.set("token", keyset("HMAC_SHA256_256BITTAG"));
        try {
            return JSON.writerWithDefaultPrettyPrinter().writeValueAsString(root);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static JsonNode keyset(String template) throws GeneralSecurityException {
        KeysetHandle h = KeysetHandle.generateNew(KeyTemplates.get(template));
        try {
            return JSON.readTree(TinkJsonProtoKeysetFormat.serializeKeyset(h, InsecureSecretKeyAccess.get()));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
