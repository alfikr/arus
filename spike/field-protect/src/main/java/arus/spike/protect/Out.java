package arus.spike.protect;

/** Record after the source boundary: protected fields are bytes (ciphertext, or plaintext in mode none). */
public class Out {
    public String key;        // subject_key: NIK (none) or Base64 of its deterministic token
    public byte[] card, email;
    public String cardBin;    // derive: substring of the plaintext card, computed before encryption
    public double amount;

    public Out() {}

    public String getKey() { return key; }
}
