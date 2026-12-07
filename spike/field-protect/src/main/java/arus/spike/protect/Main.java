package arus.spike.protect;

import com.google.crypto.tink.KeysetHandle;
import com.google.crypto.tink.aead.PredefinedAeadParameters;
import com.google.crypto.tink.daead.PredefinedDeterministicAeadParameters;
import com.google.crypto.tink.mac.PredefinedMacParameters;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Spike: cost and behaviour of field protection (spec §5.10).
 *   java -jar target/field-protect-spike.jar [bench] [rotation] [job]   (default: all three)
 */
public final class Main {
    static KeysetHandle gcm, siv, hmac;

    public static void main(String[] args) throws Exception {
        Set<String> what = new HashSet<>(List.of(args.length == 0 ? new String[] {"bench", "rotation", "job"} : args));
        Protector.init();
        gcm = KeysetHandle.generateNew(PredefinedAeadParameters.AES256_GCM);
        siv = KeysetHandle.generateNew(PredefinedDeterministicAeadParameters.AES256_SIV);
        hmac = KeysetHandle.generateNew(PredefinedMacParameters.HMAC_SHA256_256BITTAG);
        if (what.contains("bench")) bench();
        if (what.contains("rotation")) rotation();
        if (what.contains("job")) ProtectJob.runAll(new Protector(gcm, siv, hmac), Path.of("out"));
    }

    // ------------------------------------------------------------------ microbenchmark

    interface Op { Object run(int i) throws Exception; }

    static double nsPerOp(Op op, int n) throws Exception {
        Object sink = null;
        for (int i = 0; i < n / 3; i++) sink = op.run(i);          // warm-up (JIT)
        long t0 = System.nanoTime();
        for (int i = 0; i < n; i++) sink = op.run(i);
        long ns = System.nanoTime() - t0;
        if (sink == null) System.out.print("");
        return (double) ns / n;
    }

    static void bench() throws Exception {
        Protector p = new Protector(gcm, siv, hmac).open();
        String text = "Keluhan pelanggan: transaksi di merchant tidak dikenal, mohon diblokir. ".repeat(4).substring(0, 256);
        String[][] values = {{"nik", "3201123456789012"}, {"card_number", "4111111111111111"},
                {"email", "budi.santoso@mail.example"}, {"note (256 B)", text}};
        int n = 1_000_000;
        System.out.println("== per-field cost, one thread, " + String.format("%,d", n) + " ops each (ns/op; bytes)");
        System.out.printf("  %-14s %6s | %9s %9s %6s | %9s %9s %6s | %9s %6s%n", "field", "plain",
                "gcm enc", "gcm dec", "size", "siv enc", "siv dec", "size", "hmac", "size");
        for (String[] fv : values) {
            String f = fv[0].split(" ")[0], v = fv[1];
            // vary the value a little so nothing is cached
            String[] vs = new String[1024];
            for (int i = 0; i < vs.length; i++) vs[i] = v.substring(0, v.length() - 4) + String.format("%04d", i);
            byte[][] g = new byte[1024][], s = new byte[1024][];
            for (int i = 0; i < 1024; i++) { g[i] = p.randomized(f, vs[i]); s[i] = p.deterministic(f, vs[i]); }
            double ge = nsPerOp(i -> p.randomized(f, vs[i & 1023]), n);
            double gd = nsPerOp(i -> p.decryptRandomized(f, g[i & 1023]), n);
            double se = nsPerOp(i -> p.deterministic(f, vs[i & 1023]), n);
            double sd = nsPerOp(i -> p.decryptDeterministic(f, s[i & 1023]), n);
            double hm = nsPerOp(i -> p.hmac(f, vs[i & 1023]), n);
            int plain = v.getBytes(StandardCharsets.UTF_8).length;
            System.out.printf(Locale.ROOT, "  %-14s %6d | %9.0f %9.0f %6d | %9.0f %9.0f %6d | %9.0f %6d%n", fv[0], plain,
                    ge, gd, g[0].length, se, sd, s[0].length, hm, p.hmac(f, v).length);
        }
        System.out.println("  size overhead: gcm = 5 (key id) + 12 (nonce) + 16 (tag); siv = 5 + 16 (synthetic IV); hmac = 5 + 32");
        System.out.println("  SecureRandom default: " + new java.security.SecureRandom().getAlgorithm());

        // randomized-mode candidates without the 2^32-messages-per-key limit of random-nonce AES-GCM
        System.out.println("\n== randomized-mode candidates (card_number, 16 B)");
        Object[][] cands = {{"AES256_GCM", PredefinedAeadParameters.AES256_GCM},
                {"XAES_256_GCM (192-bit nonce)", PredefinedAeadParameters.XAES_256_GCM_192_BIT_NONCE},
                {"XCHACHA20_POLY1305", PredefinedAeadParameters.XCHACHA20_POLY1305}};
        for (Object[] c : cands) {
            try {
                KeysetHandle h = KeysetHandle.generateNew((com.google.crypto.tink.Parameters) c[1]);
                Protector q = new Protector(h, null, null).open();
                String[] vs = new String[1024];
                for (int i = 0; i < 1024; i++) vs[i] = String.format("411111111111%04d", i);
                byte[][] g = new byte[1024][];
                for (int i = 0; i < 1024; i++) g[i] = q.randomized("card_number", vs[i]);
                double e = nsPerOp(i -> q.randomized("card_number", vs[i & 1023]), n);
                double d = nsPerOp(i -> q.decryptRandomized("card_number", g[i & 1023]), n);
                System.out.printf(Locale.ROOT, "  %-28s enc %6.0f ns  dec %6.0f ns  size %3d B%n", c[0], e, d, g[0].length);
            } catch (Exception ex) {
                System.out.printf("  %-28s not available: %s%n", c[0], ex.getMessage());
            }
        }
    }

    // ------------------------------------------------------------------ key rotation

    static void rotation() throws Exception {
        System.out.println("\n== key rotation (new primary key added to the keyset; old key kept for decryption)");
        KeysetHandle gcm2 = rotate(gcm, true), siv2 = rotate(siv, false);
        Protector before = new Protector(gcm, siv, null).open(), after = new Protector(gcm2, siv2, null).open();
        int n = 10_000, gcmOk = 0, sivOk = 0, sameToken = 0;
        Set<String> subjectsBefore = new HashSet<>(), subjectsMixed = new HashSet<>();
        String gcmPrefixOld = null, gcmPrefixNew = null;
        for (int i = 0; i < n; i++) {
            String nik = Txn.nik(i), card = Txn.card(i);
            byte[] c1 = before.randomized("card_number", card);
            byte[] t1 = before.deterministic("nik", nik), t2 = after.deterministic("nik", nik);
            if (card.equals(after.decryptRandomized("card_number", c1))) gcmOk++;
            if (nik.equals(after.decryptDeterministic("nik", t1))) sivOk++;
            if (java.util.Arrays.equals(t1, t2)) sameToken++;
            subjectsBefore.add(Base64.getEncoder().encodeToString(t1));
            subjectsMixed.add(Base64.getEncoder().encodeToString(t1));
            subjectsMixed.add(Base64.getEncoder().encodeToString(t2));
            if (i == 0) {
                gcmPrefixOld = HexFormat.of().formatHex(c1, 0, 5);
                gcmPrefixNew = HexFormat.of().formatHex(after.randomized("card_number", card), 0, 5);
            }
        }
        System.out.printf("  randomized:    key id prefix %s -> %s; old ciphertext decrypts after rotation: %d/%d%n",
                gcmPrefixOld, gcmPrefixNew, gcmOk, n);
        System.out.printf("  deterministic: old token decrypts after rotation: %d/%d; same token for the same NIK: %d/%d%n",
                sivOk, n, sameToken, n);
        System.out.printf("                 distinct subject keys for %d NIKs: %d before, %d once old and new tokens mix%n",
                n, subjectsBefore.size(), subjectsMixed.size());
        boolean misuse = false;
        try { before.decryptRandomized("email", before.randomized("card_number", "4111111111111111")); }
        catch (java.security.GeneralSecurityException e) { misuse = true; }
        System.out.println("  ciphertext moved to another field fails to decrypt (field name = associated data): " + misuse);
    }

    static KeysetHandle rotate(KeysetHandle h, boolean aead) throws Exception {
        return KeysetHandle.newBuilder(h)
                .addEntry(KeysetHandle.generateEntryFromParameters(aead
                        ? PredefinedAeadParameters.AES256_GCM : PredefinedDeterministicAeadParameters.AES256_SIV)
                        .withRandomId().makePrimary())
                .build();
    }

    // ------------------------------------------------------------------ checkpoint scan

    /** Plaintext samples found in the files under dir (Flink writes ASCII strings as raw bytes). */
    static int[] scan(Path dir, int samples) throws IOException {
        StringBuilder all = new StringBuilder();
        long bytes = 0;
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path f : files.filter(Files::isRegularFile).toList()) {
                byte[] b = Files.readAllBytes(f);
                bytes += b.length;
                all.append(new String(b, StandardCharsets.ISO_8859_1));
            }
        }
        String s = all.toString();
        int nik = 0, card = 0, email = 0;
        for (int i = 0; i < samples; i++) {
            if (s.contains(Txn.nik(i))) nik++;
            if (s.contains(Txn.card(i))) card++;
            if (s.contains(Txn.email(i))) email++;
        }
        return new int[] {nik, card, email, (int) (bytes / 1024)};
    }

    static void copyDir(Path src, Path dst) throws IOException {
        if (Files.exists(dst)) deleteDir(dst);
        try (Stream<Path> files = Files.walk(src)) {
            for (Path f : files.toList()) {
                Path t = dst.resolve(src.relativize(f).toString());
                if (Files.isDirectory(f)) Files.createDirectories(t);
                else Files.copy(f, t, StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }

    static void deleteDir(Path d) throws IOException {
        if (!Files.exists(d)) return;
        try (Stream<Path> files = Files.walk(d)) {
            List<Path> all = new ArrayList<>(files.toList());
            all.sort(Comparator.reverseOrder());
            for (Path f : all) Files.deleteIfExists(f);
        }
    }
}
