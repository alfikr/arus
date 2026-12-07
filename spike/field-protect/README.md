# Spike: biaya dan perilaku perlindungan field sensitif

Menguji §5.10 [spec](../../docs/arus-spec.md): field sensitif dienkripsi di batas source, hanya ciphertext yang masuk state, checkpoint, dan node lain, lalu didekripsi di sink yang diizinkan. Yang diukur:
1. Biaya per field untuk mode `randomized` (AES-GCM), `deterministic` (AES-SIV), dan HMAC sebagai pembanding.
2. Throughput job Flink tanpa dan dengan perlindungan.
3. Apakah ada plaintext yang bocor ke file checkpoint.
4. Rotasi kunci, untuk mode randomized dan deterministic.

Kunci dan primitifnya memakai [Google Tink](https://developers.google.com/tink) 1.16. Setiap ciphertext Tink diawali 5 byte (versi + id kunci 4 byte). Itulah `key_id` yang diminta spec, sehingga keyset yang sudah dirotasi tetap bisa mendekripsi data lama. Nama field dipakai sebagai *associated data*.

## Menjalankan

```bash
mvn -q -DskipTests package
java -Djava.security.egd=file:/dev/./urandom -jar target/field-protect-spike.jar   # bench, rotation, job
java -jar target/field-protect-spike.jar bench                                      # pembanding: RNG bawaan JDK
```

Tidak butuh Docker. Output ada di `out/run-drbg.txt` (dengan flag) dan `out/job.txt` (tanpa flag). Diukur di JDK 21, 16 core.

## Hasil

**Biaya per field** (satu thread, ns/operasi; ukuran dalam byte):

| field (plaintext) | GCM enc | GCM dec | GCM ukuran | SIV enc | SIV dec | SIV ukuran | HMAC | HMAC ukuran |
|---|---|---|---|---|---|---|---|---|
| nik (16 B) | 2039 → **769** | 343 | 49 | 449 | 508 | 37 | 260 | 37 |
| card_number (16 B) | 2031 → **721** | 308 | 49 | 458 | 517 | 37 | 260 | 37 |
| email (25 B) | 2040 → **757** | 347 | 58 | 535 | 588 | 46 | 272 | 37 |
| note (256 B) | 2132 → **838** | 440 | 289 | 1054 | 1121 | 277 | 418 | 37 |

Panah di kolom GCM enc menunjukkan RNG bawaan JDK (NativePRNG) → DRBG; lihat temuan 1. Tambahan ukuran: GCM 33 B (5 id kunci + 12 nonce + 16 tag), SIV 21 B (5 + 16), HMAC 37 B tetap.

**Kandidat mode randomized tanpa batas pesan per kunci** (card_number 16 B, dengan DRBG):

| AEAD | enc | dec | ukuran |
|---|---|---|---|
| AES256_GCM (nonce acak 96 bit) | 718 ns | 321 ns | 49 B |
| XAES_256_GCM (nonce 192 bit) | 1370 ns | 970 ns | 61 B |
| XCHACHA20_POLY1305 (nonce 192 bit) | 1217 ns | 913 ns | 61 B |

**Job Flink**: 3 juta record, 50 ribu subject, parallelism 2, checkpoint tiap 500 ms (state hashmap).
- Rantai: datagen → protect (satu rantai dengan source) → `keyBy(subject_key)` → keyed state (hitungan, kartu terakhir, email terakhir) → dekripsi kartu di sink → buang.
- Mode `protect`: card dan email randomized, nik deterministic (AES-SIV) sebagai `subject_key`. Mode `hmac`: nik sebagai token HMAC.

| mode | record/dtk (RNG JDK) | record/dtk (DRBG) | ukuran checkpoint | plaintext di checkpoint (nik / card / email, dari 2000 sampel) |
|---|---|---|---|---|
| none | 537.108 | 533.776 | 5.273 KiB | 2000 / 2000 / 2000 |
| protect | 222.404 (+142%) | **304.955 (+75%)** | 13.769 KiB | **0 / 0 / 0** |
| hmac | 228.594 (+135%) | 314.571 (+70%) | 13.766 KiB | **0 / 0 / 0** |

**Rotasi kunci** (10.000 nilai; kunci baru jadi primary, kunci lama tetap ada di keyset):

| | sebelum → sesudah | data lama masih bisa didekripsi | token sama untuk nilai sama |
|---|---|---|---|
| randomized | id kunci `01e09eeb83` → `01b5d8ce1c` | 10.000 / 10.000 | (tidak berlaku) |
| deterministic | | 10.000 / 10.000 | **0 / 10.000** |

Untuk deterministic, 10.000 NIK menghasilkan 20.000 `subject_key` begitu token lama dan baru bercampur. Ciphertext yang dipindah ke field lain gagal didekripsi, karena nama field menjadi associated data.

## Temuan

1. **Biaya AES-GCM didominasi pembuatan nonce, bukan enkripsinya.**
   - Di Linux, `SecureRandom` bawaan JDK adalah NativePRNG: 1,6 µs per nonce 12 byte, ±80% biaya enkripsi. DRBG hanya 0,34 µs.
   - `-Djava.security.egd=file:/dev/./urandom` membuat DRBG menjadi bawaan, karena provider SUN hanya memilih NativePRNG bila sumber seed persis `/dev/random` atau `/dev/urandom`.
   - Dengan flag itu, enkripsi GCM turun dari 2,0 µs ke 0,75 µs dan overhead job dari +142% ke +75%.
   - Runtime Arus WAJIB menyetel RNG ini, karena perbedaannya besar dan tidak terlihat dari kode.
2. **AES-GCM dengan nonce acak 96 bit punya batas ±2³² enkripsi per kunci** (NIST SP 800-38D; di atas itu peluang nonce berulang tidak lagi bisa diabaikan, dan nonce berulang membuka plaintext dan kunci autentikasi).
   - Pipeline 100 ribu record/dtk dengan 2 field randomized mencapai batas itu dalam **±6 jam**.
   - Rotasi otomatis berdasarkan jumlah pemakaian butuh hitungan bersama di semua subtask, sesuatu yang tidak dimiliki job Flink.
   - Alternatifnya AEAD dengan nonce 192 bit (XChaCha20-Poly1305 atau XAES-256-GCM), yang praktis tanpa batas per kunci. Biayanya 1,2–1,4 µs per enkripsi dan 12 byte lebih besar.
3. **Rotasi kunci deterministic memutus kontinuitas subject.** Token yang sama adalah inti mode deterministic (`subject_key`, dedup, join, key `context_dispatch`). Setelah rotasi, nilai yang sama menghasilkan token lain:
   - keyed state per subject terbelah (riwayat jadi cold);
   - dedup dan join antara data lama dan baru gagal.

   Data lama tetap bisa didekripsi, tetapi kesamaannya hilang. Kunci deterministic tidak bisa dirotasi seperti kunci randomized.
4. **HMAC bukan enkripsi.** Token HMAC tidak bisa didekripsi, sehingga field ber-mode HMAC tidak bisa dipakai di `decrypt` sink. Spec menulis "AES-SIV atau HMAC" untuk `deterministic`, padahal keduanya berbeda kemampuan. HMAC sedikit lebih murah (±250 ns) dan ukurannya tetap 37 B, berapa pun panjang nilainya.
5. **Plaintext tidak masuk checkpoint.** Dengan perlindungan, 0 dari 6000 sampel plaintext ditemukan di file checkpoint. Tanpa perlindungan, semuanya ditemukan, karena Flink menulis string ASCII apa adanya. Operator protect berjalan di rantai yang sama dengan source, jadi plaintext tidak menyeberang jaringan antar-operator.
6. **State dan checkpoint 2,6× lebih besar**:
   - ciphertext 33 B lebih besar per field;
   - `subject_key` yang ditulis sebagai teks Base64 (52 karakter, dibanding 16 digit NIK).
   
   Flink menolak `byte[]` sebagai key (`Type byte[] cannot be used as key`, karena `hashCode` array berbasis identitas), sehingga token harus dibungkus. Base64 paling sederhana tetapi paling boros; pembungkus dengan `equals`/`hashCode` atas isi array akan lebih hemat.
7. **Throughput.** Dengan DRBG, satu record dengan 3 field terlindungi (2 randomized + 1 deterministic) dan 1 dekripsi di sink menambah ±75% waktu proses di job ini. Job ini hampir tidak melakukan apa pun selain perlindungan; di pipeline dengan inference ONNX (±2–6 ms per record, spike fraud-onnx), biaya ±2 µs per record tidak terasa.

## Keputusan (Lampiran D.15)

Berdasarkan temuan 2–4, spec §5.10 sekarang menetapkan:
- `randomized` memakai AEAD bernonce 192 bit (XChaCha20-Poly1305 atau XAES-256-GCM), bukan AES-GCM bernonce 96 bit.
- `deterministic` hanya AES-SIV. Kuncinya berumur panjang dan dirotasi hanya lewat versi pipeline baru, dengan state ditokenisasi ulang.
- HMAC menjadi mode terpisah `token`, yang tidak pernah bisa di-`decrypt`.

Kode spike ini masih memakai AES-GCM untuk `randomized` di bench dan job; angka untuk algoritma terpilih ada di tabel kandidat.

## Belum diuji

- Kunci dari secret store atau KMS. Spike ini membawa keyset sebagai byte di job graph, sesuatu yang dilarang spec.
- Rotasi deterministic beserta migrasi state, mis. tokenisasi ulang lewat State Processor API.
- Biaya di RocksDB, dan ukuran checkpoint inkremental.
- Pembungkus key biner sebagai pengganti Base64.
- Penyedia JCE lain (Conscrypt) untuk AES-GCM-SIV.
