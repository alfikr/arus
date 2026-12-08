# Roadmap Arus

Status per 2026-12-08. Spec: [arus-spec.md](arus-spec.md).

## Tahap 0: keputusan yang menghalangi pembangunan — selesai

D.2 (DataStream + node `sql`), D.3 (subset ekspresi SQL), D.9 (`route.revision` di `evaluation_id`), D.11 (*shading*, satu classloader per job). Keputusan lanjutan sesudahnya: D.5, D.7, D.10, D.13–D.16. Yang tersisa: D.4 (control plane & UI), dibutuhkan di M4.

## Tahap 1: spike penghilang risiko — selesai

| Spike | Hasil |
|---|---|
| [fraud-onnx](../spike/fraud-onnx/README.md) | ONNX di Flink, route hot lewat Kafka, restore, CDC, urutan snapshot, penanda snapshot selesai |
| [sql-expr](../spike/sql-expr/README.md) | Evaluator ekspresi SQL (Calcite) setara Flink SQL |
| [field-protect](../spike/field-protect/README.md) | Biaya enkripsi field, plaintext di checkpoint, rotasi kunci |
| [laya-onnx](../spike/laya-onnx/README.md) | Laya lewat ONNX Runtime Java: setara, tetapi ±0,28 core-detik per record |

Butir terakhir, **restore dengan parallelism berubah** dan **sink yang aman diputar ulang**, dikerjakan di M1.1 untuk sink JDBC (lihat temuan di bawah). Sink Kafka exactly-once menyusul di M2.

## Tahap 2: milestone

| Milestone | Isi | Hasil yang bisa dipakai |
|---|---|---|
| **M1: replikasi** | Arus SPI (§5.7), compiler YAML → job Flink, plugin `cdc-postgres` dan `jdbc`, perlindungan field (§5.10), test kit, CLI | Pindah data DB A → DB B (§5.8), tanpa UI |
| **M2: inference** | Registry PostgreSQL (§9.1), event route lewat Kafka, `onnx_infer` produksi, kontrak signal, sink `signal_store` dan `kafka`, arus-trainer | Pipeline dengan model yang diganti hot lewat Route |
| **M3: dispatch dan merge** | `context_dispatch` (key dan model), `signal_merge`, signal kategori, bootstrap snapshot event time | Satu event dinilai beberapa context |
| **M4: control plane** | API dan UI: editor pipeline, monitor (slot lag), audit, peran per domain | Dipakai tanpa menulis YAML |
| **M5: pilot attendance** | Pipeline anomali check-in, shadow lalu aktif (Lampiran B) | Pemakai pertama di produksi |

### M1: irisan

| Irisan | Isi | Status |
|---|---|---|
| **M1.1 kerangka** | Modul Maven; `arus-spi` (plugin, descriptor, capability, schema logis, `ArusRecord` dengan serializer per schema); compiler pipeline replikasi (source → partisi per `upsert_key` → sink, UID dari `node_id`, pemeriksaan capability dan schema); plugin `cdc-postgres` (FLIP-27 di atas Flink CDC) dan `jdbc` (Sink V2, upsert idempoten, Postgres dan MySQL); CLI `validate` dan `run` lokal; uji end-to-end: snapshot, insert/update/delete, kill -9 lalu restore, restore dengan parallelism berubah | selesai |
| **M1.2 perlindungan field** | Perlindungan field (§5.10) di pembungkus source dan sink; `derive`; mode `redact` | selesai |
| M1.3 | Node `map`/`filter` dengan evaluator ekspresi dari spike sql-expr; `schema_cast` | |
| M1.4 | `schema_change` (`fail`/`evolve`/`ignore`), `on_delete`, metrik replikasi, `probe`, monitor slot | |
| M1.5 | Test kit sebagai alat untuk plugin pihak ketiga (cek shading, uji kesesuaian), CLI `deploy` ke cluster Flink | |

### M1.1: hasil dan temuan

Uji end-to-end (`testkit/e2e.sh`): PostgreSQL → PostgreSQL dan PostgreSQL → MySQL lewat CLI sebagai proses terpisah. Isinya 20.000 order dan 40.000 item (PK gabungan), dengan workload yang terus insert, update, update berulang dalam satu transaksi, dan delete. Pipeline di-kill -9 di tengah snapshot sesudah checkpoint pertama, lalu di-restore dengan sink parallelism 1 → 3. Kedua target sama persis dengan source, baris demi baris, dalam ±1 menit. Hasilnya hijau tiga kali berturut-turut. Uji kedua memastikan `validate` menolak target yang mengurangi presisi dan secret yang tidak di-set, tanpa membocorkan secret.

Temuan yang mengubah desain:

1. **Sink JDBC menulis sesudah checkpoint selesai, bukan sebelum barrier.** Sink yang menulis lebih dulu meninggalkan baris hantu. Misalnya baris dari chunk snapshot yang sudah ditulis tetapi belum tercakup checkpoint, lalu dihapus di source sebelum chunk itu dibaca ulang sesudah restore. Delete-nya dibuang filter stream karena posisinya sebelum watermark chunk. Sekarang writer mengumpulkan perubahan terakhir per baris selama satu interval, dan committer menulisnya dalam satu transaksi sesudah checkpoint selesai. Akibatnya target tidak pernah mendahului state yang di-restore. Latensi replikasi kira-kira satu interval checkpoint, dan memori sebanding dengan jumlah baris berbeda yang berubah dalam satu interval.
2. **Backfill snapshot Flink CDC dimatikan (`skipSnapshotBackfill`).** Dengan backfill menyala, pada uji tanpa kill hampir semua event stream sesudah snapshot hilang. Slot sudah mengakui seluruh WAL, tetapi event tidak pernah sampai ke deserializer. Tanpa backfill, stream mulai dari low watermark chunk tertua dan memutar ulang perubahan. Untuk sink upsert ini konvergen (at-least-once per baris, urutan per key terjaga), dan lebih cepat karena tidak ada slot sementara per chunk. Penyebab hilangnya event belum diselidiki sampai akar.
3. **Zona waktu sesi MySQL dipaksa UTC.** Connector/J mengubah instant ke zona JVM sebelum dikirim, sehingga kolom `timestamp` bergeser sebesar offset zona (+7 jam di WIB).
4. **Descriptor plugin ada di paket kelasnya**, misalnya `dev/arus/connector/jdbc/arus-plugin.yaml`, bukan di akar jar. Di jar CLI yang di-shade, descriptor di akar saling menimpa.
5. Log Flink dan Debezium sempat hilang karena binding SLF4J salah versi. Sekarang memakai `log4j-slf4j-impl` (SLF4J 1.x seperti Flink), dan perubahan status job dicatat.

Risiko terbuka, diuji di M1.4:

- **Transaksi panjang yang melintasi pembacaan chunk.** Posisi event adalah LSN perubahan, bukan LSN commit. Akibatnya perubahan yang ditulis sebelum low watermark chunk tetapi di-commit sesudah chunk dibaca bisa terbuang oleh filter stream. Workload uji hanya punya transaksi pendek.
- Deserializer CDC belum punya metrik (`cdc_skipped_total`). Panjang string belum diperiksa di `acceptsSchema`.

### M1.2: hasil dan temuan

Modul baru `arus-runtime` berisi operator milik engine. Untuk saat ini isinya perlindungan field:

- **Mode.** `randomized` memakai XChaCha20-Poly1305, `deterministic` memakai AES-256-SIV, dan `token` memakai HMAC-SHA256 (37 B). `redact` mengganti pola nik, card (Luhn), email, dan phone dengan penanda dan menghitung metrik `redact_matches_total{field, pattern}`. `drop` membuang field.
- **Kunci.** Tiap mode punya keyset Tink sendiri dalam satu secret. Isinya dibuat dengan `arus keygen` dan dirujuk lewat `protect.key: ${file:...}`. Kunci tidak pernah ada di definisi pipeline maupun job graph, karena operator membacanya di task.
- **Associated data** adalah nama kolom. Ciphertext yang dipindah ke kolom lain gagal didekripsi, sedangkan kolom yang sama di dua tabel tetap bisa di-join.

Uji end-to-end (`protectsFieldsFromSourceToSink`):

- **Mode bekerja sesuai spec.** Kartu didekripsi di sink. NIK deterministic: satu ciphertext per NIK. Email randomized: semua berbeda. Phone menjadi token 37 B. Complaint diredaksi dan `card_bin` diturunkan.
- **PK terlindungi.** Pada tabel dengan PK terlindungi (NIK), update dan delete tetap mengenai baris yang benar lewat ciphertext.
- **Checkpoint bersih.** Tidak ada plaintext di file checkpoint, termasuk kartu yang didekripsi di sink, dari 124 sampel. Sebagai kontrol, teks hasil redaksi memang terbaca di sana, jadi checkpoint benar-benar memuat record.
- **Penolakan di `validate`.** `validate` menolak `decrypt` atas token dan pipeline yang melonggarkan tanda katalog.

Uji unit `arus-runtime` (11) mencakup:

- kesetaraan mode dan ukuran ciphertext;
- ciphertext terikat ke kolomnya, dan kunci lain tidak bisa mendekripsi;
- pesan error tidak memuat nilai;
- pola redaksi dan Luhn, batas `derive`;
- aturan pengetatan katalog;
- larangan PK randomized atau di-drop;
- key yang ditulis langsung, bukan referensi, ditolak.

Keputusan dan temuan:

1. **Dekripsi terjadi di committer sink**, bukan di operator sebelum sink. Sink JDBC menyimpan committable di checkpoint (temuan M1.1 no. 1), jadi operator decrypt di depannya akan menaruh plaintext di checkpoint. SPI sekarang memberi sink sebuah `RecordDecryptor` dan dua schema: `schema` adalah tampilan sesudah decrypt, `wireSchema` adalah record yang mengalir. Sink yang mendukungnya menyatakan capability `decrypt: true`.
2. **Operator protect wajib ter-chain ke source.** Compiler memeriksa job graph dan menolak job bila protect berada di vertex lain, karena dengan begitu plaintext akan menyeberang jaringan.
3. **`record_id` dibangun ulang.** Bila PK terlindungi, `record_id` dibentuk dari ciphertext PK. Untuk tabel tanpa PK, `record_id` memakai HMAC baris dengan kunci token, bukan SHA-256 plaintext. NIK berentropi rendah bisa ditebak dari hash tanpa kunci.
4. **PK hanya boleh `deterministic` atau `token`.** Dengan mode lain, baris tidak bisa dicocokkan.
5. **CLI memasang DRBG** sebagai `SecureRandom` bawaan sebelum provider SUN dimuat, dan operator memperingatkan bila bukan DRBG.
6. **Secret sink diselesaikan di task.** Password JDBC kini masuk job graph hanya sebagai referensi dan diselesaikan di committer. Password yang ditulis langsung mendapat peringatan.

Batas yang disengaja sampai milestone berikutnya:

- **Katalog schema** dibaca dari file (`--catalog`) sampai control plane memilikinya di M4. Penanda kolom `unreviewed` juga menunggu M4.
- **`derive`** baru menerima `substr`, `left`, `right`, dan `email_domain`. Bentuk lain menunggu evaluator ekspresi di M1.3. Hasil yang sama dengan nilai utuh dijadikan null dan dihitung di `derive_withheld_total`.
- **Pemeriksaan compiler atas pemakaian field terlindungi** di `map`/`filter`, `onnx_infer`, evidence, dan sink `dataset`/`signal_store` datang bersama node-node itu (M1.3, M2).
- **Password source CDC masih ada di job graph.** Builder Flink CDC meminta nilainya saat job dibuat. Perlu pembungkus konfigurasi atau perubahan di Flink CDC.
- **Rotasi kunci `deterministic`/`token`** lewat State Processor API masih terbuka (D.15).

## Struktur repo

```
arus-spi/        kontrak plugin (Java)
arus-runtime/    operator Flink milik engine (protect, onnx_infer, dispatch, merge)
arus-compiler/   definisi pipeline → job graph
arus-cli/        validate, run, deploy
connectors/      cdc-postgres, jdbc, kafka, …
testkit/         uji end-to-end dan uji kesesuaian plugin
spike/           kode spike, tidak dipakai engine
```
