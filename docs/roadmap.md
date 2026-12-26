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
| **M1.3 ekspresi dan transform** | Evaluator ekspresi (Calcite → bytecode, subset SQL setara Flink SQL); node `filter`, `map`, `schema_cast`; pemeriksaan field terlindungi di ekspresi; `derive` memakai evaluator | selesai |
| **M1.4 operasional replikasi** | `schema_change` (`fail`/`evolve`/`ignore`), `on_delete`, metrik replikasi lewat Prometheus, `probe`, monitor slot, panjang string di tipe logis | selesai; defect transaksi panjang (temuan no. 1) diperbaiki di M1.5 |
| **M1.5 test kit dan deploy** | Test kit sebagai alat untuk plugin pihak ketiga (cek shading, uji kesesuaian), CLI `deploy` ke cluster Flink | berjalan: `deploy`/`stop`/`status`, cek JAR plugin, dan uji kesesuaian hijau; defect M1.4 no. 1 diperbaiki |

### M1.1: hasil dan temuan

Uji end-to-end (`testkit/e2e.sh`): PostgreSQL → PostgreSQL dan PostgreSQL → MySQL lewat CLI sebagai proses terpisah. Isinya 20.000 order dan 40.000 item (PK gabungan), dengan workload yang terus insert, update, update berulang dalam satu transaksi, dan delete. Pipeline di-kill -9 di tengah snapshot sesudah checkpoint pertama, lalu di-restore dengan sink parallelism 1 → 3. Kedua target sama persis dengan source, baris demi baris, dalam ±1 menit. Hasilnya hijau tiga kali berturut-turut. Uji kedua memastikan `validate` menolak target yang mengurangi presisi dan secret yang tidak di-set, tanpa membocorkan secret.

Temuan yang mengubah desain:

1. **Sink JDBC menulis sesudah checkpoint selesai, bukan sebelum barrier.** Sink yang menulis lebih dulu meninggalkan baris hantu. Misalnya baris dari chunk snapshot yang sudah ditulis tetapi belum tercakup checkpoint, lalu dihapus di source sebelum chunk itu dibaca ulang sesudah restore. Delete-nya dibuang filter stream karena posisinya sebelum watermark chunk. Sekarang writer mengumpulkan perubahan terakhir per baris selama satu interval, dan committer menulisnya dalam satu transaksi sesudah checkpoint selesai. Akibatnya target tidak pernah mendahului state yang di-restore. Latensi replikasi kira-kira satu interval checkpoint, dan memori sebanding dengan jumlah baris berbeda yang berubah dalam satu interval.
2. **Backfill snapshot Flink CDC dimatikan (`skipSnapshotBackfill`).** Dengan backfill menyala, pada uji tanpa kill hampir semua event stream sesudah snapshot hilang. Slot sudah mengakui seluruh WAL, tetapi event tidak pernah sampai ke deserializer. Tanpa backfill, stream mulai dari low watermark chunk tertua dan memutar ulang perubahan. Untuk sink upsert ini konvergen (at-least-once per baris, urutan per key terjaga), dan lebih cepat karena tidak ada slot sementara per chunk. Penyebab hilangnya event belum diselidiki sampai akar. Eksperimen di M1.5 (dengan `ReplayingDialect`, temuan M1.5 no. 2): backfill dinyalakan, uji kesesuaian `cdc-postgres` lolos, tetapi `replicatesThroughKillRestoreAndRescale` gagal dengan 18 baris yang sudah dihapus di sumber masih ada dan 5 nilai basi. Hilangnya perubahan ada di jalur backfill Flink CDC sendiri, bukan di filter stream yang dilewati `ReplayingDialect`. Backfill tetap dimatikan.
3. **Zona waktu sesi MySQL dipaksa UTC.** Connector/J mengubah instant ke zona JVM sebelum dikirim, sehingga kolom `timestamp` bergeser sebesar offset zona (+7 jam di WIB).
4. **Descriptor plugin ada di paket kelasnya**, misalnya `dev/arus/connector/jdbc/arus-plugin.yaml`, bukan di akar jar. Di jar CLI yang di-shade, descriptor di akar saling menimpa.
5. Log Flink dan Debezium sempat hilang karena binding SLF4J salah versi. Sekarang memakai `log4j-slf4j-impl` (SLF4J 1.x seperti Flink), dan perubahan status job dicatat.

Risiko terbuka, diuji di M1.4:

- **Transaksi panjang yang melintasi pembacaan chunk.** Posisi event adalah LSN perubahan, bukan LSN commit. Akibatnya perubahan yang ditulis sebelum low watermark chunk tetapi di-commit sesudah chunk dibaca bisa terbuang oleh filter stream. Workload uji hanya punya transaksi pendek.
- Deserializer CDC belum punya metrik (`cdc_skipped_total`). Panjang string belum diperiksa di `acceptsSchema`.

Ketiganya ditangani di M1.4. Risiko transaksi panjang terbukti nyata, lihat temuan M1.4 no. 1.

### M1.2: hasil dan temuan

Modul baru `arus-runtime` berisi operator milik engine. Untuk saat ini isinya perlindungan field:

- **Mode.** `randomized` memakai XChaCha20-Poly1305, `deterministic` memakai AES-256-SIV, dan `token` memakai HMAC-SHA256 (37 B). `redact` mengganti pola nik, card (Luhn), email, dan phone dengan penanda dan menghitung metrik `redact_matches_total{field, pattern}`. `drop` membuang field. `scramble` mengganti nilai dengan nilai palsu berkunci yang tipe dan bentuknya sama (teks per kelas karakter, digit angka, pergeseran tanggal, daun JSON/jsonb dengan struktur tetap), dengan `keep_first`, `keep_last`, `shift_days`, dan `keys` untuk JSON; diuji end-to-end di `ScrambleE2ETest`.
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
- ~~`derive` terbatas pada `substr`, `left`, `right`, `email_domain`~~: sejak M1.3 `derive` memakai evaluator ekspresi.
- **Pemeriksaan compiler atas pemakaian field terlindungi** di `onnx_infer`, evidence, dan sink `dataset`/`signal_store` datang bersama node-node itu (M2). Untuk `map`/`filter` sudah ada sejak M1.3.
- **Password source CDC masih ada di job graph.** Builder Flink CDC meminta nilainya saat job dibuat. Perlu pembungkus konfigurasi atau perubahan di Flink CDC.
- **Rotasi kunci `deterministic`/`token`** lewat State Processor API masih terbuka (D.15).

### M1.3: hasil dan temuan

**Evaluator ekspresi** ada di `arus-runtime` (`dev.arus.runtime.expr`). Ekspresi di-parse dan divalidasi Calcite, lalu dikompilasi ke bytecode (Janino) sekali per subtask. Subsetnya ditentukan lewat allow-list:

- logika, perbandingan, `IS [NOT] NULL`, aritmetika, `CASE`, `COALESCE`, `NULLIF`, `IN`, `BETWEEN`, `LIKE`, `CAST`;
- fungsi teks (`||`, `UPPER`, `LOWER`, `CHAR_LENGTH`, `SUBSTRING`, `TRIM`, `POSITION`, `REPLACE`);
- fungsi angka (`ABS`, `MOD`, `ROUND`, `FLOOR`, `CEIL`) dan `EXTRACT`.

Yang ditolak saat kompilasi: fungsi waktu atau sesi (`CURRENT_TIMESTAMP`), fungsi tidak deterministik (`RAND`), subquery, `OVER`, field yang tidak dikenal atau berkualifikasi, cast implisit (`amount + status`), dan filter yang bukan BOOLEAN. Zona waktu sesi selalu UTC.

**Kesetaraan dengan Flink SQL adalah gerbang allow-list.** `FlinkParityTest` menjalankan 72 ekspresi atas 3.000 baris acak (dengan seed) di evaluator dan di Flink SQL 1.20, lalu membandingkan nilai dan tipe hasilnya. Hasilnya: 0 selisih. Untuk sampai ke sana, Calcite perlu dibuat mengikuti Flink di beberapa tempat:

1. **Type system Flink** (`FlinkTypeSystem`). DECIMAL sampai 38 digit, aturan presisi dan skala Flink untuk `+ - * /` dan `MOD`, dan `CASE` atas literal teks yang panjangnya berbeda menghasilkan VARCHAR, bukan CHAR yang diberi spasi. Contoh: Flink memberi `amt * 2` tipe DECIMAL(23, 2), sedangkan Calcite bawaan memberi (19, 2).
2. **Runtime Flink** (`FlinkSemantics`):
   - `CAST` ke DECIMAL dari DOUBLE, DECIMAL, bilangan bulat, dan teks dibulatkan HALF_UP dan menjadi NULL bila melebihi presisi. Calcite memotong angka dan tidak memeriksa presisi.
   - Pembagian DECIMAL memakai 34 digit signifikan. Calcite memakai 16, sehingga 2.832 dari 3.000 baris `amt / 3` berbeda.
   - `ROUND(DECIMAL, n)` mengubah tipe menjadi DECIMAL(p − s + n + 1, n).
3. **`STRING` dan `BYTES`** dikenal sebagai nama tipe, seperti di Flink SQL.

**Error saat evaluasi** (pembagian nol, cast tidak valid, overflow) menghasilkan NULL dan dihitung di `expression_errors_total{node_id, error}`. Di filter, error berarti tidak lolos. Pesan error dan metrik tidak memuat nilai. Ekspresi yang bisa error diberi tipe nullable meskipun inputnya NOT NULL.

**Node transform** (spec §5.2) adalah node bawaan tanpa `connector`, dijalankan di parallelism source dengan edge forward (source → protect → node → keyBy → sink), sehingga urutan per baris terjaga. UID-nya adalah `id` node.

- **`filter`** (`where:`) mempertahankan makna change log. READ atau CREATE yang gagal dibuang. UPDATE yang gagal menjadi DELETE untuk key itu, karena baris keluar dari hasil. DELETE diteruskan tanpa evaluasi.
- **`map`** (`set:`, `drop:`). Kolom yang sudah ada diganti di tempat, sedangkan kolom baru ditambahkan di akhir. Tipe dan nullability diambil dari ekspresi. Kolom PK tidak boleh diganti atau di-drop, karena `record_id` dan key sink bergantung padanya.
- **`schema_cast`** (`casts: {field: TYPE}`) mengikuti semantik Flink: HALF_UP, dan NULL bila nilai tidak muat. Node ini menjadi jalan resmi ke target yang mengurangi presisi, yang di M1.1 ditolak `validate`.
- Ketiganya menerima `tables:` untuk membatasi tabel. Tanpa `tables:`, ekspresi yang memakai field yang tidak ada di salah satu tabel ditolak, dengan saran memakai `tables:`.

**Field terlindungi di ekspresi.** Field terlindungi hanya boleh diteruskan apa adanya atau diuji dengan `IS [NOT] NULL`. Field hasil `redact` bebas dipakai. Field terlindungi juga tidak boleh disalin ke nama lain atau di-cast, karena ciphertext-nya terikat ke nama kolom (associated data). Karena itu `decryptView` kini dihitung dari schema sesudah node.

**`derive` memakai evaluator** (`Use.DERIVE`):

- Ekspresi membaca plaintext, termasuk field yang di-drop, dan tipe hasilnya diambil dari ekspresi (mis. `CHAR_LENGTH(nik)` menjadi INT).
- Compiler menolak ekspresi yang nilainya field terlindungi secara utuh, juga bila hanya dibungkus `CAST`, `TRIM`, `UPPER`, atau `LOWER`.
- Di task, hasil yang sama dengan nilai utuh field terlindungi yang dibacanya tetap ditahan (`derive_withheld_total`). Contohnya `SUBSTRING(card FROM 1 FOR 6)` atas nilai 6 digit.
- Bentuk lama (`left(f, n)`, `substr`, `email_domain`) diganti SQL, mis. `SUBSTRING(card FROM 1 FOR 6)` dan `LOWER(SUBSTRING(email FROM POSITION('@' IN email) + 1))`.

**Uji end-to-end** (`transformsOnTheWay`): PostgreSQL → PostgreSQL dengan parallelism 2 melewati `filter` → `map` → `schema_cast` ke target `numeric(12,1)`. Hasilnya dibandingkan dengan isi yang diharapkan, yang dihitung PostgreSQL dari source dengan SQL yang setara. Yang diuji:

- snapshot: baris `void` tidak ikut;
- update yang membuat baris keluar dari filter (menjadi DELETE) dan masuk lagi;
- pembagian nol (unit menjadi NULL);
- pembulatan HALF_UP;
- delete dan insert;
- `validate` menolak drop kolom PK dan target lossy tanpa `schema_cast`.

Uji unit `arus-runtime`: `ExprTest` (5), `TransformTest` (5), `ProtectTest` (11), dan `FlinkParityTest`.

Temuan dan batas:

1. **Presisi timestamp hasil ekspresi adalah milidetik.** Ini batas runtime Calcite. Kolom timestamp yang hanya diteruskan tetap mikrodetik.
2. **Shading CLI.** Jar CLI memuat Calcite 1.42, Guava 33.4.8, dan Janino 3.1.12 tanpa bentrok kelas. Flink memakai Guava yang di-shade sendiri, dan Debezium tidak membawa Guava. Belum diuji: di cluster Flink, `org.codehaus.janino` termasuk pola parent-first, sehingga Janino dari `lib/` Flink (3.1.10 di 1.20) yang akan dipakai. Ini diperiksa di M1.5 bersama `deploy`.
3. **Ekspresi dikompilasi dua kali**: sekali di compiler untuk tipe dan pemeriksaan, sekali per subtask di `open()`. Rencana bytecode tidak ikut diserialisasi.
4. **Lebih ketat dari spec §5.10.** Spec membolehkan cek kesamaan atas field `deterministic` dan `token` di `map`/`filter`. Di dalam satu record, cek itu tidak bermakna: literal berupa plaintext, sedangkan field berisi ciphertext yang terikat ke nama kolomnya. Cek kesamaan baru berguna untuk join atau lookup antar-record, jadi dibuka bersama node yang membutuhkannya.
5. ~~Metrik `expression_errors_total` baru diuji lewat jalur kode.~~ Sejak M1.4 diuji lewat scrape Prometheus.

### M1.4: hasil dan temuan

**Perubahan schema di sumber** (§5.8) terlihat pertama di source: setiap event Debezium membawa schema tabel saat event itu ditulis. `RecordConverter` membandingkannya dengan schema port yang dibaca dari katalog saat job dibangun:

- Kolom port yang tidak ada di event berarti di-drop atau di-rename, dan pipeline berhenti, kecuali event itu lebih tua dari saat job dibangun (LSN di bawah posisi WAL saat build). Event seperti itu muncul saat replay sesudah restore, dari sebelum kolom ditambahkan, dan kolomnya diisi NULL.
- Kolom yang tidak ada di port adalah kolom baru, dan `schema_change` menentukan reaksinya.
- Kolom yang tipenya tidak lagi muat (mis. `varchar(20)` → `varchar(50)`, `int` → `text`) selalu menghentikan pipeline.

Pipeline berhenti lewat `PipelineStop` (SPI), turunan `SuppressRestartsException`, sehingga Flink tidak me-restart job yang pasti gagal lagi. CLI melaporkan statusnya dengan kode keluar (3 untuk `SCHEMA_CHANGED`, 4 untuk `SOURCE_LOST`).

- **`fail`**: berhenti dengan `SCHEMA_CHANGED`. Versi pipeline baru di-restore dari checkpoint terakhir, posisi source tetap.
- **`evolve`**: kolom baru yang nullable menghentikan job dengan `SCHEMA_EVOLVED`. CLI (pengganti control plane sampai M4) mengompilasi ulang, meminta sink menambah kolom (`SinkPlugin.addColumns`, JDBC: `ALTER TABLE ... ADD COLUMN`), lalu melanjutkan dari checkpoint terakhir. Kolom NOT NULL atau bertipe tidak dikenal diperlakukan seperti `fail`. Kolom yang di-drop oleh node `map` atau `protect` tidak ditambahkan.
- **`ignore`**: kolom baru dibuang dan dihitung di `schema_dropped_columns_total`. Drop dan ganti tipe tetap menghentikan pipeline.
- Committable sink JDBC kini disimpan bersama schema-nya (versi 2). Committable yang ditulis sebelum perubahan schema dibaca dengan schema lamanya, lalu dipetakan ke schema baru menurut nama kolom.

**`on_delete`** (`delete`, `soft_delete`, `ignore`) sudah ada sejak M1.1, kini diuji. Baris yang di-insert lagi sesudah soft delete kembali hidup: upsert mengosongkan `soft_delete_column`.

**Metrik** (§5.8 "Pemantauan"), diekspor lewat reporter Prometheus Flink (`run --metrics-port`):

- source: `cdc_records_total{op}`, `cdc_skipped_total{op}`, `schema_dropped_columns_total`;
- sink: `arus_sink_rows_total{op}` (baris yang ditulis), `arus_replication_lag_ms` (waktu commit di target dikurangi waktu commit di sumber, untuk perubahan tertua di transaksi terakhir), `arus_sink_rejected_total{reason}`;
- node: `expression_errors_total{node_id, error}`, metrik protect dari M1.2.

Deserializer Flink CDC tidak punya `open()`, jadi tidak pernah menerima metric group. Plugin membungkus source Flink CDC (`MeteredSource`) yang menyerahkan metric group reader ke deserializer. Split, state enumerator, dan serializer-nya tetap milik source, sehingga checkpoint tidak berubah.

**Error sink tanpa nilai.** Pesan database sering mengutip isi baris ("Failing row contains (...)", "Duplicate entry '...'"), dan di committer baris itu bisa memuat field yang baru didekripsi. Sebelum M1.4 pesan itu ikut ke log. Sekarang yang dicatat hanya SQLState, nama alasan (mis. `not_null_violation`), dan tabel, kolom, atau constraint bila driver memberikannya secara terstruktur. Exception asli tidak dirantai, karena Flink mencetak seluruh rantai cause.

**`probe`** (`arus probe`):

- source: koneksi, `wal_level`, atribut REPLICATION, hak SELECT atas tabel, publication (ada dan lengkap, atau bisa dibuat karena user pemilik tabel), slot (bebas, atau ada dan belum hilang; sejak M1.5 temuan 24 juga bisa didekode), dan peringatan bila `max_slot_wal_keep_size` tidak dibatasi;
- sink: koneksi, tabel target ada, hak INSERT/UPDATE/DELETE, dan kepemilikan tabel bila `schema_change: evolve`. Di MySQL baru keberadaan tabel yang diperiksa.

**Monitor slot** (`slot_lag`, §5.6) dijalankan di luar job: `arus monitor` sekali jalan (bisa saat job mati), dan `arus run` menjalankannya berkala (`--monitor-interval`). Levelnya: `WARN` pada `warn_lag_mb` atau `warn_inactive_min` tanpa reader, `CRITICAL` pada `critical_lag_mb` atau `wal_status = unreserved`, `LOST` pada `wal_status = lost`. `LOST` menghentikan pipeline dengan `SOURCE_LOST`, dan `run --restore` menolak mulai bila slot hilang atau sudah tidak ada. Event dicatat sebagai `arus.source.slot_lagging`.

**Panjang string.** `STRING` kini membawa panjang maksimum (`varchar(n)` menjadi STRING(n), `text` tanpa batas). `acceptsSchema` menolak `text` ke `varchar(200)`. Jalan resminya `schema_cast` ke `VARCHAR(n)`, yang memotong seperti Flink. Di MySQL, `text` dihitung 16.383 karakter (65.535 byte dibagi 4 untuk utf8mb4), sedangkan `mediumtext` dan `longtext` dianggap tanpa batas karena di atas `max_record_bytes`. Evaluator mengikuti Flink: STRING adalah VARCHAR(2147483647), literal adalah CHAR(n). `FlinkParityTest` kini 75 ekspresi, 0 selisih.

**Uji end-to-end** (`OperationsE2ETest`, database sendiri `ops_src`/`ops_dst`):

- `probeAndSlotMonitor`: probe lolos dan gagal dengan pesan yang jelas; monitor `ABSENT` sebelum start, `WARN` sesudah job mati dan WAL bertambah, `LOST` sesudah slot di-invalidate (`max_slot_wal_keep_size` 32 MB); `run --restore` keluar dengan `SOURCE_LOST` tanpa memulai job.
- `schemaChangesAtTheSource`: tiga pipeline atas satu tabel. `fail` berhenti (kode 3) tanpa nilai di log, lalu versi barunya di-restore dari checkpoint dan sama dengan sumber. `evolve` menambah kolom di target dan terus jalan. `ignore` membuang kolom dan mencatat metriknya. Drop kolom menghentikan pipeline yang membaca kolom itu.
- `onDeleteAndExpressionMetrics`: `soft_delete` dan `ignore`, plus metrik dari scrape Prometheus (`arus_sink_rows_total`, `cdc_records_total`, `expression_errors_total`).

Temuan:

1. **Defect terkonfirmasi: perubahan dari transaksi panjang yang melintasi pembacaan chunk hilang.** Uji `longTransactionAcrossAChunkRead`: transaksi mengubah baris sebelum chunk-nya dibaca snapshot, lalu commit sesudahnya. Snapshot membaca nilai lama (perubahan belum terlihat). Posisi event perubahan adalah LSN perubahan, yang lebih kecil dari high watermark chunk, sehingga filter stream Flink CDC 3.4 membuangnya. Target menyimpan nilai lama selamanya (1, padahal sumber 42). Perbaikannya ada di Flink CDC: posisi pembanding harus LSN commit transaksi, atau low watermark chunk harus memperhitungkan transaksi yang sedang berjalan. **Diperbaiki di M1.5** (temuan M1.5 no. 2): uji ini kini jalan tanpa gate dan hijau.
2. **`map` tidak menghitung kolom turunan untuk delete.** Delete dari PostgreSQL hanya membawa key, sehingga ekspresi atas kolom lain menghasilkan error palsu. Kolom turunan pada delete kini NULL; key tidak bisa diubah `map`. Error pada before image tidak dihitung dua kali.
3. **Slot uji habis.** Batas `max_replication_slots` 8 di compose terlampaui oleh slot sisa uji. Batasnya dinaikkan menjadi 24, dan setiap kelas uji membuang slotnya sesudah selesai.
4. Flink 1.20 mendaftarkan ulang `pendingCommittables` di committer sink pada setiap checkpoint dan memperingatkan duplikatnya. Logger itu diturunkan ke ERROR di CLI.
5. Log Flink memuat `NoSuchMethodError: commons.lang3.Range.of` saat membuat JSON plan (commons-lang3 3.12 dari Flink, sedangkan pemanggilnya butuh 3.13). Job tidak terpengaruh. Belum ditelusuri.

Batas yang disengaja:

- Deteksi drop kolom bergantung pada adanya event untuk tabel itu. Monitor dan peringatan editor untuk kolom baru yang belum ditinjau (`unreviewed`, §5.10) datang di M4. Sampai saat itu kolom baru di bawah `evolve` mengalir tanpa perlindungan kecuali katalog sudah menandainya.
- Dengan `schema_change: evolve`, CLI yang mengompilasi ulang dan me-restore. Di cluster Flink tugas itu milik control plane (M4) atau `deploy` (M1.5).
- `arus_sink_rejected_total` menghitung satu baris per transaksi yang gagal (baris yang ditolak database). Baris lain di transaksi itu tidak ditolak, hanya di-rollback. Sejak M1.5 (temuan 23) yang dihitung hanya kegagalan yang mengakhiri percobaan ulang di committer; percobaan yang kemudian berhasil hanya masuk `arus_sink_retries_total`. Belum ada dead-letter, dan spec tidak memintanya.

### M1.5: hasil dan temuan

Plugin tidak lagi ikut di jar CLI. `arus plugin check` memeriksa JAR (semua kelas di paket plugin atau di bawah `arus.shaded.<id>`, descriptor, service, rentang versi SPI dan Flink), `arus plugin install` memasangnya ke direktori plugin, dan setiap pipeline memuat plugin-nya dalam satu classloader child-first per job. `plugin-parent` adalah template Maven untuk shading. `arus deploy` mengirim job ke cluster Flink dengan `arus-job.jar` dan JAR plugin sebagai user JAR; deploy versi baru menghentikan versi lama dengan savepoint lalu mulai dari savepoint itu.

Uji:

- `DeployE2ETest` (cluster Flink 1.20 di compose, profil `cluster`): deploy v1, snapshot dan perubahan, upgrade ke v2 lewat savepoint dengan parallelism sink 1 → 2 sambil perubahan terus masuk, `status`, `stop`. Target sama dengan sumber (23.496 order). Hijau bersama seluruh `e2e.sh`.
- Uji kesesuaian (`testkit/src/main/.../conformance`): kelas dasar `SourceConformance` dan `SinkConformance` yang diturunkan oleh uji plugin, dengan plugin `arus.testkit-capture` dan `arus.testkit-generate` sebagai lawan. Plugin bawaan memakainya di `testkit/src/test/.../plugins`, dengan role database tersendiri yang password-nya unik supaya cek kebocoran secret bermakna.
  - `jdbc` ke PostgreSQL dan MySQL: hijau (validate, probe, kill -9 lalu restore dengan parallelism 2 → 3, target persis seperti yang dibangkitkan).
  - `cdc-postgres`: hijau, sesudah perbaikan model uji di no. 1.

Temuan:

1. **Uji kesesuaian source salah menghitung output attempt yang di-kill.** Kill -9 lalu restore `cdc-postgres` merah di sekitar separuh run: baris `ledger` yang sudah dihapus di sumber masih ada di hasil capture. Baris itu hanya ada di output attempt pertama, yang di-kill sebelum checkpoint mana pun mencakupnya; attempt kedua membaca ulang snapshot sesudah baris itu dihapus, jadi benar tidak memuatnya. `CaptureLog.finalState()` menerapkan semua baris dari semua attempt, padahal sink yang commit pada checkpoint (seperti sink JDBC) tidak pernah menulis output yang belum tercakup checkpoint. Kini attempt yang digantikan restore hanya dihitung sampai checkpoint terakhirnya yang selesai. Awalnya kegagalan ini salah dibaca sebagai defect M1.4 no. 1 pada transaksi pendek; tidak ada bukti untuk itu.
2. **Defect M1.4 no. 1 diperbaiki: filter snapshot di stream reader dilewati.** Sesudah snapshot, stream reader Flink CDC 3.4 (`IncrementalSourceStreamFetcher.shouldEmit`) membuang perubahan baris yang chunk-nya sudah dibaca, kecuali posisinya sesudah watermark chunk itu. Posisinya LSN perubahan, dan event tidak membawa LSN commit, jadi filter itu tidak bisa dibetulkan. `ReplayingDialect` (turunan `PostgresDialect`) mengembalikan `NO_STOPPING_OFFSET` dari `getStreamOffset` milik fetch context. Method itu hanya dipakai filter tersebut, sehingga setiap tabel langsung masuk fase stream murni dan setiap perubahan diteruskan. Offset yang di-checkpoint berasal dari record, bukan dari method ini, jadi posisi dan restore tidak berubah. Kebenarannya kini hanya bergantung pada stream: mulai dari low watermark chunk tertua dan mengirim transaksi utuh dalam urutan commit, sehingga setiap baris berakhir pada nilai commit terakhirnya, apa pun yang dibaca snapshot. Harganya: perubahan yang sudah tercakup snapshot ditulis ulang ke sink, dan sampai stream menyusul, sebuah baris bisa sesaat menunjukkan nilai yang lebih lama dari baris snapshot-nya. Sink upsert per key yang at-least-once tidak terganggu. Source dibangun langsung dari `PostgresSourceConfigFactory`, sama seperti yang dilakukan `PostgresSourceBuilder.build()`, tetapi dengan dialect ini. `longTransactionAcrossAChunkRead` dan uji kesesuaian `cdc-postgres` kini jalan tanpa gate `-De2e.knownDefects`. Transaksi yang perubahan pertamanya ditulis sebelum pipeline mulai dan baru commit sesudah snapshot kini diuji (`CdcEdgeCasesE2ETest`). Dengan slot dan publication yang sudah ada, snapshot membaca nilai lama, dan sesudah commit target konvergen: Debezium meneruskan perubahan dengan LSN di bawah posisi awal stream. Dengan slot baru, pembuatan slot menunggu transaksi yang sedang berjalan selesai, jadi pipeline baru mulai sesudah commit. Temuan sampingan: slot yang dibuat sebelum publication-nya tidak bisa didekode sama sekali, karena pgoutput mencari publication di katalog per LSN perubahan ("publication does not exist"), dan restart mengulang galat yang sama. Probe kini memeriksanya (temuan 24).
3. **`arus stop` tanpa `--savepoints` gagal.** Endpoint stop Flink membaca `savepoint-dir` dari konfigurasi cluster, bukan dari job. `deploy` kini menyimpan direktori savepoint di parameter job `arus.savepoints`, dan `stop` membacanya lewat `/jobs/:id/config`.
4. Secret di pipeline yang dijalankan di cluster di-resolve di task manager, jadi variabel lingkungannya harus ada di sana (`E2E_DB_PASSWORD` di compose). Container yang dibuat sebelum variabel itu ada menggagalkan committer JDBC; `e2e.sh` membuat ulang container lewat `compose up`.
5. `TEXT` MySQL (65.535 byte) tidak menerima `STRING` tanpa batas; validate menolaknya dengan benar. Fixture memakai `LONGTEXT`.
6. commons-lang3 disamakan ke 3.17 di parent POM (temuan M1.4 no. 5: `Range.of` dari commons-text milik Calcite).
7. **Perbaikan keamanan plugin dan deploy.**
   - *Path traversal saat instalasi.* Nama file plugin terpasang dibentuk dari id dan versi descriptor. Keduanya kini dicek ketat sebelum menjadi nama file (`Descriptor.jarFileName`): id `namespace.nama` huruf kecil, versi `MAJOR.MINOR.PATCH[-pre.release]` tanpa nol di depan. `arus plugin check` melaporkan versi yang tidak sesuai sebagai ERROR. Direktori instalasi di-resolve ke path aslinya; target yang sudah dinormalisasi, juga file `.sha256`-nya, harus anak langsung direktori itu dan bukan symlink atau selain file biasa.
   - *Cek referensi JAR plugin dengan ASM.* Sebelumnya hanya entri `CONSTANT_Class` yang dibaca, sehingga kelas yang disebut di descriptor field/method, signature generik, anotasi (tipe, enum, nilai kelas, anotasi bertingkat), type annotation, variabel lokal, frame, blok catch, atau bootstrap method `invokedynamic`/dynamic constant beserta argumennya lolos tanpa dicek. `ClassReferences` kini membaca semuanya. Class file yang tidak bisa dibaca menjadi ERROR, bukan dilewati.
   - *URI `--checkpoints`, `--savepoints`, `--restore`.* Diparse dengan `java.net.URI` dan skemanya diidentifikasi secara eksplisit. Tanpa skema berarti path lokal (dibuat absolut dan dinormalisasi; satu huruf sebelum `:` dianggap drive Windows). `file:` harus path absolut tanpa host. Skema remote (s3, gs, hdfs, abfs, oss, dan sejenisnya) wajib punya authority. Skema lain, URI opaque, query, fragment, dan `..` yang keluar dari root ditolak. Sebelumnya `s4://...` diam-diam menjadi path lokal relatif. Deploy memberi tahu bila lokasinya path lokal, karena cluster harus melihat path yang sama.
8. **Defect terkonfirmasi: constraint UNIQUE dan foreign key di target menghentikan replikasi.** Sink JDBC menulis per baris. Perubahan satu checkpoint dan satu subtask sink masuk satu transaksi, tanpa urutan tertentu antarbaris. Perubahan baris yang di-hash ke subtask berbeda masuk transaksi berbeda. Transaksi sumber yang konsisten secara utuh bisa melewati keadaan antara yang ditolak constraint target. Commit gagal, job restore lalu meng-commit perubahan yang sama lagi, dan setelah lima kali restart job berhenti. Target tertinggal di keadaan terakhir yang berhasil di-commit. `TargetConstraintsE2ETest`:
   - dua baris bertukar nilai UNIQUE dalam satu transaksi, satu subtask sink: `unique_violation` di setiap percobaan;
   - satu baris melepas nilai UNIQUE dan baris lain mengambilnya, dua subtask sink: `unique_violation`;
   - tabel induk dan anak dengan FK, dua subtask sink: `foreign_key_violation` sudah di snapshot, target kosong;
   - induk dan anak, satu subtask sink: konvergen, baik tabel induk maupun anak didaftar lebih dulu. Ini belum bukti aman: chunk tabel berbeda bisa jatuh di checkpoint berbeda.

   **Ditangani sebagian: validate dan probe kini membaca constraint target** (`TargetConstraints`, lewat `DatabaseMetaData`; status deferred unique PostgreSQL dari `pg_constraint`). SPI `SinkPlugin` mendapat `acceptsSchema(config, schema, parallelism)` (method default, plugin lama tetap jalan), supaya sink tahu parallelism-nya.
   - FK antar dua tabel yang direplikasi dengan parallelism sink lebih dari 1: ERROR, pipeline tidak dimulai.
   - FK antar tabel yang direplikasi dengan satu subtask, FK ke tabel di luar pipeline, dan FK tabel lain ke tabel yang direplikasi (tanpa `ON DELETE CASCADE`/`SET NULL`, dengan `on_delete: delete`): peringatan.
   - UNIQUE selain primary key: peringatan, kecuali `DEFERRABLE INITIALLY DEFERRED` dengan parallelism sink 1 (`deferredUniqueSwapInOneSubtaskConverges` membuktikan kombinasi itu konvergen untuk tukar dan pindah nilai). Di MySQL sarannya melepas constraint.
   - Probe menampilkan semuanya sebagai WARN per tabel.

   Uji tukar dan pindah nilai UNIQUE tanpa deferred di `write_mode: upsert` tetap merah dan jalan dengan `-De2e.knownDefects=true`: validate hanya memperingatkan, karena banyak tabel tidak pernah memindah nilai unik.

   **Sink `write_mode: ordered`.** Writer menyimpan setiap perubahan sesuai urutan tibanya, bukan hanya perubahan terakhir per baris. Dengan satu subtask sink, urutan itu adalah urutan commit sumber. Committer menjalankannya berurutan: perubahan berturut-turut dengan statement yang sama menjadi satu batch, dan batch dijalankan sebelum statement lain masuk. Target melewati keadaan yang sama dengan sumber, sehingga constraint yang juga ditegakkan sumber (tanpa deferred) terpenuhi di setiap statement. Syarat dan harganya:
   - parallelism sink harus 1 (validate: ERROR bila lebih);
   - memori sebanding dengan jumlah perubahan dalam satu interval, bukan jumlah baris berbeda;
   - commit ulang sesudah restore tidak boleh memutar ulang urutan: "insert a = x, a menjadi z, insert b = x" yang diputar ulang di atas hasilnya sendiri menyisipkan a = x saat b memegang x. Karena itu setiap committable membawa id (serializer committable versi 3), dan committer mencatatnya di `commit_table` (bawaan `arus_commits`, dibuat sink bila belum ada) dalam transaksi yang sama. Committable yang sudah tercatat dilewati (metrik `arus_sink_committables_skipped_total`). Catatan lebih tua dari 30 hari dihapus;
   - snapshot tetap berisiko: chunk dibaca pada saat berbeda, sehingga nilai yang berpindah antarbaris selama snapshot bisa ditolak. Validate tetap memperingatkan UNIQUE dan FK, dengan pesan untuk mode ini.

   `orderedModeAppliesUniqueSwapsAndMoves` (tukar lewat nilai sementara dan 20 perpindahan, sumber dan target sama-sama UNIQUE) konvergen. `orderedModeSkipsACommittableAppliedBeforeTheRestore` membunuh job sesudah commit dan sebelum checkpoint berikutnya (interval 30 detik); job yang di-restore mencatat committable 3 perubahan itu "applied before the restore; skipped", tanpa `unique_violation`. Swap dalam satu statement (`UPDATE ... SET email = CASE ...`) tetap ditolak bila sumber tidak punya constraint yang sama; mode ini tidak menolong untuk constraint yang hanya ada di target.

   **Sink `foreign_keys: ignore`.** Session sink mematikan pengecekan FK: `SET SESSION foreign_key_checks = 0` di MySQL, `SET session_replication_role = replica` di PostgreSQL. Yang kedua butuh superuser atau `GRANT SET ON PARAMETER session_replication_role` (PostgreSQL 15+), dan juga mematikan trigger serta aksi FK berantai untuk tulisan sink (validate memperingatkannya). Validate dan probe mencoba perintahnya dalam transaksi yang di-rollback; bila ditolak, validate ERROR. Dengan opsi ini aturan FK tidak dilaporkan. `foreignKeysIgnoredAcrossSubtasksConverge`: induk dan anak dengan dua subtask sink konvergen, snapshot termasuk.
9. **TRUNCATE di sumber diabaikan diam-diam.** Debezium membuang event truncate secara bawaan, jadi target tetap menyimpan baris yang sudah tidak ada di sumber. Kini source `cdc-postgres` meminta event truncate (`truncate.handling.mode: include`, operasi `truncate` di `operations`, bawaan ikut). SPI mendapat `ArusRecord.Op.TRUNCATE`: tanpa baris, nilai NULL semua, `recordId` = nama tabel. Transform dan perlindungan meneruskannya apa adanya. Sink JDBC memutuskan lewat `on_truncate`:
   - `fail` (bawaan): pipeline berhenti dengan status baru `TRUNCATED`, kode keluar 5, bukan diam-diam menyimpang;
   - `delete`: semua baris tabel dihapus seperti `on_delete` menghapus satu baris (`DELETE FROM`, atau mengisi kolom soft delete), dalam transaksi yang sama dengan perubahan lain. Truncate dijalankan sesudah perubahan sebelumnya dan sebelum perubahan sesudahnya. Di `write_mode: upsert` writer membuang perubahan tabel itu yang masih tertunda. Butuh parallelism sink 1 (validate: ERROR). `DELETE` dipilih, bukan `TRUNCATE`, karena `TRUNCATE` di MySQL melakukan commit implisit dan di PostgreSQL ditolak bila ada FK yang merujuk tabel itu;
   - `ignore`: perilaku lama.

   Ini mengubah perilaku pipeline yang sudah ada: truncate yang dulu diabaikan kini menghentikan pipeline sampai `on_truncate` dipilih.
10. **`arus-job.jar` bisa basi pada build inkremental.** Shade di `arus-job` menggantikan artifact utama. Bila kelas modul itu tidak berubah, maven-jar-plugin tidak membuat ulang JAR, shade membaca JAR hasil shade sebelumnya, dan salinan lama kelas engine di dalamnya menang atas dependency yang baru dibangun. Ketahuan karena `DeployE2ETest` gagal sesudah `ArusRecord.Op.TRUNCATE` ditambahkan: cluster menjalankan SPI lama ("enum constant TRUNCATE does not exist"), padahal `arus.jar` sudah baru. Kini `maven-jar-plugin` di `arus-job` memakai `forceCreation`. Pelajaran untuk deploy: SPI di cluster ikut job (`arus-job.jar` sebagai user JAR), jadi konstanta enum baru di SPI butuh job dan plugin dari build yang sama.
11. **`arus run` yang di-kill meninggalkan JAR RPC Flink (sekitar 20 MB) di `/tmp`.** Flink mengekstrak RPC system ke `io.tmp.dirs` setiap kali cluster lokal mulai dan baru menghapusnya saat cluster ditutup. Di tmpfs, sisa dari proses yang di-kill memenuhi memori (sebelumnya dibersihkan manual di antara run e2e). Kini setiap `arus run` memakai `io.tmp.dirs` sendiri, `<java.io.tmpdir>/arus-run-<pid>`. Saat mulai, direktori proses yang sudah tidak hidup dihapus, dan exit normal menghapus direktorinya sendiri.
12. **Memori sink tidak terbatas saat snapshot tabel besar.** Writer JDBC menahan semua perubahan satu interval checkpoint di heap, lalu menyimpannya sebagai committable di checkpoint. Saat snapshot, itu semua baris yang dibaca dalam satu interval. Kini `max_buffered_rows` (bawaan 100.000 per subtask) membatasinya. Buffer yang penuh ditulis sebagai batch ke `spill_table` (bawaan `arus_spill`, dibuat sink bila belum ada) dalam bentuk wire, jadi field terlindungi tetap terlindungi. Committable hanya menyebut batch-nya. Sesudah checkpoint selesai, committer menerapkan batch berurutan, lalu sisa buffer, dan menghapus batch dalam transaksi yang sama. Tabel tujuan tetap tidak pernah mendahului state yang di-restore. Committable yang semua batch-nya sudah hilang dianggap sudah diterapkan sebelum restore dan dilewati. Batch dari checkpoint yang tidak selesai dihapus sesudah 30 hari. Format committable naik ke versi 4, dan committable versi 3 tetap terbaca.

   Uji beban `LoadE2ETest`: tabel 50 kolom (teks, varchar, integer, bigint, numeric, timestamptz, date, boolean), dengan update, delete, dan insert selama snapshot. Kecil secara bawaan (60.000 baris, termasuk kill -9 sesudah ada batch yang di-spill; sejak temuan 19 200.000 baris dengan checkpoint 2 detik, karena 60.000 baris kini terbaca habis sebelum checkpoint pertama dan kill tidak lagi jatuh di tengah snapshot) supaya ikut `e2e.sh`. Hasil di laptop pengembang (16 core, 12 GB RAM, sumber dan target di satu PostgreSQL dalam Docker), 2 juta baris (1,27 GB), parallelism 2, interval checkpoint 10 detik:

   | Run | Heap | Hasil | Throughput | Catatan |
   |---|---|---|---|---|
   | `max_buffered_rows: 0` | 512 MB | OutOfMemoryError sekitar 22 detik sesudah mulai | — | perilaku lama |
   | `max_buffered_rows: 20000` | 512 MB | target sama dengan sumber (jumlah baris dan checksum semua kolom) | 8.600 baris/detik (232 detik) | 87% baris di-spill; checkpoint terbesar 22 MB |
   | sama, dengan kill -9 lalu restore | 512 MB | sama, tanpa batch yatim tersisa | 7.000 baris/detik (285 detik) | |
   | `max_buffered_rows: 0`, interval 3 detik | 2,5 GB | sama | 10.800 baris/detik (185 detik) | puncak heap 2,49 GB, hampir habis |

   Spill membuat heap 512 MB cukup dengan biaya sekitar 20% throughput. Throughput mutlaknya rendah (5–7 MB/detik). Penyebabnya belum diukur. Dugaan: sumber dan target berbagi satu PostgreSQL, upsert 50 kolom, dan commit yang menahan task selama transaksinya berjalan. Dengan laju ini, 500 GB (sekitar 500 juta baris 1 KB) butuh belasan jam. Slot menahan WAL sampai 4,3 GB selama run 2 juta baris, karena WAL tulisan target ikut terhitung (satu cluster).
13. **Progres snapshot tidak terlihat.** Sebelumnya hanya ada jumlah baris yang ditulis sink, tanpa total, sehingga snapshot yang berjalan berjam-jam tidak bisa dibaca persennya.
   - Kini enumerator `arus.cdc-postgres` dibungkus (`MeteredSource.Tracked`). Semua panggilan diteruskan tanpa diubah. State enumerator dari checkpoint yang sudah selesai dan dari restore diteruskan ke `SnapshotTracker`.
   - Progres adalah chunk selesai dibagi chunk tabel (§5.6 "Progres snapshot"). Untuk tabel yang belum selesai dibagi, totalnya ditaksir dari `reltuples`.
   - Metriknya `arus_snapshot_*` di JobManager. CLI membacanya lewat REST API Flink, `jm-operator-metrics`, baik untuk MiniCluster lokal (REST di loopback, port bebas) maupun cluster (`arus status`).
   - Event `arus.snapshot.progress` dan `arus.snapshot.completed` ditulis ke stdout, dan dengan `--events FILE` sebagai baris JSON dalam amplop §11.2. Event monitor slot kini lewat jalur yang sama.
   - Ditemukan saat uji: reporter Flink mengganti titik di nama tabel menjadi `_`, jadi CLI memetakan nama balik memakai daftar tabel pipeline.
   - Ditemukan saat uji: field `transient` dengan nilai awal -1 menjadi 0 setelah deserialisasi di JobManager, sehingga ETA dihitung sejak epoch. Unit test sekarang mengujinya lewat serialisasi.
   - `LoadE2ETest` memeriksa bahwa:
     - persen tidak pernah mundur, juga melewati kill -9 dan restore;
     - ada ETA;
     - `completed` datang sekali dengan semua chunk selesai;
     - gauge Prometheus menunjukkan 100.
   - Run 2 juta baris (100 chunk, interval checkpoint 10 detik, kill -9 pada 43%, sekitar 4,5 menit):
     - event muncul setiap ±5% dan tidak pernah mundur;
     - sebelum kill, pada 8% ETA-nya 140 detik, dan sisa waktu yang sebenarnya sekitar 135 detik ditambah jeda kill dan restore;
     - sesudah restore, ETA belum diketahui pada bacaan pertama, lalu terlalu besar sekali (463 detik) karena run baru mulai lambat, lalu menyatu: pada 65% ETA-nya 91 detik, sebenarnya 72 detik.
   - `DeployE2ETest` memeriksa `arus status` di cluster, termasuk job yang di-restore dari savepoint setelah snapshot selesai (100%, jumlah chunk tidak lagi diketahui).
14. **`CREATE TABLE IF NOT EXISTS` tidak aman terhadap start bersamaan.** Dua pipeline dengan target yang sama dan mulai bersamaan saling bertabrakan saat membuat `arus_spill`. Yang kalah gagal start dengan `duplicate key value violates unique constraint "pg_type_typname_nsp_index"`. Ini terlihat di `OperationsE2ETest.schemaChangesAtTheSource`. `arus_commits` (`write_mode: ordered`) punya celah yang sama.
   - Reproduksi: 8 koneksi membuat tabel yang sama serentak, 20 putaran. Hasilnya 140 dari 160 gagal.
   - Kini kedua tabel dibuat lewat `createIfAbsent`. Bila terjadi bentrokan (SQLSTATE `23505`/`42P07`, MySQL 1050), perintahnya diulang sekali. Hasil reproduksi yang sama: 0 dari 160 gagal.
15. **Setelan connector yang salah tulis diabaikan diam-diam.** Hanya kunci tingkat atas pipeline yang diperiksa. `DeployE2ETest` menulis `snapshot: { chunk_size: 2000 }`, padahal `chunk_size` adalah kunci source, sehingga uji itu sebenarnya memakai chunk bawaan 8096.
   - Kini compiler memeriksa `config_schema` descriptor (§5.7). Kedua plugin bawaan mendaftar semua kuncinya dengan `additionalProperties: false`.
   - Kunci asing, tipe yang salah, dan nilai di bawah minimum menjadi ERROR dengan saran kunci terdekat.
   - `DeployE2ETest` diperbaiki.
16. **`arus.properties`.** Opsi CLI dan default setelan connector per instalasi (§5.7).
   - `LoadE2ETest` mengambil `chunk_size`, `max_buffered_rows`, dan opsi progres dari file itu.
   - Bukti bahwa nilainya terpakai: ada baris yang di-spill, dan jumlah chunk sesuai `chunk_size` dari file.
17. **Throughput snapshot dan WAL slot, diukur.** Dugaan di temuan no. 12 diuji dengan `LoadE2ETest` dan saklar baru: `-Dload.targetPort=55512` menaruh `ld_dst` di PostgreSQL kedua (`docker compose --profile load`, service `postgres-target`), `-Dload.jfr=FILE` merekam proses pipeline dengan Java Flight Recorder, `-Dload.urlParams` menambah parameter URL sink. Metrik busy/backpressure per task diambil dari REST Flink setiap 5 detik. Mesin sama (16 core), 1 juta baris 50 kolom (634 MB), parallelism 2, checkpoint 10 detik, tanpa kill:

   | Varian | Throughput | Catatan |
   |---|---|---|
   | target terpisah, `max_buffered_rows: 20000`, heap 512 MB | 10.100 baris/detik | acuan; 2 juta baris: 8.800 baris/detik |
   | + `reWriteBatchedInserts=true` | 10.060 | tidak berpengaruh |
   | `max_buffered_rows: 0`, heap 2,5 GB (tanpa spill) | 10.400 | spill bukan penyebab utama |
   | writer dan committer di task terpisah (`disableChaining`) | 10.900 | **ditolak**: committable berisi buffer, jadi buffer ada dua salinan di heap; run dengan JFR OOM di 512 MB |
   | parallelism 4, heap 2 GB | 10.900 | parallelism 4 dengan heap 512 MB: OOM |
   | eksperimen: source 2 subtask (`parallelism.max` dinaikkan, tidak di-commit) | 11.600 | committer jadi task paling sibuk |

   Kapasitas PostgreSQL target sendiri jauh di atas itu: `INSERT … SELECT` 1 juta baris yang sama 77.000 baris/detik, `COPY` biner dari klien 111.000 baris/detik.

   Temuan:
   - **WAL slot**: 4,3 GB di temuan no. 12 hampir seluruhnya WAL tulisan target (spill dan upsert) di cluster yang sama. Dengan target terpisah, slot menahan 150 MB untuk 1 juta baris dan 547 MB untuk 2 juta baris. Itu WAL perubahan yang dibuat uji di sumber selama snapshot berjalan, tidak ikut volume snapshot. Target di cluster yang sama dengan sumber tetap didukung, tetapi WAL-nya ikut ditahan slot selama snapshot. Itu perlu masuk perhitungan disk.
   - **Bukan pembatas**: PostgreSQL target, spill, `reWriteBatchedInserts`, CPU (JVM rata-rata 1,3 core dari 16).
   - **Pembatasnya jalur tulis sink.** Profil JFR thread sink (writer dan committer satu thread) untuk 2 juta baris (227 detik):
     - menunggu balasan `executeBatch` upsert 44 detik;
     - menulis spill 28 detik;
     - CPU terbanyak di `bind` (konversi `numeric` dan timestamp di pgjdbc), lalu serialisasi wire untuk spill dan committable.
   - **Commit memblokir writer.** Commit berjalan di thread task itu sesudah checkpoint selesai, jadi selama transaksi berjalan writer tidak menerima baris dan source kena backpressure (46–68% waktu). Menambah parallelism tidak menolong, karena tiap committer menulis baris per baris lewat extended protocol.
   - **Memori.** `max_buffered_rows` berlaku per subtask sink. Heap perlu sekitar parallelism × `max_buffered_rows` × ukuran baris di memori, ditambah bawaan Flink.
   - **500 GB.** Dengan 5–6 MB/detik, 500 GB butuh sekitar 1 hari.

   Langkah berikut yang menjanjikan (belum dikerjakan):
   1. Jalur bulk untuk baris snapshot di PostgreSQL: `COPY` biner ke tabel staging, lalu `INSERT … SELECT … ON CONFLICT`, dalam transaksi commit yang sama. Plafon target yang diukur sekitar 10× laju sekarang.
   2. Sesudah itu, snapshot paralel di source. Flink CDC membagi chunk ke beberapa reader, dan stream split baru diberikan sesudah checkpoint yang menyusul selesainya semua chunk, sehingga urutan per key tetap terjaga. Kapabilitas `ordering: global` dan `parallelism.max: 1` harus dipisah antara fase snapshot dan fase stream, dan aturan FK (temuan no. 8) perlu ditinjau ulang.
18. **Jalur COPY di sink PostgreSQL (`bulk_write: copy`, bawaan).** Langkah no. 1 dari temuan 17 (§5.8 "Tulis bulk").
   - Upsert satu tabel dikumpulkan sampai 5.000 baris atau sampai titik flush jalur lama, lalu ditulis dengan `COPY` teks ke tabel temp `arus_stage_<n>` dan `INSERT … SELECT DISTINCT ON (key) … ON CONFLICT`, dalam transaksi commit yang sama.
   - Kurang dari 200 upsert tetap di-bind baris per baris. Metrik baru `arus_sink_copied_rows_total`.
   - `PgCopyTest` menulis data yang sama lewat COPY dan lewat batch ke dua tabel, lalu membandingkan keduanya dengan `EXCEPT`. Datanya memuat NULL, tab/newline/backslash/emoji, bytea, jsonb, uuid, NaN/Infinity, tanggal BC dan `infinity`, update berulang di `write_mode: ordered`, serta delete di tengahnya. Hasilnya identik. Uji juga memastikan 2.800 upsert lewat COPY dan 2 lewat bind.

   Hasil ukur (target terpisah, `max_buffered_rows: 20000`, parallelism 2, checkpoint 10 detik):

   | Run | `batch` | `copy` |
   |---|---|---|
   | 2 juta baris, ujung ke ujung | 9.533 baris/detik | 9.975 baris/detik |
   | task sink sibuk (rata-rata busyTime) | sekitar 45% | 28% |

   Sink jadi jauh lebih ringan, tetapi throughput ujung ke ujung hanya naik sekitar 5%. Pembatasnya kini rantai source:
   - Task source idle 54% menunggu fetcher Flink CDC, dan fetcher menunggu `ChangeEventQueue` Debezium.
   - Tidak ada thread yang jenuh: snapshot reader 30% satu core, task source 20%, sink 13%.
   - PostgreSQL sumber sanggup membaca 200.000 baris tabel itu dalam 0,9 detik.
   - Eksperimen (tidak di-commit): source 2 atau 4 subtask dengan COPY menghasilkan 12.300–12.600 baris/detik. Antrian Debezium lebih besar (`max.batch.size` 10240, `max.queue.size` 40960, `poll.interval.ms` 50) menghasilkan 11.500–13.300, masih dalam derau.
   - Fase snapshot sendiri (dari event progres) memakan 193 dari 210 detik run 2 juta baris, jadi angka di atas bukan efek overhead start atau checkpoint terakhir.

   (Satu penyebabnya, jeda 500 ms per chunk, ada di temuan 19.) Pembatas global di sekitar 10–12 ribu baris/detik ini belum ditemukan. Polanya: tidak berubah dengan jumlah reader, spill, target terpisah, atau interval checkpoint. Calon berikutnya untuk diukur: konversi Debezium per chunk (task context baru per chunk, terlihat dari peringatan `slot.drop.on.stop` yang muncul setiap chunk), dan `SELECT count(*)` tiap detik yang dijalankan uji beban sendiri di target.

19. **Pembatas source di temuan 18: jeda 500 ms setiap chunk snapshot.** Dicari dengan rekaman JFR tanpa ambang (`-Dload.jfrSettings=FILE.jfc`; ambang bawaan profil menyembunyikan tunggu di bawah 20 ms).
   - Flink CDC baru tahu satu chunk selesai ketika `ChangeEventQueue.poll()` Debezium kembali. `poll()` menunggu sampai `max.batch.size` (2048) event terkumpul atau `poll.interval.ms` (bawaan 500 ms) habis. Sisa terakhir setiap chunk selalu kurang dari 2048, jadi setiap chunk diakhiri tunggu penuh 500 ms. Di timeline JFR, chunk 20.000 baris dibaca sekitar 0,55 detik, lalu diam 0,5 detik sebelum split berikut diminta.
   - Plugin `cdc-postgres` kini memasang `poll.interval.ms: 20`. Batch saat ramai tetap 2048; saat stream sepi fetcher bangun 50 kali per detik, biayanya tidak terukur. Rekaman sesudahnya: semua tunggu poll bertimeout 20 ms.
   - `LoadE2ETest` kini juga mencetak laju snapshot tunak: chunk yang ter-commit per detik antara event progres pertama dan terakhir yang di antara 0 dan 100%. Laju ujung ke ujung uji 1 juta baris ikut menghitung biaya tetap sekitar 20–25 detik (start JVM dan Flink, checkpoint terakhir, checksum uji), sehingga lebih rendah dari laju snapshot sebenarnya.

   Hasil ukur (1 juta baris, target terpisah, `bulk_write: copy`, `max_buffered_rows` 5000, parallelism 2, checkpoint 10 detik), tiga pasang run diselang-seling dengan build yang sama:

   | `poll.interval.ms` | ujung ke ujung | laju snapshot tunak |
   |---|---|---|
   | 500 (lama) | 11.746 / 10.657 / 10.530, rata-rata 10.978 baris/detik | 15.058 / 15.445 / 12.978, rata-rata 14.494 |
   | 20 | 12.223 / 14.476 / 11.533, rata-rata 12.744 baris/detik | 15.125 / 19.260 / 15.130, rata-rata 16.505 |

   Naik sekitar 16% ujung ke ujung dan 14% tunak; ketiga pasangan berpihak ke 20 ms. Derau antar run besar (±15%), jadi angka satu run tidak cukup untuk membandingkan varian. Eksperimen satu run di temuan 18 (source 2 atau 4 subtask, antrian Debezium besar) karenanya belum membedakan apa pun.

   Yang tersisa sesudah jeda hilang: tidak ada thread yang jenuh (snapshot reader sekitar 47% satu core, task source 20%, tiap subtask sink 14% CPU ditambah sekitar 30% menunggu PostgreSQL target untuk spill dan COPY). Pipeline saling menahan: commit dan spill berjalan di thread task sink, dan selama itu source tertahan backpressure. Buffer jaringan Flink yang lebih besar (16 buffer per channel, 64 floating, 128 MB) tidak mengubah apa pun (13.101 baris/detik, satu run). Langkah berikutnya yang menjanjikan tetap snapshot paralel di source (temuan 17, langkah 2): satu reader menghasilkan sekitar 36.000 baris/detik saat aktif, jadi pembatasnya kini cara pipeline bergantian menunggu, bukan satu komponen.

20. **Metaspace task manager dan job manager bocor setiap job.** Di cluster uji, task manager mati dengan `OutOfMemoryError: Metaspace` sesudah 6 sampai 18 jam pemakaian `e2e.sh`. Setiap job memuat `arus-job.jar` dan plugin di classloader baru (`ChildFirstClassLoader`), dan sesudah job berakhir tidak satu pun kelasnya di-unload. Sesudah satu `DeployE2ETest` dan full GC, task manager masih menahan 2 classloader (masing-masing sekitar 6.000 kelas) tanpa job yang berjalan; job manager juga 2.
   - Penahannya dicari di heap dump kedua proses (`jcmd GC.heap_dump`, image Flink hanya berisi JRE, jadi `jcmd` disalin dari JDK host), dengan penelusuran jalur terkuat dari GC root ke setiap classloader. Referensi weak, soft, dan phantom diabaikan.
   - Penahan yang ditemukan:
     - thread `mysql-cj-abandoned-connection-cleanup` dari Connector/J di plugin jdbc, juga untuk target PostgreSQL, karena driver MySQL dimuat bersama `Drivers`, dan lewat file service `java.sql.Driver` pada pemakaian pertama `DriverManager` di proses itu;
     - pool Hikari Flink CDC di singleton statis `JdbcConnectionPools`, dengan thread housekeeper-nya. Koneksi pool yang terbuka juga membuat thread `PostgreSQL-JDBC-Cleaner` pgjdbc tetap hidup;
     - driver yang tertinggal di `DriverManager`: PostgreSQL ter-relokasi milik cdc-postgres (Debezium memakai `DriverManager`) dan `org.apache.calcite.jdbc.Driver` dari `arus-job.jar` (Calcite dipakai mesin ekspresi). `DriverManager` juga meng-inisialisasi kelas driver terdaftar di classloader job berikutnya saat memeriksa izin, jadi rantainya berlanjut dari job ke job.
   - Perbaikan:
     - cdc-postgres (`JobRelease`): hook pelepasan classloader di reader, dan `close()` enumerator di job manager, menutup pool Flink CDC dan mencabut semua driver classloader itu. Driver PostgreSQL didaftarkan ulang setiap kali reader atau enumerator dibuat, untuk failover.
     - jdbc: driver MySQL baru dimuat pada URL MySQL pertama, dengan thread cleanup Connector/J dimatikan (`com.mysql.cj.disableAbandonedConnectionCleanup`, ter-relokasi bersama driver; plugin selalu menutup koneksinya sendiri). File service `java.sql.Driver` dibuang dari JAR plugin. Writer memasang hook yang mencabut driver classloader itu, termasuk Calcite.
     - Aturannya untuk penulis plugin ada di spesifikasi §5.7.
   - Bukti:
     - `ClassLoaderLeakE2ETest` meng-upgrade satu pipeline 30 kali lewat savepoint di cluster (setiap versi job baru) dan memeriksa bahwa task manager tetap proses yang sama dan target sama dengan sumber setiap versi. Dengan kode lama, task manager yang baru di-restart mati karena Metaspace pada job ke-19.
     - Sesudah perbaikan dan 20 job: full GC menyisakan 0 classloader job di task manager dan 1 di job manager, yang hanya dijangkau lewat referensi lemah. Metaspace turun ke sekitar 62 MB di kedua proses (sebelumnya 239 MB dan 166 MB, tanpa satu kelas pun di-unload).
     - `JobReleaseTest`: release mencabut driver dari `DriverManager`, dan pendaftaran ulang membuat `DriverManager` kembali menemukannya.
   - `LoadE2ETest` ukuran bawaan sempat gagal di suite yang sama, bukan karena perbaikan ini: sesudah temuan 19, 60.000 baris terbaca habis sebelum checkpoint pertama, sehingga kill di tengah snapshot tidak pernah terjadi dan uji menunggu sampai batas waktu. Kini bawaannya 200.000 baris dengan checkpoint 2 detik (kill jatuh di 65.000–73.000 baris, tiga run), dan uji langsung gagal dengan pesan jelas bila snapshot selesai sebelum kill.
   - Catatan: G1 baru meng-unload kelas saat metaspace mendekati ambangnya. Metrik `Status.JVM.Memory.Metaspace.Used` dari REST tetap naik dari job ke job meski tidak ada kebocoran; yang menentukan adalah jumlah classloader sesudah GC.

21. **SQL Server sebagai source dan sink.** Plugin baru `arus.cdc-sqlserver` (Flink CDC `SqlServerIncrementalSource`, Debezium 1.9) dan dialek `SQLSERVER` di `arus.jdbc`. Kelas yang sama-sama dipakai kedua source CDC (`RecordConverter`, `MeteredSource`, `SnapshotTracker`, `SnapshotProgress`, `ColumnTypes`) dipindah ke modul `connectors/cdc-common`. Modul itu di-shade ke dalam setiap plugin di bawah prefix plugin masing-masing. Posisi event kini lewat antarmuka `Positions`: LSN WAL di PostgreSQL, serta `commit_lsn` + `change_lsn` + `event_serial_no` di SQL Server.
   - Source:
     - `probe` memeriksa CDC aktif di database, setiap tabel punya capture instance yang merekam semua kolomnya dan bisa dibaca user (gating role), Agent memindai log dalam 60 detik terakhir, serta retention job cleanup.
     - Monitor `capture_lag` membaca `sys.dm_cdc_log_scan_sessions`. Sesi pindai kosong juga tercatat, jadi `seconds_since_scan` naik hanya bila Agent berhenti.
     - `truncate` ditolak `validate`, karena SQL Server menolak `TRUNCATE TABLE` pada tabel yang di-capture.
     - Koneksi terenkripsi secara bawaan, dan sertifikat diperiksa.
   - Celah karena cleanup:
     - Job cleanup menghapus change row dan `cdc.lsn_time_mapping` di bawah low watermark. Restore dengan posisi di bawah `MIN(start_lsn)` mapping itu, atau dengan mapping kosong, berhenti dengan `SOURCE_LOST` (`CheckingDialect`, sebelum stream split dibaca).
     - Aturan ini konservatif. Batas bawah itu milik database, bukan milik tabel, jadi pipeline yang tabelnya sepi lebih lama dari retention bisa dihentikan walau tidak ada yang hilang.
     - Defect filter snapshot milik PostgreSQL (temuan 2) tidak berlaku di sini, karena posisi SQL Server adalah LSN commit. Chunk yang setengah ter-commit tetap kena; diperbaiki di temuan 22.
   - Sink:
     - Upsert memakai `MERGE ... WITH (HOLDLOCK)`. `createIfAbsent`, `LIMIT`, `ADD COLUMN`, tipe biner, dan skema bawaan kini menjadi hook dialek.
     - Panjang `nvarchar(n)` dihitung n/2 karakter, dan `varchar` hanya diterima dengan collation UTF-8 (n/4). `datetime` dibaca sebagai TIMESTAMP(2), karena presisinya 1/300 detik.
     - `foreign_keys: ignore` ditolak, karena SQL Server tidak punya setelan per sesi untuk itu. `bulk_write: copy` hanya untuk PostgreSQL.
     - Kode galat vendor dipetakan: 515, 547, 2601/2627, 2628/8152, 8115.
   - Test kit: service `sqlserver` (SQL Server 2022 Developer, `--profile sqlserver`, port 55513, Agent menyala).
   - `SqlServerE2ETest`, tiga uji, hijau:
     - SQL Server → PostgreSQL: 20.000 order dan 40.000 item. Pipeline di-kill -9 sesudah checkpoint pertama, lalu di-restore sementara workload terus insert, update ganda dalam satu transaksi, dan delete. Hasilnya sama persis sesudah sekitar 1.150 transaksi, dengan `probe` dan `monitor` exit 0.
     - PostgreSQL → SQL Server dengan `write_mode: ordered` dan `max_buffered_rows: 300` (spill), termasuk key yang dihapus lalu dimasukkan lagi dalam satu transaksi. `validate` menolak target yang memotong decimal, nvarchar, offset waktu, dan varchar non-UTF-8, serta `foreign_keys: ignore`.
     - Restore sesudah cleanup dengan retention 1 menit berhenti dengan exit 4.
   - Kolom baru di source SQL Server butuh capture instance baru. Dengan `schema_change: evolve`, pipeline berhenti dengan `SCHEMA_EVOLVED`, menambah kolom di tujuan, lalu melanjutkan (dijalankan di tutorial bagian 9.2).

22. **Delete hilang bila checkpoint jatuh di tengah chunk snapshot.** Ditemukan saat regresi temuan 21. `ReplicationE2ETest` sekali gagal: target MySQL berisi 2 baris yang sudah dihapus di sumber, sedangkan target PostgreSQL dari sumber yang sama benar. Saat kill, target MySQL baru berisi 77 baris dari chunk pertama.
   - Mekanisme (Flink CDC 3.4, dibaca dari kodenya):
     1. `SourceReaderBase` memancarkan satu record per `pollNext`, dan checkpoint jatuh di antara panggilan itu. Baris chunk yang sudah dipancarkan ikut ter-commit di sink bersama checkpoint tersebut.
     2. `IncrementalSourceReader.snapshotState` menyimpan chunk itu sebagai belum dibaca, karena high watermark-nya belum diproses. Sesudah restore, chunk dibaca ulang dengan watermark baru. Dengan `skipSnapshotBackfill`, HW = LW.
     3. Baris yang dihapus di antara kedua pembacaan tidak ada di pembacaan kedua, dan delete-nya tidak diulang:
        - PostgreSQL: stream mulai dari watermark chunk tertua (`HybridSplitAssigner.createStreamSplit`). Bila chunk yang dibaca ulang adalah chunk tertua, delete ada di bawah posisi awal stream.
        - SQL Server: filter snapshot di stream reader juga membuang perubahan di bawah watermark chunk, untuk chunk mana pun.
     4. Akibatnya baris itu tertinggal di target selamanya. Update tidak terpengaruh, karena pembacaan ulang membawa nilai barunya.
   - Reproduksi yang pasti: `CdcEdgeCasesE2ETest.deleteAfterACheckpointInTheMiddleOfAChunk` dan varian SQL Server di `SqlServerE2ETest`.
     - Satu chunk 150.000 baris, `max_buffered_rows: 500` supaya emisi berlangsung beberapa detik, dan checkpoint 1 detik.
     - Pipeline di-kill begitu checkpoint pertama meng-commit baris. Sesudah itu baris yang sudah ada di target dihapus di sumber, sebagian lain di-update, lalu pipeline di-restore.
     - Varian SQL Server menunggu Agent men-capture perubahan sebelum restore. Tanpa itu, watermark baru masih di bawah delete dan delete ikut terbaca.
     - Tanpa perbaikan, kedua uji merah: PostgreSQL meng-commit 10.654 dari 150.000 baris dan 110 baris yang dihapus tertinggal; SQL Server meng-commit 28.738 baris dan tidak pernah konvergen.
   - Perbaikan: `WholeChunkReader` di `cdc-common` membungkus reader kedua source.
     - Baris snapshot ditahan sampai state reader menandai chunk asalnya selesai dibaca (`SnapshotSplit.isSnapshotReadFinished`), lalu semuanya dipancarkan dalam `pollNext` yang sama. Sejak titik itu checkpoint menyimpan chunk sebagai selesai, jadi chunk tidak pernah setengah ter-commit.
     - Checkpoint sebelum titik itu menyimpan chunk sebagai belum dibaca, dan baris yang ditahan ikut hilang bersama task. Chunk dibaca ulang utuh sesudah restore.
     - Bila sebuah checkpoint akan menyimpan chunk sebagai selesai sementara barisnya masih ditahan, checkpoint itu digagalkan. Ini jaring pengaman; dalam pemakaian normal tidak terjadi.
     - Harganya: baris satu chunk dipegang dua kali (di fetcher Flink CDC dan di wrapper, paling banyak `chunk_size` baris per reader), dan sampai ke sink sedikit lebih lambat. Bentuk state tidak berubah, jadi checkpoint lama tetap bisa dipakai.
   - Sesudah perbaikan, kedua uji hijau, dengan target berisi 150.000 dari 150.000 baris saat kill.

23. **Retry: gangguan pendek yang berjauhan menghentikan job, dan galat data di-restart percuma.** Sebelumnya semua kegagalan diserahkan ke restart Flink `fixed-delay`, 5 kali dengan jeda 2 detik. Hitungan itu berlaku sepanjang umur job dan tidak pernah kembali ke nol, sehingga pipeline CDC yang jalan berminggu-minggu berhenti pada gangguan pendek kelima, misalnya failover database atau koneksi replikasi putus. Galat data yang pasti terulang (constraint, panjang kolom) juga me-restart seluruh job lima kali sebelum berakhir dengan exit code 1 yang tidak menyebut sebabnya. Satu deadlock di tujuan pun me-restore semua operator.
   - Restart job kini `exponential-delay`: jeda 2 detik yang naik dua kali lipat sampai `restart-max-backoff` (bawaan 120 detik), paling banyak `restart-attempts` (bawaan 10) kegagalan beruntun. Job yang berjalan `restart-reset-after` (bawaan 600 detik) tanpa gagal memulai hitungannya dari nol. Ketiganya opsi `run` dan `deploy`, juga di `arus.properties`; `restart-attempts=0` mematikan restart.
   - Committer JDBC menggolongkan galat (`SqlErrors.kind`):
     - sementara (SQLState `08*`, `40001`, `40P01`, `55P03`, `57P0x`, `53300`, kode vendor deadlock/lock timeout/failover MySQL, SQL Server, dan Azure SQL): dicoba ulang di committer 5 kali dengan jeda 1 sampai 16 detik, lalu job di-restart;
     - data (`22*`, `23*`, dan kode vendor yang setara): dicoba ulang 5 kali dengan jeda 1 sampai 16 detik, lalu `PipelineStop` berstatus baru `REJECTED` (exit code 6) tanpa restart. Percobaan ulang menolong bila penolakan hanya soal urutan antar subtask sink (nilai UNIQUE yang dilepas, baris induk FK). Jendelanya sengaja sama dengan percobaan ulang galat sementara, supaya subtask lain yang sedang mencoba ulang sempat commit; dengan 2 percobaan (3 detik) kasus yang dulu sembuh lewat restart berubah jadi `REJECTED` yang menunggu restore manual;
     - lainnya (kredensial, statement, driver yang tidak ada untuk URL itu, SQLState `0A000`): restart seperti sebelumnya.
   - Setiap percobaan adalah transaksi baru. Percobaan sesudah commit yang hasilnya tidak diketahui menemukan apa yang sudah dilakukan commit itu, lewat jalur yang sama dengan commit ulang sesudah restore (upsert idempoten, tanda committable `ordered`, batch spill yang sudah dihapus). Thread task menunggu selama percobaan, jadi checkpoint berikutnya tidak selesai sebelum committable tertulis. Setelah `REJECTED`, perubahan itu tetap ada di checkpoint terakhir, dan `run --restore latest` menulisnya lagi setelah tujuan diperbaiki.
   - Pemantauan: `run` memancarkan event `arus.job.restarted` per restart (data: jumlah restart dan kelas galat akar; pesan lengkapnya hanya di stdout, karena pesan source dan database bisa mengutip nilai baris). `arus status` menampilkan jumlah restart dan galat terakhir, dan keluar dengan 10 bila job sedang `RESTARTING` atau gagal dalam `restart-reset-after` terakhir. Nilai itu disimpan `deploy` di parameter job (`arus.restart-reset-after`), jadi `status` menilai tiap job dengan nilainya sendiri. Metrik baru `arus_sink_retries_total{reason}`; `arus_sink_rejected_total` hanya naik untuk kegagalan yang mengakhiri percobaan.
   - `RetryE2ETest`, tiga uji, hijau:
     - `sourceOutagesFarApartDoNotEndThePipeline`: koneksi replikasi slot diputus lima kali (`pg_terminate_backend`), masing-masing sesudah job berjalan 15 detik, dengan `--restart-attempts 2 --restart-reset-after 10`. Job tetap jalan, lima event `arus.job.restarted` (galat `java.io.EOFException`), dan target konvergen. Dengan reset 100.000 detik (hitungan tidak pernah kembali ke nol, seperti `fixed-delay` lama) uji yang sama merah: kegagalan ketiga menghentikan job ("Recovery is suppressed").
     - `sinkConnectionLossIsTriedAgainWithoutARestart`: koneksi sink diputus lima kali. Committer mencoba lagi (`SQLState 57P01 (server_shutdown); trying again in 1000 ms (1 of 5)`) dan berhasil di percobaan kedua, tanpa satu pun restart.
     - `refusedChangeStopsWithRejectedAndARestoreWritesIt`: CHECK yang hanya ada di tujuan menolak perubahan. Sesudah 6 percobaan (31 detik) pipeline berhenti dengan exit code 6 dan `REJECTED: writing 2 changes failed: SQLState 23514 (check_violation), table public.refused, constraint short_v (6 tries)`, tanpa restart dan tanpa nilai di log. Setelah constraint dihapus, `run --restore latest` menulis kedua perubahan itu.
24. **Slot yang dibuat sebelum publication-nya kini ditangkap probe, dan saat berjalan berhenti dengan `SOURCE_LOST`.** pgoutput mencari publication di katalog sebagaimana adanya pada posisi setiap perubahan. Slot yang dibuat sebelum publication-nya tidak bisa membaca perubahan yang di-commit di antara keduanya, di tabel mana pun di database itu ("publication does not exist"), dan setiap restart gagal dengan galat yang sama sampai jatah restart habis. Start pertama tidak terkena, karena Debezium membuat publication sebelum slot (`initPublication` di `createReplicationSlot`). Yang terkena: slot yang dibuat manual atau oleh alat lain, dan publication yang di-drop lalu dibuat ulang.
   - Dicoba di PostgreSQL 16: slot lalu publication tanpa perubahan di antaranya terbaca normal; satu insert di tabel lain di antara keduanya sudah membuat decode gagal.
   - `probe` menambah check `slot_decoding` untuk slot yang sudah ada dan tidak aktif: `pg_logical_slot_peek_binary_changes` dengan pgoutput dan publication pipeline, satu perubahan, batas 15 detik. Peek tidak memajukan slot. Galat publication menjadi `FAIL` dengan jalan keluarnya (hapus slot, start tanpa `--restore`, snapshot baru). Batas waktu habis (backlog panjang atau transaksi besar) dan galat lain menjadi `WARN`. Slot yang sedang dipakai tidak diperiksa.
   - `OperationsE2ETest.probeFailsForASlotMadeBeforeItsPublication`: slot, insert, publication, lalu probe keluar 1 dengan `FAIL source slot_decoding`; sesudah slot dibuat ulang setelah publication, probe keluar 0 dengan `OK source slot_decoding`.
   - Saat job berjalan galat ini kini menghentikan pipeline dengan `SOURCE_LOST` (kode keluar 4) tanpa restart. Reader source (`WholeChunkReader`) memberikan galat fetcher kepada `SourceFailures` milik connector. `PublicationFailures` di `cdc-postgres` mengenali galat ini dari SQLState 42704 yang menyebut nama publication pipeline di rantai cause. Kata-kata pesannya tidak dibaca, karena mengikuti `lc_messages` server, sedangkan nama publication tidak pernah diterjemahkan. Pembungkus yang hanya menyimpan pesannya dikenali dari pesan berbahasa Inggris saja. Check `slot_decoding` di probe memakai aturan yang sama dan melemparkan `PipelineStop`. Galat aslinya dicatat di log task, tidak dilampirkan, karena client tidak bisa memuat kelas exception driver untuk membaca stop-nya. Galat lain tetap di-restart seperti sebelumnya.
   - Snapshot baru dengan slot seperti itu tidak terkena: stream mulai dari posisi sesudah snapshot, dan PostgreSQL melewati transaksi yang commit sebelum posisi itu tanpa mendekodenya. Yang terkena: restore dari checkpoint sebelum perubahan itu, dan publication yang di-drop lalu dibuat ulang saat pipeline berjalan.
   - `OperationsE2ETest.aPublicationMadeAgainWhileRunningStopsWithSourceLost`: publication di-drop, satu insert, publication dibuat lagi; pipeline keluar 4 dengan `SOURCE_LOST: slot ... cannot decode its changes`, tanpa `RESTARTING`.

## Struktur repo

```
arus-spi/        kontrak plugin (Java)
arus-runtime/    operator Flink milik engine (protect, onnx_infer, dispatch, merge)
arus-compiler/   definisi pipeline → job graph
arus-cli/        validate, run, deploy
connectors/      cdc-common, cdc-postgres, cdc-sqlserver, jdbc, kafka, …
testkit/         uji end-to-end dan uji kesesuaian plugin
spike/           kode spike, tidak dipakai engine
```
