# Arus: Stream Engine dengan ML Lifecycle & Universal Signals
## Architecture Specification — Draft v0.1

| | |
|---|---|
| Status | **DRAFT v0.1**: konsep dirumuskan ulang dari GDE v1 ([archive/gde-spec-v1.md](archive/gde-spec-v1.md)) |
| Tanggal | 2026-12-05 |
| Teknologi dikunci | Flink (data plane), ONNX Runtime (inference), sklearn (training bawaan; release eksternal lewat §6.4) |
| Pemakai pertama | Platform presensi (attendance); dirancang untuk banyak proyek |
| Normatif | §1–§13. Lampiran bersifat non-normatif kecuali disebut lain. |

Kata **WAJIB**, **TIDAK BOLEH**, **SEBAIKNYA**, dan **BOLEH** dipakai dalam arti normatif (setara MUST, MUST NOT, SHOULD, MAY).

---

## 1. Tujuan dan batas

### 1.1 Apa itu Arus
Arus adalah **engine stream ETL berbasis Flink** (sekelas NiFi / Debezium) dengan **siklus hidup ML bawaan**:

- Pipeline didefinisikan sebagai DAG visual: source → transform → inference → sink.
- Model dilatih, dinilai, dan dirilis di dalam produk, lalu dijalankan di stream sebagai **ONNX**.
- Node inference menerbitkan **universal signals**: skor, state, evidence, explanation, provenance.
- Pipeline mereferensikan model lewat **Route**, sehingga model bisa diganti tanpa mengubah atau me-redeploy pipeline.

### 1.2 Prinsip
| # | Prinsip | Konsekuensi normatif |
|---|---|---|
| P1 | **Domain agnostic** | Engine TIDAK BOLEH memuat konsep bisnis (HR, finance, tenant, dsb.). Makna domain berada di definisi pipeline, dataset, dan model. |
| P2 | **Pipeline ≠ model** | Pipeline hanya mengenal nama Route. Release model berganti tanpa redeploy pipeline (§7). |
| P3 | **Signal standardized** | Semua output evaluasi WAJIB memakai Universal Signal Contract (§8). |
| P4 | **Evidence & provenance** | Setiap signal WAJIB dapat ditelusuri sampai ke dataset version, assessment, release, dan route revision. |
| P5 | **Immutable artifacts** | Dataset version, release, dan revisi route immutable setelah dipublikasikan; perubahan = versi/revisi baru. |
| P6 | **Action independent** | Engine menerbitkan signal; tidak menentukan tindakan bisnis. Pipeline BOLEH merutekan record ke sink berbeda berdasarkan signal (itu ETL), tetapi makna tindakannya milik konsumen. |
| P7 | **ONNX-only inference** | Satu-satunya runtime model adalah ONNX Runtime. Format yang mengeksekusi kode saat dimuat (pickle/joblib) TIDAK BOLEH dimuat di data plane. |

### 1.3 Non-goals
- **Multi-tenancy di dalam engine.** Satu deployment Arus = satu ruang kerja. Kebutuhan per-tenant milik pemakai diselesaikan lewat data (field biasa + aturan Route, §7.4) atau deployment terpisah. Domain (§9.1) mengelompokkan pekerjaan di dalam satu ruang kerja, bukan memisahkan pelanggan.
- Workflow review / case management.
- Serving model di luar ONNX, atau inference sinkron request/response sebagai jalur utama (lihat pertanyaan terbuka).
- Rules engine bisnis. Aturan sederhana adalah node Transform; signal berbasis aturan hanya dari node signal bawaan (§5.3).

---

## 2. Glosarium

| Istilah | Definisi |
|---|---|
| **Pipeline** | DAG node (source, transform, inference, signal, router, sink) yang dikompilasi menjadi satu job Flink. Berversi. |
| **Node** | Unit di DAG dengan tipe, konfigurasi, port input/output, dan schema record. |
| **Record** | Satu unit data yang mengalir; WAJIB punya `record_id` setelah node source. |
| **Subject key** | Field yang mengidentifikasi hal yang dinilai (mis. `customer_id`); dipakai untuk partisi, fitur jendela waktu, dan canary. |
| **Domain** | Pengelompokan organisasi atas pipeline, ML context, feature set, dataset, model, dan route: kepemilikan, hak akses, tampilan. Runtime tidak pernah membacanya, dan domain bukan tenant (§1.3, §9.1). |
| **ML Context** | Pertanyaan yang dijawab model: subject key, feature set version, signal type yang dihasilkan, definisi label, dan aturan input. Berversi; satu Route melayani satu ML context (§6.5). |
| **Feature Set** | Definisi fitur berversi: nama, tipe, asal (field atau turunan), sifat stateful, dan aturan cold-start (§6.5). |
| **Dataset** | Kumpulan data berlabel/tidak berlabel untuk training; punya banyak **Dataset Version** immutable. |
| **Preparation** | Langkah berversi: validasi, feature mapping, preprocessing, split. |
| **Training Run** | Eksekusi training satu/lebih kandidat algoritma atas satu dataset version + preparation. |
| **Assessment** | Penilaian kandidat model terhadap split uji; menghasilkan laporan metrik dan rekomendasi threshold. (Bukan "evaluation" agar tidak rancu dengan evaluasi runtime.) |
| **Model Release** | Versi immutable dari sebuah Model (`MODEL_VERSION`): artefak ONNX yang dibuat untuk satu ML context version + kalibrasi + baseline evidence + laporan assessment + lineage. |
| **Route** | Nama stabil yang menunjuk ke release untuk satu ML context (dengan strategi & aturan). Setiap perubahan = **Route Revision**. |
| **Signal Type** | Jenis signal dengan arti universal (mis. `ANOMALY`). |
| **Signal** | Hasil satu signal type untuk satu record pada satu node evaluasi. |
| **Evaluation** | Satu kejadian node inference/signal menilai satu record → `evaluation_id`. |
| **Field terlindungi** | Field data sensitif yang dienkripsi (atau dibuang) di batas source dan hanya didekripsi di sink yang diizinkan (§5.10). |
| **Plugin connector** | Paket JAR + descriptor yang menyediakan satu jenis source atau sink, dengan capability yang diperiksa compiler (§5.7). |
| **Feedback** | Label kebenaran lapangan yang masuk lewat source feedback, di-join ke evaluasi untuk dataset berikutnya. |

---

## 3. Arsitektur

```
┌──────────────────────────────── CONTROL PLANE (arus-studio) ─────────────────────────────────┐
│  Pipeline Editor (DAG visual) ── Pipeline Registry ── Compiler ── Job Manager (deploy/savepoint)│
│  Dataset Registry ── Preparation ── Training Orchestrator ── Assessment ── Release Registry     │
│  Route Registry (revisi, strategi, gerbang kompatibilitas)                                     │
│  Signal Type Registry ── Explanation Catalog ── Audit Log                                      │
└──────────────┬───────────────────────────────────────┬───────────────────────────┬────────────┘
               │ job graph                             │ training job              │ route/release events
               ▼                                       ▼                           ▼
┌──── DATA PLANE (arus-runtime, Flink) ────┐   ┌── arus-trainer (Python) ──┐   (broadcast ke runtime)
│ Source → Transform* → Inference[route]   │   │ sklearn → kalibrasi →     │
│        → Signal nodes → Router → Sink    │   │ skl2onnx → uji kesetaraan │
└──────────────┬───────────────────────────┘   └────────────┬──────────────┘
               ▼                                            ▼
        Sinks: stream, signal store,                 Object storage: artefak ONNX,
        dataset (Parquet/Iceberg)  ───────────────▶  dataset versions, laporan
```

| Komponen | Tanggung jawab |
|---|---|
| Pipeline Editor | Menyusun DAG, validasi schema antar-port, pratinjau sampel data. |
| Compiler | DAG → job Flink (DataStream/Table API). Deterministik: definisi sama → job graph sama (UID operator stabil untuk savepoint). |
| Job Manager | Deploy, stop-with-savepoint, upgrade, rollback, status job. |
| Dataset Registry | Dataset, version, schema, lineage (dari sink mana / pipeline mana). |
| Training Orchestrator | Antrean training run ke arus-trainer; menyimpan hasil & artefak. |
| Assessment | Metrik per kandidat, perbandingan dengan release aktif, rekomendasi threshold. |
| Release Registry | Release, lifecycle (§6.4), validasi artefak. |
| Route Registry | Revisi route, strategi, gerbang kompatibilitas (§7.3), penerbitan event perubahan. |
| arus-runtime | Menjalankan job; memuat artefak ONNX; menerapkan route secara hot. |
| arus-trainer | Worker Python stateless; training, kalibrasi, ekspor ONNX, uji kesetaraan. |

---

## 4. Signal type

### 4.1 Atribut
| Atribut | Isi |
|---|---|
| `code` | Kode stabil huruf besar. Core: tanpa namespace. Ekstensi: `<namespace>.<NAME>`. |
| `description` | Arti universal. |
| `value_kind` | `probability` (0–1 terkalibrasi), `score` (0–1 tidak terkalibrasi), `boolean`, `category` (satu atau beberapa kelas dari daftar tetap, §4.4). |
| `classes` | Hanya untuk `category`: daftar kelas yang sah, dengan arti tiap kelas. |
| `status` | `active`, `deprecated`, `retired`. Kode tidak pernah dipakai ulang. |

### 4.2 Core signal set
| Kode | Arti universal | Sumber |
|---|---|---|
| `ANOMALY` | Menyimpang dari pola normal pembanding. | Inference (unsupervised) |
| `SUSPECT` | Menyerupai pola yang sebelumnya diberi label negatif. | Inference (supervised, butuh feedback) |
| `INVALID` | Melanggar schema atau aturan validitas yang didefinisikan. | Node `validate` (§5.3) |
| `INCOMPLETE` | Field/fitur wajib tidak ada. | Node `validate` / node inference (fitur hilang) |
| `DUPLICATE` | Pengulangan record lain dalam jendela waktu. | Node `dedup` |
| `LATE_DATA` | Datang melampaui batas keterlambatan dari waktu kejadian. | Node `late_data` (watermark) |

### 4.3 Signal state & summary
- State: `ACTIVE | UNCERTAIN | INACTIVE | NOT_EVALUATED`.
- Summary per evaluasi gabungan (§5.4): `CLEAR` (semua INACTIVE), `SIGNALED` (≥1 ACTIVE), `UNCERTAIN` (tak ada ACTIVE, ≥1 UNCERTAIN), `UNSCORED` (gagal / tidak ada yang bisa dinilai).
- Signal `category` tidak ikut menentukan summary. Kelas yang terpilih adalah keterangan tentang record, bukan tanda bahaya, sehingga `SIGNALED` tetap berarti ada signal penilaian yang `ACTIVE`.

### 4.4 Signal kategori
Signal ber-`value_kind: category` menyatakan **kelas** record, mis. kategori merchant, atau context mana yang menilai record (§5.9).
- Core signal set tidak memuat type kategori, karena arti kelasnya selalu milik pemakai. Type kategori selalu ekstensi (`<namespace>.<NAME>`) dengan `classes` yang terdaftar.
- `cardinality`: `single` (tepat satu kelas) atau `multi` (nol atau lebih kelas, masing-masing dengan peluang ya/tidak sendiri).
- State:
  - `ACTIVE`: model memilih dengan yakin. Untuk `single`, prediction set berisi tepat satu kelas.
  - `UNCERTAIN`: model abstain, atau prediction set berisi lebih dari satu kelas pada `single`.
  - `NOT_EVALUATED`: gagal atau timeout.

  `INACTIVE` tidak dipakai untuk `category`.
- Keyakinan WAJIB terkalibrasi dan diukur di assessment: kalibrasi (ECE), cakupan prediction set pada `alpha`, serta laju abstain dan presisi di antara jawaban yang tidak abstain. Gerbang keputusan memakai state, bukan angka peluang mentah.

---

## 5. Pipeline

### 5.1 Model
- Pipeline = DAG berversi `pipeline_id@version`. Versi baru = definisi baru; deploy versi baru = upgrade job Flink lewat savepoint.
- Setiap port punya schema record. Compiler WAJIB menolak DAG dengan schema tidak cocok antar-port.
- Setiap node punya `node_id` stabil yang menjadi UID operator Flink; mengganti `node_id` = state node itu hilang saat upgrade (editor WAJIB memperingatkan).

### 5.2 Katalog node
| Kategori | Node v0.1 |
|---|---|
| **Source** | `kafka`, `cdc` (Flink CDC: PostgreSQL, MySQL, …), `file` (S3/MinIO, lokal; CSV/JSON/Parquet), `http_ingest`, `feedback` |
| **Transform** | `map` (ekspresi/proyeksi), `filter`, `flatten`, `join` (stream–stream berjendela, stream–tabel/lookup), `enrich` (lookup ke DB/cache), `window_aggregate` (tumbling/sliding/session, per subject key), `schema_cast`, `union`, `split`, `sql` (Flink SQL buatan pemakai, lihat di bawah) |
| **Signal bawaan** | `validate`, `dedup`, `late_data` (§5.3) |
| **Inference** | `onnx_infer` (§5.4) |
| **Combine** | `signal_merge` (§5.4) |
| **Router** | `route_by` (kondisi atas field/signal → port output berbeda), `context_dispatch` (key record, atau model bila tanpa key → ML context yang menilai record, §5.9) |
| **Sink** | `kafka`, `jdbc` (upsert), `file`/`iceberg`, `signal_store`, `dataset` (menulis ke Dataset sebagai kandidat version) |

**Kompilasi.** Compiler menghasilkan job DataStream. Setiap node bawaan menjadi operator dengan UID dari `node_id`, sehingga state-nya bertahan saat upgrade lewat savepoint (§13). Node `sql` disambungkan ke job lewat Table API. Untuk node `sql` berlaku:
- isinya satu query Flink SQL atas port input-nya; schema output diturunkan dari query dan diperiksa seperti port lain;
- node `sql` tanpa state (filter, proyeksi) tidak punya batasan tambahan;
- node `sql` dengan state (join, agregasi, `OVER`) memakai UID yang dibuat planner Flink, bukan dari `node_id`. Mengubah query-nya bisa membuat state node itu hilang saat restore. *Compiled plan* di-pin per versi pipeline, dan editor WAJIB memperingatkan saat query node stateful berubah;
- field terlindungi (§5.10) masuk sebagai ciphertext bertipe `BYTES` (kecuali mode `redact`, yang tetap teks biasa), dan compiler menolak query yang memakainya selain diteruskan (dan cek kesamaan untuk mode `deterministic` dan `token`).

**Ekspresi.** Semua ekspresi di pipeline (`map`, `filter`, `validate`, `derive` di §5.10) memakai **subset ekspresi SQL**, sintaks yang sama dengan node `sql`, sehingga pemakai cukup belajar satu bahasa. Ekspresi dievaluasi di dalam operator Arus, bukan oleh planner Flink, sehingga bisa dipakai juga di operator source dan sink. Subsetnya:
- hanya fungsi deterministik; tidak boleh ada waktu sistem (`CURRENT_TIMESTAMP`, `NOW()`), angka acak, subquery, atau akses ke luar record;
- tipe diperiksa ketat terhadap schema port saat validasi, **tanpa cast implisit** (`amount + status` adalah error, bukan cast diam-diam);
- field yang dibaca dilacak, dan aturan field terlindungi (§5.10) dicek pada ekspresi **seperti ditulis**, sebelum penyederhanaan apa pun, supaya pelanggaran dan jejak baca tidak hilang;
- **semantiknya dipatok ke Flink SQL**: ekspresi yang sama di `map`/`filter` dan di node `sql` WAJIB memberi hasil yang sama, termasuk pembulatan, overflow, dan NULL. Fungsi yang diizinkan berupa daftar eksplisit, dan setiap fungsi baru masuk hanya bila lolos uji kesetaraan terhadap Flink SQL. Contohnya `CAST(.. AS DECIMAL(p, s))`, yang membulatkan HALF_UP dan menghasilkan NULL bila melebihi `p` digit, sehingga tipe hasilnya nullable;
- aturan Route (§7.4) tetap memakai operator sederhananya sendiri (`eq`, `in`, `prefix`, `range`).

**Error runtime di ekspresi.** Contohnya pembagian dengan nol, cast string yang tidak valid, dan overflow. Error seperti ini **tidak menggagalkan job**:
- hasil ekspresi menjadi NULL dan record tetap diteruskan;
- record mendapat signal `INVALID` dengan evidence berisi `node_id`, ekspresi, dan jenis error, mis. `{"expression": "amount / qty", "error": "DIVISION_BY_ZERO"}`;
- di `filter`, ekspresi yang error dianggap tidak lolos, dan record dikirim ke port `rejected` bila port itu tersambung;
- jumlahnya dihitung di metrik `expression_errors_total{node_id, error}`.

Ini **pengecualian resmi** dari kesetaraan dengan Flink SQL: node `sql` mengikuti Flink dan bisa menggagalkan job pada error yang sama. Editor WAJIB menyebut perbedaan ini saat ekspresi dipindah antara `map`/`filter` dan node `sql`.

Source dan sink adalah plugin connector (§5.7), termasuk yang bawaan. Node jenis lain ditambahkan sebagai plugin dengan pola yang sama: descriptor (config schema, port, schema I/O), implementasi operator Flink, dan validator konfigurasi (Lampiran D.11).

### 5.3 Node signal bawaan
Node ini menghasilkan signal tanpa model, memakai kemampuan bawaan Flink:

| Node | Signal | Mekanisme |
|---|---|---|
| `validate` | `INVALID`, `INCOMPLETE` | Validasi schema & aturan deklaratif (wajib ada, rentang, pola, konsistensi antar-field). |
| `dedup` | `DUPLICATE` | State per kunci dedup dengan TTL jendela. |
| `late_data` | `LATE_DATA` | Watermark + side output; record terlambat tetap diteruskan dengan signal. |

Node signal bawaan BOLEH dikonfigurasi untuk meneruskan record (dengan signal terlampir) atau mengalihkannya ke port lain.

### 5.4 Node inference & penggabungan
`onnx_infer`:
- Konfigurasi: `route` (nama Route), `subject_key`, `feature_mapping` (field record → fitur di feature set context route), `on_missing` (`not_evaluated` | `impute_declared`).
- Per record: resolusi route **sekali** → pilih release → bentuk tensor → ONNX Runtime → kalibrasi (bila belum di dalam graph) → threshold → signal + evidence + provenance.
- Gagal/timeout → signal `NOT_EVALUATED`, record tetap diteruskan (degradasi, §13).
- Fitur stateful (mis. selisih dengan transaksi sebelumnya per subject) mengandaikan urutan event per subject. Source WAJIB dipartisi per `subject_key` (mis. key topik Kafka), atau node WAJIB menangani record yang datang tidak berurutan: event time state tidak boleh mundur, dan record itu ditandai di provenance. Spike fraud-onnx: source yang dibaca paralel tanpa partisi per akun membuat separuh record punya jeda waktu negatif atau berjam-jam.
- Output record = record asli + lampiran `arus.evaluation` (kontrak §8), atau hanya signal ke port terpisah (konfigurasi).

**Snapshot.** Strategi untuk baris yang dibaca snapshot source dipilih **per node** `onnx_infer`, bukan per source. Node lain di pipeline yang sama (mis. replikasi, §5.8) tidak ikut menahan record.

```yaml
- id: score_fraud
  type: onnx_infer
  route: fraud-route
  subject_key: account_id
  snapshot:
    mode: eventtime                  # score | eventtime
    buffer: { max_records_per_subject: 10000 }
    allowed_lateness: 0s             # bawaan 0
```
- `score` menilai baris snapshot apa adanya, sesuai urutan datangnya. Mode ini cocok untuk model tanpa fitur riwayat.
- `eventtime` menahan record per subject sampai snapshot selesai, mengurutkannya menurut event time, lalu melepasnya sampai progres WAL. Baris yang lebih lama dari waktu mulai snapshot hanya mengisi state; yang lebih baru dinilai, apa pun `op`-nya. Dasar keputusan ini ada di Lampiran D.10.
- `eventtime` mensyaratkan kolom event time yang dideklarasikan di source (`event_time`, §5.7) dan connector yang menjanjikan `snapshot.end_marker`. Compiler menolak bila salah satunya tidak ada.
- Node dengan fitur riwayat di belakang source yang membaca snapshot WAJIB menyebut `snapshot.mode` secara eksplisit; tidak ada nilai bawaan. Memilih `score` diizinkan, tetapi editor memperingatkan bahwa riwayat subject bisa tidak urut (§5.7).
- **Keterlambatan.** Pelepasan record mengandaikan urutan commit di log perubahan mengikuti event time. Bila sumbernya tidak menjamin itu (mis. jam aplikasi yang berbeda-beda), `allowed_lateness` menahan pelepasan sampai progres sumber dikurangi nilai itu. Record yang tetap datang setelah record subject yang lebih baru sudah dilepas dinilai dengan `subject_state.history = partial` dan dihitung di metrik `snapshot_late_records_total{node_id}`.
- **Buffer penuh.** Bila buffer satu subject mencapai `max_records_per_subject`, record tertua di buffer itu dilepas tanpa menunggu penanda: diurutkan di dalam buffer lalu dinilai, dengan provenance `subject_state.history = partial` (§8.5). Job tidak gagal. Kejadian ini dihitung di metrik `snapshot_buffer_overflow_total{node_id}`.

`signal_merge`: menggabungkan signal dari beberapa node atas `record_id` yang sama menjadi satu Evaluation Result dengan summary. Strategi per signal type: `max` (bawaan), `weighted_mean`, `priority`, `any_active`/`all_active` (boolean). Registry WAJIB menolak penggabungan `probability` dengan `score` tanpa kalibrasi. Di belakang `context_dispatch`, daftar signal yang diharapkan mengikuti context yang terpilih (§5.9). Bila lebih dari satu node penghasil signal mengalir ke sink yang sama tanpa `signal_merge` eksplisit, compiler menambahkannya otomatis dengan strategi bawaan. Node tambahan itu tetap tampil di DAG editor, dan strateginya bisa diubah di sana; aturan penolakan di atas tetap berlaku. Strategi penggabungan tidak berlaku untuk signal `category`: signal itu diteruskan apa adanya, dan dua node yang menerbitkan type kategori yang sama atas satu record ditolak compiler.

### 5.5 Identitas & semantik pengiriman
- `record_id`: diambil dari field yang dikonfigurasi di source, atau dibangkitkan deterministik dari (source, partisi, offset).
- `evaluation_id` = hash deterministik (`pipeline@version`, `node_id`, `record_id`, posisi sumber, `release_id`, `route.revision`) → retry dengan masukan yang sama tidak menggandakan evaluasi. Posisi sumber membedakan insert dari update record yang sama (§5.6). Revisi route membedakan hasil dengan ambang berbeda.
- **Hasil terkini** sebuah record pada sebuah node diidentifikasi oleh (`pipeline@version`, `node_id`, `record_id`). Signal store menyimpan semua evaluasi per `evaluation_id` sebagai riwayat, dan menandai yang terakhir sebagai hasil terkini.
- Exactly-once end-to-end SEBAIKNYA dipakai (checkpoint Flink + sink transaksional/idempoten). Sink yang tidak mendukung WAJIB idempoten atas `evaluation_id`/`record_id`.
- Setelah restore, record sejak checkpoint terakhir diproses ulang, dan route yang terbit saat job mati bisa sudah berlaku. Bila revisinya sama, hasil ulang punya `evaluation_id` yang sama dan sink at-least-once WAJIB *upsert* per `evaluation_id`. Bila revisinya berbeda (mis. ambang baru), hasil ulang punya `evaluation_id` baru. Kedua evaluasi tersimpan, dan sink WAJIB menjadikan yang terakhir sebagai hasil terkini per (`pipeline@version`, `node_id`, `record_id`), bukan append tanpa urutan. (Spike: 94 record diproses ulang, skor identik, 2 berbeda state karena rev 5; dengan aturan ini keduanya punya id berbeda dan hasil rev 5 menjadi hasil terkini.)

### 5.6 Source `cdc`
Mengikuti model Debezium: operasi yang didengar dipilih di konfigurasi source.

```yaml
source:
  type: cdc
  connector: arus.cdc-postgres@1.2.0   # plugin connector (§5.7), dibangun di atas Flink CDC
  tables: [public.transactions]
  operations: [snapshot, insert, update]   # pilihan: snapshot, insert, update, delete, truncate (setara skipped.operations Debezium)
  snapshot: { mode: initial }    # initial | never  (urutan saat snapshot: Lampiran D.10)
  slot: { name: arus_trx, warn_lag_mb: 512, critical_lag_mb: 4096, warn_inactive_min: 15 }
```
- Operasi yang tidak didengar dibuang di source dan dihitung di metrik (`cdc_skipped_total{op}`), tidak diam-diam hilang.
- Setiap record membawa metadata `arus.cdc`: `op` (`r|c|u|d`), posisi sumber (LSN), waktu commit, dan `before` bila tersedia.
- `update` dinilai sebagai evaluasi baru atas record yang sama. Karena itu `evaluation_id` memuat posisi sumber, agar hasil update tidak berbagi id dengan hasil insert-nya (§5.5).
- `delete` tidak dinilai model. Node `onnx_infer` punya `on_delete: ignore | retract`; `retract` menerbitkan Evaluation Result `status: RETRACTED` yang merujuk evaluasi terakhir record itu, supaya konsumen bisa menarik signal. Penerusan `delete` ke sink (hapus baris tujuan) diatur di §5.8.

**Pengawasan replication slot.** Slot menahan WAL di database sumber selama pipeline tidak membacanya. Pipeline yang mati lama bisa memenuhi disk database pemakai, bertentangan dengan prinsip bahwa Arus tidak boleh mengganggu sistem pemakai.
- Pengawasan WAJIB dijalankan **control plane, di luar job Flink**, karena saat masalahnya terjadi job justru sedang mati.
- Metrik per slot: lag (`pg_current_wal_lsn() - confirmed_flush_lsn`, byte), status `active`, lama tidak aktif, dan `wal_status` (PG ≥ 13).
- Ambang `warn`/`critical` per source (contoh di atas) menerbitkan event `arus.source.slot_lagging` dan tampil di UI pipeline. Pengawasan ini dideklarasikan plugin sebagai monitor `slot_lag` (§5.7).
- Dokumentasi pemasangan menyarankan `max_slot_wal_keep_size` di database sebagai pengaman terakhir. Bila batas itu terlewati, slot dinyatakan hilang (`wal_status = lost`): pipeline WAJIB berhenti dengan status `SOURCE_LOST` dan memerlukan snapshot ulang. Pipeline tidak boleh melanjutkan diam-diam dengan celah data.

**Progres snapshot.** Snapshot tabel besar bisa berjalan berjam-jam, jadi pemakai perlu tahu seberapa jauh snapshot itu dan kapan selesai.
- Progres dihitung per chunk: chunk yang sudah selesai dibaca dibagi jumlah chunk tabel. Angka itu diambil dari state enumerator pada checkpoint yang **sudah selesai**. Karena itu:
  - progres tidak mundur setelah restore;
  - baris dari chunk yang dihitung selesai sudah di-commit di tujuan.
- Jumlah chunk baru pasti sesudah tabel selesai dibagi. Flink CDC membagi tabel dengan key numerik yang merata sekaligus, dan tabel lain satu chunk demi satu chunk selama snapshot berjalan. Sampai tabel selesai dibagi, totalnya ditaksir dari `pg_class.reltuples` dibagi `chunk_size`, dan selalu paling sedikit satu di atas chunk yang sudah diketahui. Tabel yang belum pernah di-`ANALYZE` tidak punya taksiran; `probe` memperingatkannya (`row_estimates`).
- 100% hanya setelah enumerator menyatakan snapshot selesai, yaitu satu checkpoint sesudah chunk terakhir dibaca.
- Sisa waktu (ETA) adalah chunk yang tersisa dibagi laju chunk selesai pada run ini. Nilainya belum diketahui sampai checkpoint kedua run itu.
- Metrik enumerator di JobManager, total dan per tabel (label `table`): `arus_snapshot_percent`, `arus_snapshot_chunks_finished`, `arus_snapshot_chunks_total`, `arus_snapshot_eta_seconds` (-1 bila belum diketahui), `arus_snapshot_done`. Reporter Flink mengganti titik, spasi, koma, dan titik dua di nama tabel menjadi `_` (mis. `table="public_orders"`), seperti pada `job_name`. Event memakai nama tabel aslinya.
- Control plane membaca metrik itu lewat REST API Flink. Ia menerbitkan `arus.snapshot.progress` pada bacaan pertama dan setiap kali persen melewati kelipatan langkahnya (bawaan 10%), lalu `arus.snapshot.completed` sekali di akhir. Untuk sekarang, CLI mengambil peran control plane:
  - `arus run --events FILE --progress-interval S --progress-step P` menulis event sebagai baris JSON ke `FILE`, dengan amplop §11.2;
  - `arus status` menampilkan progres job yang berjalan di cluster.


### 5.7 Plugin connector
Semua source dan sink, termasuk yang bawaan (`kafka`, `cdc`, `file`, `jdbc`, …), adalah **plugin connector** dengan kontrak yang sama. Connector bawaan hanya plugin yang ikut dikirim bersama engine. Bagian ini mengatur source dan sink; plugin node transform memakai mekanisme yang sama dan diatur kemudian (Lampiran D.11).

**Paket.** Satu plugin = satu JAR dan satu descriptor `arus-plugin.yaml` di dalamnya.
- Plugin dirujuk dengan `id@version`, mis. `arus.cdc-postgres@1.2.0`. Id ber-namespace seperti signal type ekstensi (§4.1). Versi yang sudah terpasang immutable (P5): perubahan = versi baru.
- Plugin WAJIB men-*shade* dependensinya sendiri (direlokasi ke paket pribadi plugin, mis. `arus.shaded.<plugin>.com.fasterxml.jackson`). Yang boleh diambil dari engine hanya **Arus SPI** dan API Flink yang disediakan runtime. Semua plugin dimuat di classloader job Flink yang sama; Arus tidak memakai classloader per plugin.
- Arus menyediakan templat build plugin (Maven/Gradle) dengan relokasi yang sudah diatur. Test kit (lihat Uji kesesuaian) WAJIB menolak JAR yang memuat kelas di luar paket pribadinya selain Arus SPI dan API Flink. Satu job Flink memuat banyak connector dalam satu classloader, dan spike sudah menunjukkan bentroknya: Debezium membawa Jackson lama yang mematahkan Jackson milik engine, dan source CDC diam-diam butuh `flink-connector-base` serta `flink-table-api-java`.
- Engine memverifikasi hash JAR saat dipasang dan sebelum dimuat ke job, sama seperti artefak ONNX (§12).
- Plugin WAJIB melepas apa pun yang hidup lebih lama dari job dan menunjuk ke classloader job: thread milik pustaka yang dibundel, driver JDBC di `DriverManager`, pool koneksi di field statis. Di cluster Flink, setiap job memuat ulang `arus-job.jar` dan semua plugin di classloader baru, di task manager maupun job manager. Satu referensi yang tertinggal menahan semua kelas job itu di metaspace, sampai proses cluster mati kehabisan metaspace sesudah belasan job. Titik pelepasannya:
  - di task manager, hook `getUserCodeClassLoader().registerReleaseHookIfAbsent(...)` dari `SourceReaderContext` atau `WriterInitContext`, yang dijalankan Flink saat classloader job dilepas;
  - di job manager, `close()` enumerator. Enumerator juga ditutup saat failover, lalu dibuat lagi di classloader yang sama; apa yang dilepas di sana harus bisa dibuat ulang.

  `DriverManager` hanya mengizinkan kelas yang bisa melihat sebuah driver untuk mencabutnya, jadi pencabutan dijalankan dari kelas plugin. Plugin yang memakai driver JDBC lewat instance-nya sendiri tidak memuat file `META-INF/services/java.sql.Driver`, supaya `DriverManager` tidak memuat driver itu atas namanya. `ClassLoaderLeakE2ETest` di test kit menjalankan 30 job berturut-turut di satu cluster.

**Descriptor.**

```yaml
id: arus.cdc-postgres
version: 1.2.0
kind: source                     # source | sink
spi: ">=1.0 <2.0"                # versi Arus SPI yang didukung
flink: ">=1.20 <2.1"
config_schema: { $ref: config.schema.json }   # JSON Schema; field rahasia ditandai x-arus-secret: true
capabilities:
  boundedness: unbounded         # bounded | unbounded | both
  resume: checkpointed           # checkpointed | from_start | none
  ordering: { scope: global, key: null }      # global | per_key | per_partition | none
  parallelism: { max: 1 }
  record_id: source_position     # source_position | field | generated
  event_time: { configurable: true }
  operations: [snapshot, insert, update, delete]
  snapshot: { order: none, end_marker: true }   # end_marker: lihat di bawah
  max_record_bytes: 1048576
monitors: [slot_lag]             # pemeriksaan di luar job (lihat Monitor)
resources: [replication_slot, publication, heartbeat_table]   # dibuat di sistem pemakai (lihat Sumber daya eksternal)
state_version: 3
```

**`config_schema` juga diperiksa compiler**, sebelum `validate` milik plugin. Yang didukung adalah subset JSON Schema: `required`, `properties` (`type`, `minimum`, `enum`, dan untuk object lagi `properties`/`required`/`additionalProperties`), serta `additionalProperties`.
- Dengan `additionalProperties: false`, kunci yang tidak terdaftar adalah ERROR. Pesannya menyebut kunci terdaftar yang paling mirip, atau tingkat tempat kunci itu seharusnya, mis. `source.snapshot.chunk_size: unknown key; chunk_size belongs one level up, at source.chunk_size`. Typo seperti itu tidak lagi diabaikan diam-diam.
- Tanpa `additionalProperties: false`, kunci lain diloloskan seperti di JSON Schema, sehingga plugin lama tetap jalan. Plugin bawaan menutup schema-nya.
- Nilai skalar boleh berupa string yang bisa diparse (dari `arus.properties` atau referensi secret). Pesan galat tidak pernah memuat nilai.

**`arus.properties`.** Setelan instalasi yang tidak perlu diulang di setiap baris perintah atau pipeline:
```properties
# opsi CLI tanpa --, untuk semua perintah atau untuk satu perintah (run., deploy., ...)
plugins=/opt/arus/plugins
flink=http://flink:8081
checkpoints=/var/lib/arus/checkpoints        # run: satu folder per pipeline di bawahnya
run.metrics-port=9249
run.events=/var/log/arus/events.jsonl
# default setelan connector, per id plugin; kunci bertingkat dengan titik
connector.arus.jdbc.max_buffered_rows=50000
connector.arus.cdc-postgres.chunk_size=20000
connector.arus.cdc-postgres.slot.warn_lag_mb=1024
```
- Dicari di `--config FILE`, lalu `ARUS_CONFIG`, lalu `./arus.properties`, lalu di sebelah `arus.jar`. Tidak ada file tidak apa-apa; file yang disebut tapi tidak ada adalah galat.
- Prioritas opsi: baris perintah, lalu `ARUS_PLUGINS`/`ARUS_FLINK` (khusus `plugins` dan `flink`), lalu `<perintah>.<opsi>`, lalu `<opsi>`, lalu bawaan. Opsi per run (`--restore`, `--allow-non-restored-state`) hanya di baris perintah.
- Prioritas setelan connector: yang ditulis pipeline, lalu `connector.<id>.<kunci>`, lalu bawaan plugin. Nilai dari file diberi tipe menurut `config_schema` (list dipisah koma) dan diperiksa seperti setelan pipeline. Galatnya menyebut file asalnya. Nilai boleh berupa referensi secret (`${env:...}`).
- Kunci yang tidak dikenal adalah galat, dengan saran kunci terdekat. `connector.*` untuk plugin yang tidak terpasang adalah peringatan.

**Capability adalah janji yang diperiksa compiler**, bukan dokumentasi. Compiler WAJIB menolak pipeline yang bergantung pada capability yang tidak dijanjikan, antara lain:
- node stateful per subject (mis. `onnx_infer` dengan fitur riwayat) di belakang source dengan `ordering` yang tidak menjamin urutan per `subject_key` (§5.4), kecuali node dikonfigurasi menangani record tidak berurutan;
- `snapshot.order: none` tanpa strategi snapshot di node stateful (Lampiran D.10). Uji spike menunjukkan snapshot Flink CDC tidak urut waktu, bahkan dengan PK yang urut waktu;
- sink signal dengan `delivery: at_least_once` yang bukan upsert per `evaluation_id` (§5.5);
- `parallelism` pipeline di atas `parallelism.max` connector.

**`snapshot.end_marker`.** Source yang menjanjikannya WAJIB mengirim tiga hal ke setiap subtask hilir, sesuai urutan baca:
1. **Penanda snapshot selesai**, setelah baris snapshot terakhir. Penanda tetap dikirim walau tabel tidak menerima baris baru.
2. **Progres sumber**: posisi event time tertinggi yang sudah dibaca dari log perubahan, disiarkan ke semua subtask. Subtask tidak boleh menyimpulkannya hanya dari record yang di-route kepadanya.
3. **Sinyal "sudah menyusul"**: pembaca log tidak punya perubahan tertunda. Semua perubahan yang di-commit sebelumnya sudah dikirim.

Ketiganya WAJIB bisa diturunkan ulang setelah restore, sehingga tidak bergantung pada state yang di-checkpoint. Setelah restore di tengah snapshot, penanda dikirim lagi saat snapshot ulang selesai. Runtime Arus menyampaikan progres dan "sudah menyusul" sebagai watermark Flink (dengan idleness). Penanda adalah record kontrol per subtask.
- Implementasi Postgres di atas Flink CDC: heartbeat Debezium yang terbaca di split stream menjadi penanda dan sinyal "sudah menyusul". Flink CDC membuang heartbeat itu, sehingga plugin meng-override emitter-nya.
- Debezium baru mengirim heartbeat setelah ada pesan WAL sejak streaming dimulai. Karena itu plugin melakukan upsert berkala ke tabel heartbeat (resource `heartbeat_table`) yang ada di publication tetapi tidak ditangkap.
- `pg_logical_emit_message` TIDAK BOLEH dipakai untuk itu: pesan tanpa tabel di jendela backfill chunk membuat Flink CDC 3.4 gagal (NPE).
- Akibatnya, `end_marker: true` di Postgres membutuhkan izin tulis ke satu tabel kecil di database sumber. `probe` WAJIB memeriksanya.
- Izin itu wajib bila penanda dipakai. Bila izin tidak ada, `probe` gagal untuk `end_marker`, dan compiler menolak node `snapshot.mode: eventtime` di belakang source itu (§5.4). Pemakai tetap bisa memilih `score`, dengan peringatan editor.
- Hasil uji spike ada di Lampiran D.10.

Capability sink: `delivery: exactly_once | idempotent_upsert | at_least_once`, `upsert_key`, `operations: [upsert, delete]`, `schema_evolution: none | add_column`. Pemakaiannya untuk replikasi diatur di §5.8.

**Arus SPI (Java).** Plugin mengimplementasikan satu kelas:

| Kind | Metode | Dipanggil oleh |
|---|---|---|
| keduanya | `validate(config) → List<Problem>` | control plane, saat pipeline disimpan dan di-deploy |
| keduanya | `probe(config) → ProbeResult` (koneksi, hak akses, prasyarat seperti `wal_level=logical`) | control plane, tombol "uji koneksi" dan sebelum deploy |
| source | `outputSchema(config) → Schema` | compiler (validasi schema antar-port, §5.1) |
| sink | `acceptsSchema(config, Schema) → List<Problem>` | compiler |
| source | `createSource(ctx) → org.apache.flink.api.connector.source.Source<ArusRecord, ?, ?>` | compiler |
| sink | `createSink(ctx) → org.apache.flink.api.connector.sink2.Sink<ArusRecord>` | compiler |
| keduanya | `monitors(config) → List<Monitor>` | control plane |

- Source dan sink WAJIB memakai API Source (FLIP-27) dan Sink V2 Flink, supaya checkpoint, watermark, dan backpressure ditangani Flink. `SourceFunction`/`SinkFunction` lama TIDAK BOLEH dipakai.
- UID operator diberikan compiler dari `node_id` (§5.1). Plugin TIDAK BOLEH menetapkan UID sendiri. Bila plugin menambah operator internal, UID-nya diturunkan dari UID yang diberikan (`<node_id>/<suffix>`).
- `ctx` berisi konfigurasi yang secret-nya sudah di-resolve, `node_id`, parallelism, dan pencatat metrik. Plugin TIDAK BOLEH menulis secret ke log, metrik, atau provenance.
- Perlindungan field (§5.10) dijalankan runtime, bukan plugin. Source plugin mengeluarkan record plaintext ke pembungkus runtime di operator yang sama. Sink plugin menerima field yang sudah didekripsi hanya untuk field di `decrypt`. Plugin TIDAK BOLEH menyimpan, mencatat, atau meneruskan plaintext ke tempat lain.

**Record.** Source mengeluarkan `ArusRecord`: payload sesuai `outputSchema`, `record_id`, event time (bila dikonfigurasi), dan metadata `arus.source`:

| Field | Isi |
|---|---|
| `connector` | `id@version` plugin |
| `position` | posisi sumber yang bisa dibandingkan (offset Kafka, LSN, nama file + baris) |
| `op` | `r | c | u | d` untuk source CDC; kosong untuk yang lain |
| `committed_at` | waktu commit di sumber, bila ada |
| `snapshot` | `true` untuk baris yang dibaca snapshot |

`record_id` dengan `record_id: source_position` WAJIB stabil terhadap replay dari checkpoint, karena `evaluation_id` diturunkan darinya (§5.5).

**Monitor.** Sebagian kegagalan connector hanya terlihat saat job mati, mis. replication slot yang terus menahan WAL (§5.6). Plugin BOLEH mendeklarasikan monitor: pemeriksaan berkala yang dijalankan **control plane di luar job Flink**, dengan ambang `warn`/`critical` dari konfigurasi source. Hasilnya menjadi event `arus.source.<monitor>` dan status pipeline. Monitor yang menyatakan sumber tidak bisa dilanjutkan (mis. slot `lost`) menghentikan pipeline dengan `SOURCE_LOST`.

**Sumber daya eksternal.** Connector yang membuat sumber daya di sistem pemakai (slot, publikasi, consumer group, tabel sink) WAJIB mendeklarasikannya di descriptor (`resources`). Control plane menampilkannya dan menawarkan pembersihan saat pipeline dihapus. Pembersihan tidak pernah otomatis.

**Upgrade.** Versi plugin dipin di versi pipeline. Mengganti versi plugin = versi pipeline baru, di-deploy lewat savepoint (§13).
- `state_version` naik bila format state (split, posisi) berubah. Versi plugin baru WAJIB bisa membaca state dari `state_version` sebelumnya, atau descriptor WAJIB menyatakan `restore_from_state: false`. Untuk yang terakhir, editor memperingatkan bahwa source akan mulai dari awal atau dari posisi yang dipilih.

**Uji kesesuaian.** Plugin baru dipasang hanya bila lolos test kit Arus terhadap sumber uji (container):
- checkpoint lalu kill -9 lalu restore: tanpa record hilang, tanpa duplikat di luar jendela replay, dan `record_id` yang diputar ulang identik;
- capability yang dijanjikan terpenuhi (mis. `ordering: per_key` diuji dengan banyak key dan parallelism > 1);
- `validate` menolak konfigurasi salah, `probe` gagal dengan pesan yang jelas saat prasyarat tidak ada;
- tidak ada secret di log atau metrik;
- untuk `snapshot.end_marker: true`: penanda datang di tabel tanpa baris baru, dan kill -9 di tengah snapshot lalu restore tetap menghasilkan setiap baris tepat sekali, berurutan per subject.

Spike fraud-onnx adalah bentuk awal test kit ini (`test-restore.sh`, `test-cdc.sh`, `test-snapshot.sh`, `test-snapshot-end.sh`).

**Kepercayaan.** Plugin berjalan di JVM yang sama dengan job dan tidak bisa dikurung secara teknis di sana. Karena itu hanya admin deployment yang boleh memasang plugin, dan setiap pemasangan diaudit. Pemakai pipeline memilih dari plugin yang sudah terpasang.


### 5.8 Pipeline tanpa inference
Pipeline tidak wajib punya node inference atau node signal. Memindahkan data dari satu sistem ke sistem lain, dengan atau tanpa transform, adalah pemakaian utama Arus (§1.1), bukan kasus pinggiran.

```yaml
pipeline: replicate-orders@1          # dibuat dari templat "replikasi" di editor
source:
  type: cdc
  connector: arus.cdc-postgres@1.2.0
  tables: [public.orders, public.order_items]
  operations: [snapshot, insert, update, delete, truncate]
  snapshot: { mode: initial }
sink:
  type: jdbc
  connector: arus.jdbc-mysql@1.0.0
  table_mapping: { public.orders: shop.orders, public.order_items: shop.order_items }
  upsert_key: primary_key             # default: primary key sumber
  on_delete: delete                   # delete | soft_delete | ignore
  soft_delete_column: null            # wajib diisi bila on_delete = soft_delete
  on_truncate: fail                   # fail | delete | ignore
  schema_change: fail                 # fail | evolve | ignore
  write_mode: upsert                  # upsert | ordered (arus.jdbc)
  foreign_keys: enforce               # enforce | ignore (arus.jdbc)
  max_buffered_rows: 100000           # perubahan per subtask di memori; 0: tanpa batas (arus.jdbc)
  spill_table: arus_spill             # tempat buffer yang penuh sampai checkpoint-nya selesai (arus.jdbc)
  bulk_write: copy                    # copy (bawaan PostgreSQL) | batch (arus.jdbc)
```

**Apa yang tidak berlaku.**
- Pipeline tanpa node evaluasi tidak menghasilkan Evaluation Result. Kontrak signal (P3, §8), Route, dan release tidak terlibat. Record diteruskan apa adanya, ditambah metadata `arus.source` (§5.7) bila sink diminta menuliskannya sebagai kolom.
- Penahanan record selama snapshot (Lampiran D.10) hanya untuk node stateful per subject. Pipeline replikasi tidak menahan apa pun.

**Operasi sampai ke sink.**
- `insert` dan `update` ditulis sebagai upsert atas `upsert_key`.
- `delete` mengikuti `on_delete` sink:
  - `delete` menghapus baris tujuan;
  - `soft_delete` mengisi `soft_delete_column` dengan waktu commit sumber;
  - `ignore` membiarkan baris tujuan.
- Compiler WAJIB memperingatkan bila source tidak mendengar `delete` sementara sink memakai `on_delete: delete`, karena tujuan akan diam-diam berbeda dari sumber.
- `truncate` (`ArusRecord.Op.TRUNCATE`, tanpa baris) mengikuti `on_truncate` sink:
  - `fail` (bawaan): pipeline berhenti dengan status `TRUNCATED`, supaya tujuan tidak diam-diam menyimpan baris yang sudah tidak ada di sumber;
  - `delete` menghapus semua baris tujuan seperti `on_delete` menghapus satu baris, berurutan dengan perubahan lain tabel itu. Karena baris satu tabel tersebar di semua subtask sink, ini butuh parallelism sink 1;
  - `ignore` membiarkan baris tujuan.
- Untuk sink Kafka, `upsert_key` menjadi key pesan dan `delete` menjadi *tombstone*, supaya topik compacted mencerminkan isi tabel.

**Urutan per baris.** Dua perubahan pada baris yang sama WAJIB ditulis sesuai urutan commit-nya.
- Compiler WAJIB menyisipkan partisi per `upsert_key` sebelum sink yang berjalan paralel, atau setelah node yang mengubah partisi.
- Source WAJIB menjamin urutan per key itu (`ordering` di §5.7). Ini aturan yang sama dengan urutan per subject di §5.4, dengan primary key sebagai kuncinya.

**Constraint antarbaris di tujuan.** Upsert per `upsert_key` hanya menjaga urutan per baris. Constraint UNIQUE selain primary key dan foreign key di tujuan bisa menolak keadaan antara yang tidak pernah ada di sumber: dua baris bertukar nilai unik, atau baris anak tiba sebelum induknya di subtask lain.
- Sink WAJIB menyebut constraint seperti itu saat validasi (`acceptsSchema` dengan parallelism sink) dan `probe`. Kombinasi yang pasti gagal (FK antara dua tabel yang direplikasi dengan lebih dari satu subtask sink) adalah error.
- `write_mode: ordered` (`arus.jdbc`) menulis setiap perubahan sesuai urutan commit sumber dengan satu subtask sink, sehingga constraint yang juga ditegakkan sumber terpenuhi di setiap statement. Checkpoint yang sudah diterapkan dicatat di tujuan, supaya commit ulang sesudah restore tidak memutar ulang urutannya.
- `foreign_keys: ignore` (`arus.jdbc`) mematikan pengecekan foreign key di session sink.

**Snapshot.** Sink upsert tidak bergantung pada urutan baris snapshot. Flink CDC menormalkan perubahan selama chunk dibaca per primary key, sehingga setiap baris berakhir di nilai terbarunya.
- Sink WAJIB berkapabilitas `idempotent_upsert` atau `exactly_once` (§5.7).
- Sink *append* (mis. file atau Kafka tanpa key) BOLEH dipakai, tetapi editor WAJIB menyatakan bahwa baris snapshot tiba tidak berurutan waktu dan bisa bercampur dengan perubahan yang terjadi selama snapshot (temuan spike, Lampiran D.10).

**Memori sink.** Sink yang menulis sesudah checkpoint selesai menahan perubahan satu interval checkpoint. Saat snapshot, itu semua baris yang dibaca dalam satu interval, yang tidak dibatasi apa pun selain kecepatan source.
- Sink seperti itu WAJIB membatasi memorinya dan TIDAK BOLEH menulis ke tabel tujuan sebelum checkpoint selesai untuk melakukannya.
- `arus.jdbc` membatasi buffer per subtask dengan `max_buffered_rows` (bawaan 100.000):
  - Buffer yang penuh ditulis sebagai satu batch ke `spill_table` di tujuan dan di-commit. Batch itu dibuat sink bila belum ada, dan field terlindungi tetap dalam bentuk terlindungi.
  - Committable hanya menyebut id batch dan jumlah barisnya.
  - Sesudah checkpoint selesai, committer menerapkan batch-batch itu berurutan, lalu sisa buffer, lalu menghapus batch-nya, semua dalam satu transaksi.
  - Batch yang semuanya sudah hilang berarti committable itu sudah diterapkan sebelum restore, jadi dilewati. Batch yang hilang sebagian atau kurang baris adalah galat.
  - Batch dari checkpoint yang tidak pernah selesai tidak pernah diterapkan, dan dihapus sesudah 30 hari.
  - Harganya: perubahan yang di-spill ditulis dua kali ke tujuan.

**Tulis bulk (`bulk_write`).** Di PostgreSQL, bawaannya `copy`:
- Upsert satu tabel yang terkumpul dalam satu transaksi commit dikirim dengan `COPY` ke tabel staging sementara milik sesi sink.
- Lalu satu `INSERT … SELECT … ON CONFLICT` memindahkannya ke tabel tujuan, dalam transaksi yang sama.
- Kolom staging bertipe sama dengan parameter upsert baris per baris, dan SELECT memakai ekspresi yang sama (`CAST(… AS jsonb)`), jadi tujuan mengonversi nilai persis seperti pada upsert biasa.
- `DISTINCT ON` key dengan urutan masuk menyisakan perubahan terakhir per baris, sama dengan menjalankan upsert-nya bergantian.
- Titik flush sama dengan jalur baris per baris (pergantian statement di `write_mode: ordered`, truncate, akhir batch spill), jadi urutan terhadap delete tidak berubah.
- Kurang dari 200 upsert, dan semua delete, tetap ditulis baris per baris.
- `batch` menulis baris per baris. MySQL hanya mendukung `batch`; `copy` di MySQL adalah galat validasi.

**Perubahan schema di sumber.** `schema_change` menentukan reaksi pipeline:
- `fail` (bawaan): pipeline berhenti dengan status `SCHEMA_CHANGED`. Pemakai membuat versi pipeline baru, yang di-deploy lewat savepoint, sehingga posisi source tidak hilang.
- `evolve`: perubahan yang aman diteruskan ke tujuan. Yang aman hanya kolom baru yang boleh kosong, dan hanya bila sink menyatakan `schema_evolution: add_column`. Hapus kolom, ganti nama, dan ganti tipe tetap memperlakukan pipeline seperti `fail`.
- `ignore`: kolom baru dibuang, dan dihitung di metrik `schema_dropped_columns_total`.

**Pemetaan tipe.** Schema port memakai tipe logis Arus, bukan tipe database.
- Sink memeriksa tipe lewat `acceptsSchema` (§5.7). Pemetaan yang kehilangan informasi (mis. `numeric(38,10)` ke `double`, atau zona waktu yang terbuang) WAJIB ditolak compiler saat validasi.
- Pemetaan lossy hanya boleh lewat node `schema_cast` eksplisit, supaya keputusan itu terlihat dan diaudit. Kesalahan tipe tidak boleh baru ditemukan saat job berjalan.

**Pemantauan.** Metrik khusus replikasi, di luar metrik §13:
- lag replikasi: waktu tulis di sink dikurangi `committed_at` sumber;
- jumlah baris per operasi;
- jumlah baris yang ditolak sink, beserta alasannya.

Monitor connector (slot, §5.6) tetap berlaku.

**Menambah evaluasi kemudian.** Pipeline replikasi bisa diubah menjadi pipeline dengan evaluasi: versi pipeline baru menyisipkan node (mis. `onnx_infer`) di antara source dan sink. `node_id` source dan sink tetap sama, sehingga posisi source dan state sink dipertahankan lewat savepoint (§5.1, §13).

*Catatan non-normatif:* bila kebutuhan hanya replikasi dan tidak akan pernah lebih, Flink CDC pipeline YAML atau Debezium dengan JDBC sink lebih ringan karena tanpa control plane. Arus berguna bila aliran itu kelak perlu disaring, diperkaya, atau dinilai tanpa ganti alat.


### 5.9 Pemilihan context (`context_dispatch`)
Satu jenis event bisa perlu dinilai oleh beberapa ML context, dan event jenis lain oleh context yang berbeda. Node `context_dispatch` memilih **context mana** yang menilai setiap record. Pemilihan **model** di dalam satu context tetap urusan Route (§7).

```
source → ekstraksi fitur → context_dispatch
                              ├─ FRAUD          → onnx_infer[fraud-route]
                              ├─ CREDIT_RISK    → onnx_infer[credit-risk-route]
                              ├─ CLASSIFICATION → onnx_infer[classification-route]
                              └─ unmatched      → sink
                           → signal_merge → sink
```

```yaml
node: pick-context
type: context_dispatch
key: event_type                    # field record yang menyatakan context
map:
  PAYMENT: [FRAUD, CREDIT_RISK]
  MERCHANT_SIGNUP: [CLASSIFICATION]
when_no_key:                       # key kosong atau nilainya tidak ada di map
  model:
    route: context-route           # model pemilih context, mis. Laya (Lampiran A)
    input: description             # field teks yang dibaca model
    capacity: { max_in_flight: 16, timeout: 2s }   # antrean penuh atau timeout = tidak yakin
  on_uncertain: unmatched_port     # unmatched_port | default
default_contexts: []               # dipakai bila on_uncertain = default
```

**Jalur key (utama).** Bila record membawa key yang ada di `map`, context diambil dari tabel itu.
- Jalur ini tanpa model dan tanpa latensi tambahan, dan record yang sama selalu mendapat context yang sama, termasuk saat replay (§10.1).
- Satu nilai key boleh memetakan ke beberapa context. Record lalu disalin ke semua port context itu.

**Jalur tanpa key.** Untuk record yang tidak membawa key, mis. teks bebas tanpa jenis event, `when_no_key` menentukan perilakunya:
- `model`: model pemilih context membaca field `input` dan memilih satu atau beberapa context.
  - Model ini adalah ML context tersendiri. Pilihan jawabannya adalah daftar context di `map`, outputnya `value_kind: category` (§4.1), dan ia dipanggil lewat Route seperti model lain, sehingga bisa diganti tanpa redeploy dan di-pin saat replay.
  - Jawaban yang tidak yakin (`UNCERTAIN`: model abstain, atau prediction set berisi lebih dari satu context saat hanya satu yang boleh dipilih) mengikuti `on_uncertain`.
  - Gagal atau timeout diperlakukan sama dengan tidak yakin.
  - **Biaya.** Model teks berbasis transformer mahal: ±0,28 core-detik per record pendek untuk encoder seukuran mmBERT-base, dua orde di atas model tabular, dan tidak turun dengan batching (spike `laya-onnx`). Karena itu jalur ini hanya untuk porsi kecil record. Runtime WAJIB memanggil model secara async dengan antrean berkapasitas tetap (`capacity`). Record yang tidak mendapat tempat di antrean, atau melewati timeout, diperlakukan sebagai tidak yakin dan dihitung di metrik `context_dispatch_model_skipped_total{node_id, reason}`. Model ini tidak boleh menahan jalur key.
  - Kapasitas adalah batas yang disengaja, bukan target yang dikejar dengan menambah mesin. Bila porsi record yang terlewat terlalu besar, jalan keluarnya model pemilih yang lebih kecil atau lebih banyak record yang membawa key.
  - Session model dimuat sekali per TaskManager dan dipakai bersama semua subtask (±1,2 GiB per session untuk model di atas). Release baru dimuat di latar belakang sebelum Route berpindah.
- `unmatched_port`: tanpa model. Record langsung keluar lewat port `unmatched`. Pipeline yang semua record-nya punya key memakai ini.

**Port dan pemeriksaan compiler.**
- Node punya satu port output per context yang disebut di `map`, ditambah port `unmatched`.
- Node `onnx_infer` di belakang port sebuah context WAJIB memakai Route yang melayani context itu (§6.5).
- Pilihan jawaban model pemilih context WAJIB sama dengan daftar context di `map`. Gerbang kompatibilitas Route (§7.3) menolak release dengan pilihan jawaban yang berbeda.
- Compiler WAJIB menolak pipeline bila port `unmatched` tidak tersambung.
- Editor menyediakan uji kering atas sampel data: sebaran per context, porsi record lewat jalur key vs model, jumlah `unmatched`, dan perkiraan kebutuhan CPU jalur model pada rate sumber.

**Label pemilih context.** Label "context mana yang benar" dikumpulkan dari perutean manual:
- Record yang keluar lewat `unmatched`, termasuk yang tidak yakin, masuk antrean tinjauan di control plane. Operator memilih context-nya, dan pilihan itu menjadi feedback (§10.2) untuk signal kategori pemilih context.
- Karena label dari antrean ini hanya berisi kasus sulit, sebagian kecil record yang dirutekan model juga diambil acak untuk ditinjau. Tanpa itu, assessment hanya mengukur kasus sulit dan tidak bisa menghitung akurasi keseluruhan.
- Context yang dipilih operator tidak mengubah record yang sudah lewat. Record itu dievaluasi ulang hanya lewat replay (§10.1) bila diminta.

**Penggabungan.** `signal_merge` di belakang dispatch WAJIB memakai hasil dispatch sebagai daftar context yang diharapkan untuk record itu:
- context yang terpilih tetapi tidak menghasilkan signal tampil sebagai `NOT_EVALUATED`;
- context yang memang tidak terpilih tidak tampil sama sekali.

**Fitur stateful dan data latih.** Dispatch mengubah apa yang dilihat state sebuah context.
- Fitur stateful yang dihitung **setelah** dispatch hanya melihat event yang dikirim ke context itu. Fitur yang dihitung **sebelum** dispatch melihat semua event.
- Dataset version untuk sebuah context WAJIB dibentuk dengan dispatch yang sama dengan pipeline yang memakainya: versi pipeline (pemetaan key) dan, bila jalur model dipakai, release model pemilih context. Keduanya tercatat di lineage dataset (§6.2).
- Mengganti release model pemilih context mengubah data yang masuk ke context di belakangnya. Route Registry WAJIB memperingatkan bahwa assessment context-context itu dibuat atas dispatch yang berbeda.
- Subject key boleh berbeda per cabang. Fitur stateful bersama sebelum dispatch hanya mungkin untuk subject key yang sama.

**Perubahan.** `map` adalah bagian definisi pipeline: mengubahnya = versi pipeline baru, di-deploy lewat savepoint (§13), dan state tiap cabang tetap karena `node_id` tidak berubah. Model pemilih context berganti hot lewat Route-nya.


### 5.10 Perlindungan field sensitif
Field sensitif di dalam data (mis. NIK, nomor kartu, password, token) dilindungi **di batas source**: dienkripsi atau dibuang begitu record dibaca, dan hanya bisa didekripsi di sink yang diizinkan. Node transform, inference, state Flink, checkpoint, dataset, dan signal store hanya pernah melihat ciphertext. Ini berbeda dengan kredensial koneksi connector, yang diatur sebagai referensi secret (§12).

```yaml
source:
  type: cdc
  connector: arus.cdc-postgres@1.2.0
  protect:
    key: secret://arus/pii-key            # referensi secret store; tidak pernah di definisi pipeline
    fields:                               # tambahan atas tanda dari katalog schema sumber
      card_number: { mode: randomized }    # bawaan
      nik:         { mode: deterministic }
      phone:       { mode: token }         # tidak pernah didekripsi
      password:    { mode: drop }
      complaint:   { mode: redact, patterns: [nik, card, email, phone] }   # teks bebas
      full_name:   { mode: scramble }                    # nilai palsu, tipe dan bentuk tetap
      mobile:      { mode: scramble, keep_first: 4 }
      birth_date:  { mode: scramble, shift_days: 90 }
      profile:     { mode: scramble, keys: [nik, email] }  # jsonb: hanya nilai di bawah key ini
    derive:                                # dihitung dari plaintext sebelum enkripsi
      card_bin: "SUBSTRING(card_number FROM 1 FOR 6)"
sink:
  type: jdbc
  decrypt: [card_number, nik]              # eksplisit per sink
```

**Mode.**

| Mode | Isi field setelah source | Boleh dipakai untuk |
|---|---|---|
| `randomized` (bawaan) | AEAD bernonce 192 bit (XChaCha20-Poly1305 atau XAES-256-GCM): nilai sama menghasilkan ciphertext berbeda | diteruskan, cek null, `decrypt` di sink |
| `deterministic` | AES-SIV: nilai sama menghasilkan ciphertext sama, dan bisa didekripsi | seperti `randomized`, ditambah cek kesamaan, `subject_key`, key `context_dispatch`, dedup, join |
| `token` | HMAC-SHA256: nilai sama menghasilkan token sama, ukuran tetap 37 B, **tidak bisa didekripsi** | seperti `deterministic`, kecuali `decrypt`; sink selalu menerima token |
| `redact` | teks bebas dengan pola PII diganti penanda (`[NIK]`, `[CARD]`, `[EMAIL]`, `[PHONE]`) | seperti field biasa, termasuk dibaca model teks; lihat **Redaksi** di bawah |
| `scramble` | nilai palsu dengan tipe dan bentuk yang sama (HMAC berkunci): nilai sama menghasilkan nilai palsu sama, **tidak bisa dikembalikan** | seperti field biasa; untuk data uji, salinan dev/staging, dan analitik yang tidak butuh nilai asli; lihat **Scramble** di bawah |
| `drop` | field dibuang | tidak ada; field tidak pernah masuk pipeline |

`deterministic` dan `token` membocorkan kesamaan nilai (dua record dengan NIK sama terlihat sama). Karena itu keduanya harus dipilih eksplisit per field. Pilih `token` bila field cukup dicocokkan dan tidak perlu dibaca kembali di sink mana pun.

AES-GCM dengan nonce acak 96 bit tidak dipakai untuk `randomized`: batasnya ±2³² enkripsi per kunci (NIST SP 800-38D), yang tercapai dalam hitungan jam pada throughput tinggi, sementara rotasi berdasarkan jumlah pemakaian butuh hitungan bersama antar-subtask. Nonce 192 bit praktis tanpa batas per kunci.

**Redaksi.** Field teks bebas (deskripsi, keluhan) bisa memuat NIK atau nomor kartu di dalam kalimat. Mengenkripsinya membuat model teks tidak bisa membacanya, sedangkan membiarkannya membocorkan PII. Mode `redact` mengganti pola PII di dalam teks dan membiarkan sisanya terbaca.
- Pola bawaan: `nik` (16 digit), `card` (13–19 digit yang lolos cek Luhn, dengan atau tanpa pemisah), `email`, dan `phone` (format Indonesia dan internasional). Pola tambahan didaftarkan di katalog schema sumber.
- Redaksi terjadi di operator source, di tempat yang sama dengan enkripsi, sehingga teks asli tidak menyeberang jaringan atau masuk state.
- **Redaksi bersifat upaya terbaik.** Pola tidak menangkap semua bentuk (NIK yang ditulis terpisah spasi, nomor yang dieja dengan kata). Field `redact` TIDAK BOLEH dianggap setara field terenkripsi: ia boleh masuk dataset dan signal store sebagai teks.
- Control plane menjalankan audit sampel berkala atas nilai hasil redaksi dengan detektor yang lebih luas. Temuan dilaporkan ke pemilik katalog dan menjadi dasar menambah pola. Jumlah penggantian per pola dihitung di metrik `redact_matches_total{field, pattern}`.

**Scramble.** Masking untuk salinan data yang tetap harus terlihat dan berperilaku seperti data asli, mis. database staging, data uji, atau demo. Tipe kolom tidak berubah, sehingga target memakai tipe kolom yang sama dengan sumber (bukan `bytea`).
- Teks: setiap digit diganti digit, setiap huruf diganti huruf dengan kapitalisasi sama, dan spasi serta tanda baca tetap. Email tetap berbentuk email, nomor telepon tetap berbentuk nomor telepon, dan panjangnya (dalam karakter) tidak berubah, sehingga tetap muat di `varchar(n)`.
- `INT`, `BIGINT`, `DECIMAL`: digit diganti; tanda, jumlah digit, dan skala tetap; digit pertama tetap bukan nol.
- `DATE`, `TIMESTAMP`, `TIMESTAMP_LTZ`: digeser 1 sampai `shift_days` hari (bawaan 30) maju atau mundur; jam tetap.
- `JSON` (mis. `jsonb`): struktur, nama key, boolean, dan null tetap. Setiap daun teks dan angka di-scramble seperti di atas, masing-masing sendiri, sehingga email yang sama ter-scramble sama di dokumen mana pun. Daun teks berbentuk tanggal ISO (`1990-05-15`, boleh diikuti jam) digeser seperti tanggal, supaya tetap tanggal yang sah. Dengan `keys: [..]`, hanya nilai di bawah key itu (di kedalaman mana pun, beserta seluruh isinya) yang di-scramble; sisanya tetap.
- Tipe lain (`BOOLEAN`, `FLOAT`, `DOUBLE`, `BYTES`, `TIME`) ditolak compiler.
- `keep_first` dan `keep_last` membiarkan sejumlah huruf/digit di awal atau akhir apa adanya, mis. BIN kartu atau empat digit terakhir. Tanda baca tidak dihitung, jadi `keep_last: 4` pada `4111-1111-1111-1234` menyisakan `1234`. Bila yang disisakan lebih dari setengah huruf/digit nilai itu, tidak ada yang disisakan, supaya nilai pendek tidak terbuka utuh.
- Deterministik dan berkunci: HMAC-SHA256 dengan kunci `token` atas nama kolom dan nilainya. Nilai sama di kolom sama selalu menghasilkan nilai palsu sama, jadi update CDC, pengulangan, dan join antar-tabel atas kolom itu tetap cocok. Tanpa kunci, nilai palsu tidak memberi tahu apa pun tentang nilai asli. Rotasi kunci `token` mengubah semua nilai palsu, seperti token.
- **Tidak satu-satu.** Dua nilai berbeda bisa menghasilkan nilai palsu yang sama, terutama nilai pendek. Karena itu kolom primary key tidak boleh di-`scramble` (compiler menolak; pakai `deterministic` atau `token`), dan constraint `UNIQUE` di target atas kolom ter-scramble bisa dilanggar.
- Bentuk dan sebagian nilai (`keep_*`, tanggal ±`shift_days`) tetap terbuka. `scramble` lebih kuat dari `redact` tetapi lebih lemah dari mode enkripsi, dan tidak bisa di-`decrypt`.

**Di mana enkripsi terjadi.** Runtime Arus membungkus output plugin source dan melindungi field di **operator yang sama**, sebelum record diserialisasi. Dengan begitu plaintext tidak pernah menyeberang jaringan antar-operator dan tidak pernah masuk state atau checkpoint.
- Kode plugin source sendiri tetap melihat plaintext. Itu tidak bisa dihindari, dan karena itu hanya admin yang boleh memasang plugin (§5.7).
- Schema port menandai field terlindungi beserta modenya, sehingga compiler dan editor tahu field itu bukan data yang bisa dibaca.

**Siapa yang menandai.** Field sensitif ditandai di **katalog schema per sumber** (tabel atau topik) yang dikelola control plane, bukan per pipeline. Dengan begitu tidak ada pipeline baru yang lupa menandainya.
- Setiap pipeline yang membaca sumber itu mewarisi tanda dan modenya.
- `protect.fields` di pipeline hanya boleh **menambah** field atau **memperketat** mode (`redact` → `scramble` atau mode enkripsi apa pun, `scramble` → `token` atau `randomized`, `deterministic` → `token`, `deterministic` → `randomized`, mode apa pun → `drop`). `scramble` di atas `scramble` katalog hanya boleh menyisakan lebih sedikit (`keep_first`, `keep_last`), menggeser lebih jauh (`shift_days`), dan menambah `keys` (atau menghapus `keys` agar semua daun JSON di-scramble). Menghapus tanda atau melonggarkan mode di pipeline ditolak compiler.
- Mengubah tanda di katalog membutuhkan peran khusus (§12) dan diaudit, seperti `decrypt`.
- Kolom baru yang muncul dari perubahan schema sumber dan belum ditinjau di katalog ditandai `unreviewed`. Editor memperingatkan sampai kolom itu ditinjau.

**Pemeriksaan compiler.** Compiler WAJIB menolak setiap pemakaian field terlindungi selain yang diizinkan modenya, antara lain:
- sebagai fitur di `feature_mapping` node `onnx_infer`, dan sebagai input model pemilih context (§5.9);
- di ekspresi `map`/`filter`, kecuali cek null dan, untuk `deterministic` dan `token`, cek kesamaan;
- di evidence, provenance `features`, dan explanation (§8);
- di sink `dataset` dan `signal_store`, kecuali sebagai ciphertext. Sink yang tidak menyebut field itu di `decrypt` menerima ciphertext apa adanya.

**Turunan.** `derive` adalah satu-satunya jalan bagi node lain untuk memakai informasi dari field sensitif, mis. BIN kartu atau domain email.
- Ekspresinya dihitung dari plaintext di operator source, lalu hasilnya menjadi field biasa.
- Turunan ditulis eksplisit di definisi pipeline, tampil di review, dan setiap perubahannya diaudit. Membuka sebagian informasi selalu keputusan yang disengaja.
- Turunan yang mengembalikan field utuh (mis. `substr` sepanjang nilai) ditolak compiler.

**Dekripsi.**
- Hanya sink yang menyebut field di `decrypt` yang mendekripsi, dan dekripsi terjadi di operator sink, tepat sebelum ditulis.
- Menambah atau mengubah `decrypt` membutuhkan peran khusus (§12) dan diaudit.
- Sink `dataset` dan `signal_store` TIDAK BOLEH memakai `decrypt`.
- Field `token` di `decrypt` ditolak compiler.

**Kunci.**
- Kunci diambil dari secret store lewat referensi, per source.
- Setiap ciphertext membawa `key_id`, sehingga rotasi kunci tidak merusak data lama, termasuk data di state dan checkpoint. Format keyset Tink memenuhinya dengan prefiks 5 byte di setiap ciphertext.
- Kunci `deterministic`, `randomized`, dan `token` dipisah satu sama lain.
- Nama field menjadi *associated data* enkripsi, sehingga ciphertext yang dipindah ke field lain gagal didekripsi.
- **Rotasi kunci `deterministic` mengubah token.** Nilai yang sama menghasilkan token lain setelah rotasi. Akibatnya keyed state per subject terbelah, dan dedup serta join antara data lama dan baru gagal. Data lama tetap bisa didekripsi, tetapi kesamaannya hilang. Hal yang sama berlaku untuk kunci `token`.
- Karena itu kunci `deterministic` dan `token` **berumur panjang dan tidak dirotasi terjadwal**. Rotasinya hanya lewat versi pipeline baru yang di-deploy lewat savepoint (§13), yang menokenisasi ulang state dari savepoint (State Processor API) sebelum job baru berjalan. Sink yang menyimpan token lama harus dimigrasi di luar Arus, atau menerima bahwa data lama dan baru tidak lagi cocok. Rotasi darurat (kunci bocor) memakai jalan yang sama.
- Kunci `randomized` boleh dirotasi kapan saja: kunci baru menjadi primary, kunci lama tetap di keyset untuk dekripsi.

**Runtime.**
- Runtime WAJIB memakai DRBG sebagai `SecureRandom` bawaan. Di Linux, bawaan JDK adalah NativePRNG, yang membuat enkripsi `randomized` jauh lebih mahal (±1,6 µs per nonce, dibanding 0,34 µs; spike `field-protect`).
- `subject_key` dari field `deterministic` dibawa sebagai key biner dengan `equals`/`hashCode` atas isinya. Flink menolak `byte[]` sebagai key, dan Base64 memperbesar state.
- Biaya terukur di spike, dengan DRBG: ±1,2–1,4 µs per enkripsi `randomized` (nonce 192 bit; ±0,9 µs dekripsi), ±0,5 µs `deterministic` (AES-SIV), ±0,25 µs `token` (HMAC). Ciphertext `randomized` 45 B lebih besar dari plaintext, `deterministic` 21 B. State dan checkpoint ±2,6× lebih besar. Tidak ada plaintext di file checkpoint (0 dari 6000 sampel).
- Log, metrik, pesan error, dan uji kering editor TIDAK BOLEH memuat plaintext. Pratinjau sampel menampilkan field terlindungi sebagai tersamar.

**Replay dan feedback.** Replay (§10.1) membaca ciphertext dari sumbernya dan tidak mendekripsi. Feedback yang merujuk record memakai `record_id`, bukan nilai field terlindungi.

---

## 6. ML lifecycle

### 6.1 Alur
```
ML Context Version ─▶ Dataset Version ─▶ Preparation ─▶ Training Run ─▶ Assessment ─▶ Model Release ─▶ Route
(customer-risk@2)     (customer-risk-v12)                               (asm-2026-001)  (risk-model-v8)   (customer-risk-route)
```
ML context version menetapkan pertanyaannya (§6.5); semua langkah sesudahnya dibuat untuk context version itu. Mengganti dataset → training & assessment ulang → release baru → route dipindah. Pipeline tidak berubah selama context version sama (§7.3).

### 6.2 Dataset
- Sumber: unggahan file, sink `dataset` dari pipeline, atau snapshot tabel.
- Dataset version immutable: schema, jumlah baris, hash isi, statistik ringkas, lineage (pipeline/sink/rentang waktu).
- Label: kolom label opsional; bisa ditambahkan dengan join ke data `feedback` saat membentuk version.
- Dataset version yang dibentuk dari pipeline dengan `context_dispatch` mencatat versi pipeline itu dan, bila jalur model dipakai, release model pemilih context, karena keduanya menentukan event mana yang masuk ke context (§5.9).
- Disimpan sebagai Parquet/Iceberg di object storage.

### 6.3 Preparation, training, assessment
- **Preparation** berversi: validasi, feature mapping, preprocessing (scaler, encoder, imputasi), split (acak/berbasis waktu/berbasis grup subject). Preprocessing WAJIB dapat diekspor ke ONNX bersama model (sklearn `Pipeline`).
- **Training Run**: satu/lebih kandidat algoritma + hyperparameter (grid/acak). Per signal type: unsupervised (`ANOMALY`: IsolationForest, LOF, …) atau supervised (`SUSPECT`: classifier; type kategori: classifier multi-kelas). Output dikalibrasi (`CalibratedClassifierCV` atau setara) agar `value_kind = probability` bila memungkinkan.
- **Assessment**: metrik pada split uji per signal type (AUC, precision/recall pada threshold, Brier/kalibrasi; untuk unsupervised: laju flag pada data acuan, stabilitas); perbandingan dengan release yang sedang dirujuk route; **rekomendasi threshold** (`uncertain`, `active`).
- Bila release memakai fitur stateful, metrik assessment WAJIB juga dilaporkan **per state subject** (`cold` = belum punya riwayat, `warm`). Di data latih, record cold hanya sebagian kecil, sehingga rata-rata keseluruhan bisa menutupinya. Di awal stream atau setelah state hilang, hampir semua record cold. Spike fraud-onnx: FPR keseluruhan 0,5%, tetapi FPR record cold 45%.
- Training & assessment berjalan di arus-trainer; tidak di Flink.

### 6.4 Model Release
Isi release (immutable):
| Bagian | Isi |
|---|---|
| Artefak | ONNX (preprocessing + model + kalibrasi dalam satu graph), `sha256`, opset |
| ML context version | context yang dijawab release ini (§6.5). Kontrak input dan output berasal dari sana. |
| Kontrak input | salinan definisi fitur dari feature set version context: nama, tipe, bentuk, nullable, nilai imputasi bila ada; **aturan cold-start** untuk fitur stateful (nilai bagi subject tanpa riwayat). Disalin ke manifest supaya runtime tidak bergantung pada registry saat memuat release. Trainer dan runtime WAJIB menerapkan aturan yang sama, dan nilainya diambil dari distribusi data latih (mis. median), bukan batas atas atau nilai sentinel. |
| Kontrak output | signal type yang dihasilkan (sesuai context), `value_kind`, nama tensor output |
| Threshold bawaan | dari assessment; dapat dioverride di route |
| Baseline evidence | statistik fitur dari data training (mis. median, p5/p95) untuk evidence perbandingan |
| Lineage | ML context version, dataset version, preparation version, training run, assessment |
| Uji kesetaraan | hasil perbandingan output sklearn vs ONNX pada sampel acuan (toleransi tercatat) |

Lifecycle:
```
CANDIDATE ─▶ VALIDATED ─▶ RELEASED ─▶ DEPRECATED ─▶ RETIRED
     └─(gagal validasi/kesetaraan)─▶ REJECTED
```
| Transisi | Gerbang |
|---|---|
| CANDIDATE → VALIDATED | Artefak termuat ONNX Runtime, kontrak I/O sama dengan ML context version-nya, uji kesetaraan lolos. |
| VALIDATED → RELEASED | Disetujui pengguna berdasarkan assessment. |
| RELEASED → DEPRECATED | Tidak lagi target utama route mana pun; masih boleh dipakai replay/rollback. |
| DEPRECATED → RETIRED | Tidak dirujuk route mana pun; artefak disimpan sesuai retensi audit. |


**Release eksternal.** Release BOLEH dibuat di luar arus-trainer, mis. classifier teks dari Laya untuk pemilih context (§5.9), dengan syarat yang sama dengan release bawaan:
- artefaknya ONNX (P7). Model yang hanya berjalan di PyTorch atau framework lain TIDAK BOLEH dimuat di data plane;
- manifest lengkap sesuai tabel di atas, dengan context version-nya;
- uji kesetaraan output framework asal vs ONNX pada sampel acuan, atas nilai mentah (logit atau skor) dengan toleransi, bukan hanya label. Ekspor yang salah bisa tetap memberi label sama sambil menggeser probabilitas (spike `laya-onnx`: exporter TorchScript menggeser logit sampai 2,4);
- untuk model teks, langkah penyusun input ikut di artefak dan di uji kesetaraan: `tokenizer.json`, template pertanyaan yang sudah di-tokenisasi, dan aturan serialisasi input. Uji kesetaraan mencakup token id yang dihasilkan runtime, bukan hanya output model;
- assessment dijalankan Arus atas dataset version milik context itu, bukan hanya angka dari pembuatnya.

Release eksternal masuk sebagai `CANDIDATE` dan menjalani lifecycle yang sama.

### 6.5 ML context dan feature set
**ML context** adalah pertanyaan yang dijawab model: hal apa yang dinilai, dengan masukan apa, dan keluarannya berarti apa. Context dimiliki satu domain dan berversi (`customer-risk@2`). Makna domain ada di isi context buatan pemakai, bukan di engine (P1).

| Isi context version | Contoh |
|---|---|
| Subject key | `account_id` |
| Feature set version | `txn-features@4` |
| Signal type yang dihasilkan | `ANOMALY` (dan `value_kind` yang dijanjikan) |
| Definisi label | arti `POSITIVE`/`NEGATIVE`, wajib bila context menghasilkan `SUSPECT` |
| Aturan input | perilaku fitur hilang (`on_missing`) dan record tidak berurutan |

- Setiap perubahan isi = context version baru. Context version immutable (P5).
- Dataset version, release, dan route revision masing-masing terikat ke **tepat satu** context version. Inilah yang membuat lineage P4 utuh: dari signal ke route revision, release, dataset version, sampai definisi pertanyaannya.
- **Context vs Route.** Context menjawab "pertanyaannya apa" dan jarang berubah. Route menjawab "model mana yang menjawab sekarang" dan sering berubah. Satu Route melayani satu context.

**Feature set** adalah definisi fitur berversi milik domain, dipakai oleh satu atau lebih context. Per fitur: nama, tipe, bentuk, nullable, asal (field record atau turunan stateful seperti selisih waktu dengan transaksi sebelumnya per subject), dan aturan cold-start. Trainer membentuk fitur dari definisi ini, dan release menyalinnya ke manifest (§6.4), sehingga trainer dan runtime tidak bisa berbeda tanpa ketahuan. Spike fraud-onnx: FPR record cold 45% karena aturan cold-start trainer dan runtime tidak satu sumber.

**Berbagi model antar-domain.** `MODEL.visibility` bernilai `domain` (bawaan) atau `shared`.
- Release dari model `shared` boleh menjadi target route di domain lain, dengan syarat route itu melayani context version yang sama dengan release. Context-nya tetap milik domain asal.
- Release membawa baseline evidence yang diturunkan dari data latih, dan evidence itu ikut keluar di signal (§8.3). Mengubah model menjadi `shared` WAJIB dikonfirmasi dengan peringatan itu, dan diaudit.
- Hanya model yang bisa `shared`. ML context dan feature set selalu milik satu domain. Route domain lain yang menargetkan release model `shared` merujuk context version asalnya secara baca-saja: domain itu tidak bisa mengubah context, membentuk dataset, atau melatih model untuknya.
- Route selalu satu domain dengan pipeline yang memakainya. Pipeline hanya boleh merujuk route di domainnya sendiri.
- Pindah domain tidak didukung. Entitas dibuat ulang di domain baru (salin definisi), dan riwayat serta lineage lama tetap di domain asal.

---

## 7. Route

### 7.1 Definisi
Route adalah **pointer bernama** dari node inference ke release. Contoh:

```yaml
route: customer-risk-route
revision: 5
context: customer-risk@2            # ML context version (§6.5): kontrak I/O yang dijanjikan ke pipeline
default:
  target: risk-model-v8
  shadow: risk-model-v9             # opsional
rules:                              # opsional, dievaluasi berurutan
  - match: { field: region, eq: "EU" }
    target: risk-model-eu-v3
    thresholds:                     # opsional, override per rule (prioritas: rule > route > release)
      ANOMALY: { uncertain: 0.55, active: 0.8 }
canary:                             # opsional
  release: risk-model-v9
  percent: 10
  by: subject_key                   # hash deterministik → subject yang sama selalu ke release yang sama
thresholds:                         # opsional, override threshold bawaan release
  ANOMALY: { uncertain: 0.5, active: 0.75 }
```

### 7.2 Revisi & audit
- Setiap perubahan route = revisi baru immutable (`route@rev`), dengan pengubah, waktu, dan alasan.
- Rollback = revisi baru yang menunjuk release sebelumnya.
- Perubahan route diterbitkan sebagai event `arus.route.changed` (§11.2).

### 7.3 Gerbang kompatibilitas
Route Registry WAJIB menolak revisi bila salah satu release target (default, rule, canary, shadow) tidak memenuhi:
1. **Context**: release dibuat untuk context version yang sama dengan `context` route. Kontrak input (feature set version) dan output (signal type, `value_kind`) mengikuti dari sana.
2. **Preprocessing**: tertanam di graph ONNX (sehingga input = fitur mentah sesuai feature set).
3. **Manifest**: definisi fitur dan aturan cold-start di manifest sama dengan feature set version context (hash cocok).
4. **Threshold**: tersedia untuk setiap signal type (dari release atau override route). Bila release baru ber-`value_kind = score`, revisi WAJIB menyertakan threshold eksplisit.

Perubahan yang tidak kompatibel = context version baru (`customer-risk@3`) → route pindah context lewat revisi yang juga mengubah pipeline (feature mapping) → redeploy pipeline.

### 7.4 Aturan pencocokan
`rules` mencocokkan field record (`eq`, `in`, `prefix`, `range`). Ini satu-satunya mekanisme "model berbeda per segmen data". Pemakai multi-tenant (mis. attendance) memakai `tenant_id` sebagai field biasa di sini; engine tidak mengenal konsep tenant (P1).

### 7.5 Penerapan di runtime
- Route Registry menerbitkan revisi → runtime menerimanya sebagai **broadcast state**.
- Artefak release baru dimuat dan dipanaskan di latar belakang; baru dipakai setelah siap. Record yang sedang diproses memakai revisi yang di-resolve di awal (§5.4).
- Perubahan route TIDAK BOLEH memerlukan restart job.
- **Start dan restore.** Broadcast state ikut checkpoint, tetapi session ONNX tidak. Saat restore, runtime WAJIB mulai memanaskan release dari broadcast state yang dipulihkan (di `initializeState`), tanpa menunggu record pertama. Selama subtask belum punya revisi aktif sama sekali, record DITAHAN sampai pemanasan selesai (dengan batas waktu, setelah itu `NOT_EVALUATED`). Perubahan route pada job yang sedang berjalan tidak pernah menahan record. (Spike: tanpa aturan ini, 100 record pertama setelah restore keluar `NOT_EVALUATED`; dengan aturan ini, 0.)
- **Gerbang vs pemanasan.** Gerbang kompatibilitas (hash, kontrak) dijalankan sinkron dan deterministik di jalur broadcast, sehingga semua subtask menerima/menolak revisi yang sama. Pembuatan session ONNX dan warm-up WAJIB berjalan di luar thread operator; tiap subtask menukar revisi setelah session siap. Provenance mencatat revisi yang **benar-benar dipakai**. (Spike `spike/fraud-onnx`: membuat session tree ensemble 300 pohon butuh 29 dtk di ORT Java 1.20 dan memblokir stream bila dilakukan di thread operator.)

| Perubahan | Dampak |
|---|---|
| Pindah release / canary / shadow / threshold (context version sama) | **Hot**, via broadcast state |
| Ubah DAG pipeline / feature mapping / context version | **Redeploy** job dengan savepoint |

---

## 8. Universal Signal Contract v1

### 8.1 Evaluation Result
```json
{
  "contract_version": "1.0",
  "evaluation_id": "ev_7f3a…",
  "record_id": "att_987",
  "subject": { "key": "customer_id", "value": "c_123" },
  "occurred_at": "2026-12-04T07:58:12Z",
  "evaluated_at": "2026-12-04T07:58:13Z",
  "status": "COMPLETED",
  "summary": "SIGNALED",
  "signals": [ /* §8.2 */ ],
  "evidence": [ /* §8.3 */ ],
  "provenance": { /* §8.5 */ }
}
```
`status`: `COMPLETED | PARTIAL | FAILED`.

### 8.2 Signal
```json
{
  "type": "ANOMALY",
  "state": "ACTIVE",
  "value": 0.82,
  "value_kind": "probability",
  "thresholds": { "uncertain": 0.5, "active": 0.75 },
  "evidence_refs": ["e1"],
  "explanation": { "key": "core.anomaly.feature_deviation", "params": { "feature": "distance_km", "value": 12.4 } },
  "source": { "node": "risk-infer", "release": "risk-model-v8", "role": "active" }
}
```
Signal yang dijanjikan kontrak tetapi tidak dapat dinilai WAJIB muncul dengan `NOT_EVALUATED`.

Signal kategori (§4.4) memakai field `class`/`classes` dan `probabilities` sebagai pengganti `value` dan `thresholds`:
```json
{
  "type": "shop.MERCHANT_CATEGORY",
  "state": "UNCERTAIN",
  "value_kind": "category",
  "cardinality": "single",
  "class": "electronics",
  "probabilities": { "electronics": 0.48, "telco": 0.41, "other": 0.11 },
  "prediction_set": ["electronics", "telco"],
  "alpha": 0.1,
  "abstain": false,
  "source": { "node": "merchant-classify", "release": "merchant-cls-v3", "role": "active" }
}
```
- `prediction_set` adalah semua kelas yang masih mungkin pada tingkat `alpha`.
- `abstain` berarti model menolak memutuskan.
- Untuk `cardinality: multi`, `class` diganti `classes` (kelas yang terpilih).

### 8.3 Evidence
```json
{ "id": "e1", "kind": "feature", "name": "distance_km", "value": 12.4,
  "baseline": { "p95": 1.8 }, "source": "risk-model-v8" }
```
`kind`: `feature | rule | comparison | reference`. Evidence ONNX diambil dari fitur input yang paling menyimpang dari baseline release (top-k, dikonfigurasi). Evidence node bawaan berupa `rule` (aturan yang terlanggar) atau `reference` (`record_id` duplikat). Evidence SEBAIKNYA tidak memuat data pribadi melebihi yang perlu; boleh berupa referensi.

### 8.4 Explanation
`key` + `params`, dirender konsumen dari katalog terjemahan. Katalog `core.*` disediakan engine; release dan node boleh mendaftarkan kunci sendiri.

### 8.5 Provenance
```json
{
  "engine_version": "0.1.0",
  "pipeline": { "id": "attendance-checkin", "version": "4", "node": "risk-infer" },
  "context": "customer-risk@2",
  "route": { "name": "customer-risk-route", "revision": 5, "rule": "default" },
  "release": { "id": "risk-model-v8", "artifact_hash": "sha256:…" },
  "assessment": "asm-2026-001",
  "dataset_version": "customer-risk-v12",
  "features": { "distance_km": 12.4, "hour_of_day": 7 },
  "missing_features": [],
  "subject_state": { "history": "cold", "imputed": ["secs_since_prev"] },
  "dispatch": { "node": "pick-context", "method": "key", "key": "PAYMENT", "contexts": ["FRAUD", "CREDIT_RISK"] },
  "shadow": [ { "release": "risk-model-v9", "value": { "ANOMALY": 0.64 } } ],
  "timings_ms": { "infer": 3, "total": 5 }
}
```
- `features` = nilai fitur yang **benar-benar** masuk ke model (termasuk hasil `window_aggregate`). Ini WAJIB disimpan (minimal di signal store) agar evaluasi dapat direproduksi walau state jendela waktu sudah berubah.
- `subject_state` mencatat apakah fitur stateful berasal dari riwayat atau dari aturan cold-start release, sehingga signal pada subject baru bisa dibedakan saat review. Nilai `history`: `warm` (riwayat lengkap), `cold` (belum ada riwayat, memakai aturan cold-start), `partial` (riwayat mungkin tidak urut atau belum lengkap, mis. buffer snapshot penuh, §5.4).
- Hasil shadow tidak tampil di `signals`.
- `dispatch` hanya ada bila record melewati `context_dispatch` (§5.9). `method: key` mencatat nilai key. `method: model` mencatat route revision dan release model pemilih context beserta signal kategorinya (`probabilities`, `prediction_set`, `abstain`), sehingga bisa dilacak kenapa sebuah record tidak dinilai oleh context tertentu.

### 8.6 Versi kontrak
Aditif → minor. Ubah makna/hapus field → major; dua major didukung paralel selama transisi. Konsumen WAJIB mengabaikan field tak dikenal.

---

## 9. Registry & penyimpanan

| Data | Penyimpanan (v0.1) |
|---|---|
| Registry (pipeline, dataset meta, run, assessment, release, route, signal type, audit) | PostgreSQL |
| Artefak ONNX, dataset version, laporan | Object storage S3-compatible (MinIO), beralamat hash |
| Signal store (Evaluation Result + provenance) | Sink `signal_store`: Iceberg/Parquet untuk analitik; opsional PostgreSQL/OLAP untuk kueri cepat |
| State runtime | Flink state backend (RocksDB) + checkpoint di object storage |

Aturan:
- Entitas yang dirujuk evaluasi tersimpan tidak dihapus fisik; status `retired`.
- Retensi bawaan, bisa diubah per domain:
    - signal store: 90 hari;
    - dataset version yang dirujuk release, dengan status apa pun: disimpan selama release itu ada (P4);
    - artefak release: mengikuti retensi audit.
- Semua perubahan registry diaudit.

### 9.1 Model registry
```mermaid
erDiagram
  DOMAIN ||--o{ PIPELINE : owns
  DOMAIN ||--o{ ML_CONTEXT : owns
  DOMAIN ||--o{ FEATURE_SET : owns
  DOMAIN ||--o{ DATASET : owns
  DOMAIN ||--o{ MODEL : owns
  DOMAIN ||--o{ ROUTE : owns
  PIPELINE ||--o{ PIPELINE_VERSION : versions
  ML_CONTEXT ||--o{ ML_CONTEXT_VERSION : versions
  FEATURE_SET ||--o{ FEATURE_SET_VERSION : versions
  DATASET ||--o{ DATASET_VERSION : versions
  MODEL ||--o{ MODEL_VERSION : "versions (release)"
  ROUTE ||--o{ ROUTE_REVISION : revisions
  ML_CONTEXT_VERSION }o--|| FEATURE_SET_VERSION : uses
  ML_CONTEXT_VERSION }o--|{ SIGNAL_TYPE : emits
  DATASET_VERSION }o--|| ML_CONTEXT_VERSION : "built for"
  MODEL }o--|| ML_CONTEXT : answers
  TRAINING_RUN }o--|| DATASET_VERSION : "trains on"
  TRAINING_RUN ||--o{ MODEL_VERSION : produces
  ASSESSMENT }o--|| MODEL_VERSION : assesses
  MODEL_VERSION }o--|| ML_CONTEXT_VERSION : "built for"
  ROUTE }o--|| ML_CONTEXT : serves
  ROUTE_REVISION }o--|| ML_CONTEXT_VERSION : pins
  ROUTE_REVISION }o--|{ MODEL_VERSION : targets
  PIPELINE_VERSION }o--o{ ROUTE : references

  DOMAIN {
    uuid domain_id PK
    string domain_key UK
    string name
    string description
    string status
  }
  ML_CONTEXT {
    uuid context_id PK
    uuid domain_id FK
    string context_key
    string status
  }
  ML_CONTEXT_VERSION {
    uuid context_version_id PK
    uuid context_id FK
    int version
    string subject_key
    uuid feature_set_version_id FK
    json label_definition
    json input_rules
  }
  FEATURE_SET_VERSION {
    uuid feature_set_version_id PK
    uuid feature_set_id FK
    int version
    json features
    string content_hash
  }
  DATASET_VERSION {
    uuid dataset_version_id PK
    uuid dataset_id FK
    int version
    uuid context_version_id FK
    string content_hash
    json lineage
  }
  MODEL {
    uuid model_id PK
    uuid domain_id FK
    uuid context_id FK
    string model_key
    string visibility
  }
  MODEL_VERSION {
    uuid model_version_id PK
    uuid model_id FK
    uuid context_version_id FK
    uuid training_run_id FK
    string artifact_sha256
    string lifecycle
  }
  ROUTE_REVISION {
    uuid route_revision_id PK
    uuid route_id FK
    int revision
    uuid context_version_id FK
    json targets
  }
```

Aturan:
- `*_key` unik per domain (`DOMAIN.domain_key` unik global). Relasi memakai uuid; manusia dan definisi pipeline memakai key.
- Tabel `*_VERSION` dan `ROUTE_REVISION` hanya ditambah, tidak diubah (P5).
- Konsistensi context: `MODEL_VERSION.context_version_id` WAJIB merupakan versi dari `MODEL.context_id`. Ini juga berlaku untuk `ROUTE_REVISION` terhadap `ROUTE`. Release yang menjadi target route revision WAJIB punya context version yang sama dengan revisi itu (§7.3).
- `TRAINING_RUN` memakai dataset version dengan context version yang sama dengan release yang dihasilkannya.
- **Domain bukan tenant.** Runtime, Route, dan Universal Signal tidak membawa domain. Domain hanya dipakai control plane untuk kepemilikan, hak akses (§12), dan tampilan. Kebutuhan per-tenant pemakai tetap lewat field biasa dan aturan Route (§7.4).
- Preparation version, assessment, dan signal type tidak digambar lengkap di sini; isinya mengikuti §6.3 dan §4.

---

## 10. Replay & feedback

### 10.1 Replay
- Menjalankan pipeline (atau sub-DAG inference) atas data historis: rentang offset Kafka, dataset version, atau signal store (memakai `features` provenance).
- Mode `pin: original` (route revision/release asli) atau `pin: release=<id>` untuk perbandingan sebelum memindah route.
- Hasil replay ditulis ke sink terpisah, tidak menimpa signal asli.

### 10.2 Feedback
- Masuk lewat source `feedback`: `{ evaluation_id | record_id, signal_type?, truth: POSITIVE | NEGATIVE | UNKNOWN, source, at }`. Untuk signal kategori (§4.4), `truth` berisi nilai kategori yang benar, mis. context hasil perutean manual (§5.9).
- Dipakai saat membentuk dataset version berikutnya (label untuk `SUSPECT`). Engine tidak bergantung padanya untuk beroperasi.

---

## 11. API & event (konseptual)

### 11.1 API control plane
| Area | Endpoint |
|---|---|
| Pipeline | `GET/POST /v1/pipelines`, `POST /v1/pipelines/{id}/versions`, `POST …/versions/{v}:validate`, `POST …/versions/{v}:deploy`, `POST /v1/pipelines/{id}:stop` |
| Domain | `GET/POST /v1/domains` |
| ML context & feature set | `GET/POST /v1/contexts`, `POST /v1/contexts/{key}/versions`, `GET/POST /v1/feature-sets`, `POST /v1/feature-sets/{key}/versions` |
| Dataset | `GET/POST /v1/datasets`, `POST /v1/datasets/{id}/versions`, `GET …/versions/{v}/profile` |
| Preparation & training | `POST /v1/preparations`, `POST /v1/training-runs`, `GET /v1/training-runs/{id}` |
| Assessment | `POST /v1/assessments`, `GET /v1/assessments/{id}` |
| Release | `POST /v1/releases` (dari kandidat), `POST /v1/releases/{id}:transition`, `GET /v1/releases/{id}` |
| Route | `GET /v1/routes/{name}`, `POST /v1/routes/{name}/revisions`, `POST /v1/routes/{name}/revisions:dry-run` (cek kompatibilitas tanpa menerapkan) |
| Replay | `POST /v1/replays` |
| Katalog | `GET /v1/signal-types`, `GET /v1/node-types` |
| Plugin | `GET /v1/plugins`, `POST /v1/plugins` (pasang, admin), `POST /v1/plugins/{id}/versions/{v}:probe` (uji koneksi dengan konfigurasi) |

### 11.2 Event
| Event | Saat |
|---|---|
| `arus.pipeline.deployed` / `.stopped` / `.failed` | perubahan status job |
| `arus.training.completed` | training run selesai |
| `arus.assessment.completed` | assessment selesai |
| `arus.release.transitioned` | lifecycle release berubah |
| `arus.route.changed` | revisi route diterbitkan (juga dikonsumsi runtime) |
| `arus.signal.evaluated` | (opsional, via sink) Evaluation Result |
| `arus.plugin.installed` | plugin versi baru dipasang |
| `arus.source.<monitor>` | monitor connector melewati ambang (mis. `arus.source.slot_lagging`, §5.6) |
| `arus.snapshot.progress` | persen snapshot melewati kelipatan langkahnya; `data`: `percent`, `chunks_finished`, `chunks_total`, `eta_seconds`, `tables` (§5.6) |
| `arus.snapshot.completed` | snapshot selesai dan barisnya sudah di-commit (§5.6) |

Amplop event: `id, type, source, time, subject, contract_version, data`.

---

## 12. Keamanan
- Artefak diverifikasi hash sebelum dimuat; hanya ONNX di data plane (P7).
- arus-trainer berjalan terisolasi (container, tanpa akses jaringan ke data plane selain object storage & control plane).
- Kredensial source/sink disimpan sebagai referensi secret, tidak di definisi pipeline.
- JAR plugin connector diverifikasi hash saat dipasang dan sebelum dimuat. Hanya admin yang boleh memasang plugin (§5.7).
- Field sensitif di data dilindungi di batas source dan hanya didekripsi di sink yang diizinkan (§5.10). Peran yang boleh menulis `decrypt` dan `derive` dipisah dari editor pipeline biasa.
- Otorisasi control plane per peran: editor pipeline, data scientist (dataset/training/release), operator (deploy/route), viewer. Peran diberikan per domain (§9.1).

---

## 13. Persyaratan non-fungsional

| Area | Persyaratan |
|---|---|
| Reproduksibilitas | Fitur tersimpan + release dipin → output sama (ONNX deterministik pada CPU yang sama). |
| Degradasi | Gagal inference → `NOT_EVALUATED`, record tetap mengalir. Arus tidak boleh menjadi penghalang aliran data pemakai. |
| Hot route | Perpindahan route berlaku tanpa restart job; target waktu propagasi dikonfigurasi (mis. < 30 dtk). |
| Upgrade pipeline | Via savepoint; state node dengan `node_id` sama dipertahankan. |
| Latensi | Anggaran per node inference (timeout); kelas latensi per pipeline. |
| Observabilitas | Per pipeline/node/route/release/signal: throughput, lag, latensi, error, distribusi skor, laju ACTIVE, drift fitur vs baseline, kesepakatan shadow vs active. |
| Privasi | Minimisasi data di evidence/provenance; retensi signal store dikonfigurasi. Field sensitif tidak pernah terbaca oleh node ML, state, atau dataset (§5.10). Teks bebas dibaca hanya setelah redaksi pola PII, yang bersifat upaya terbaik dan diaudit sampel. Keputusan berdampak signifikan bagi orang tetap milik konsumen (mis. UU PDP Pasal 10). |

---

## Lampiran A: Stack

| Kebutuhan | Pilihan | Status |
|---|---|---|
| Data plane | Apache Flink (DataStream + Table API) | dikunci |
| CDC | Flink CDC connectors | kandidat |
| Inference | ONNX Runtime (Java API di operator Flink) | dikunci |
| Model pemilih context (record tanpa key, §5.9) | [Laya](https://github.com/NandhaKishorM/laya), encoder klasik yang diekspor ke ONNX. Engine vega (pembaca LLM) tidak dipakai di data plane selama hanya berjalan di PyTorch (P7). | kandidat; spike `laya-onnx`: setara di ONNX Runtime Java, tetapi ±0,28 core-detik per record |
| Training | sklearn + `skl2onnx`, worker Python | dikunci |
| Registry | PostgreSQL | kandidat |
| Object storage | S3-compatible (MinIO) | kandidat |
| Dataset/signal store | Apache Iceberg di atas Parquet | kandidat |
| Bus kontrol (route/release events) | Kafka | kandidat |
| Control plane & UI | belum diputuskan | terbuka |

## Lampiran B: Contoh pemakaian di attendance (non-normatif)
- Source `cdc`/`kafka` dari event check-in → `validate` (`INVALID`, `INCOMPLETE`) → `dedup` (`DUPLICATE`) → `window_aggregate` per pegawai (jarak dari check-in sebelumnya, jam biasa) → `onnx_infer` route `attendance-anomaly` (`ANOMALY`) → `signal_merge` → sink `kafka` (topik signal) + `signal_store`.
- Per-tenant model: rule route `match: { field: tenant_id, eq: "t_123" }`.
- trx-attendance/UI review = konsumen signal; hasil review dikirim balik sebagai `feedback`.

## Lampiran C: Yang dibawa dan ditinggalkan dari GDE v1
| GDE v1 | Arus |
|---|---|
| Universal Signal Contract, evidence, explanation, provenance | **Dibawa** (tanpa scope tenant; provenance ditambah route/assessment/dataset/features) |
| Core signal set | **Dibawa**; sinyal berbasis aturan pindah ke node bawaan |
| Lifecycle shadow → active | **Dibawa** dalam bentuk shadow/canary di Route |
| Evaluator SPI multi-jenis (rule, statistical, ml, external) | **Ditinggalkan**: ONNX-only |
| Training di luar core | **Diubah**: training di dalam produk (arus-trainer) |
| Multi-tenant scope & resolusi | **Ditinggalkan**: diganti aturan Route atas field |
| Evaluation Profile | **Diganti** oleh definisi pipeline + Route |
| API evaluasi sinkron | **Ditinggalkan** dari v0.1 (lihat pertanyaan terbuka) |

## Lampiran D: Pertanyaan terbuka
1. ~~Perlukah jalur inference sinkron (HTTP) di luar stream?~~ Ditunda sesudah v1: v1 cukup stream.
2. ~~DataStream API atau Flink SQL?~~ Diputuskan: keduanya, per node. Node bawaan di DataStream; pemakai boleh menambah node `sql` (§5.2).
3. ~~Bahasa ekspresi?~~ Diputuskan: subset ekspresi SQL (§5.2). **Terbukti di spike** `spike/sql-expr`, memakai Calcite `calcite-core` tanpa planner Flink:
    - Ekspresi dikompilasi sekali ke bytecode (6–20 ms) dan dievaluasi 25–120 ns per record di dalam operator DataStream.
    - 18 ekspresi terlarang ditolak saat kompilasi, termasuk 9 penyalahgunaan field terlindungi.
    - 13 ekspresi yang diterima memberi 0 selisih terhadap baseline Java dan terhadap Flink SQL.
    - Runtime Calcite **tidak** otomatis sama dengan Flink SQL. `CAST(DOUBLE AS DECIMAL)` memotong di Calcite tetapi membulatkan di Flink (9.941/20.000 nilai berbeda), sehingga evaluator menulis ulang fungsi yang berbeda ke semantik Flink. Uji kesetaraan menjadi gerbang wajib *allow-list* fungsi (§5.2).
    - Sisa pekerjaan: allow-list lengkap, zona waktu (`TIMESTAMP_LTZ`), tipe bersarang, dan perilaku error runtime (signal `INVALID` atau job gagal; lihat D.16).
4. Teknologi control plane & UI.
5. ~~Apakah `signal_merge` otomatis ditambahkan compiler, atau eksplisit di DAG?~~ Diputuskan (§5.4): otomatis, tetapi tampil di DAG dan strateginya bisa diubah.
6. ~~Evidence ONNX: deviasi dari baseline atau atribusi model?~~ Ditunda sesudah v1: v1 memakai deviasi dari baseline; atribusi (mis. SHAP untuk model pohon) menyusul.
7. ~~Kebijakan retensi default.~~ Diputuskan (§9): signal store 90 hari, dataset version yang dirujuk release disimpan selama release itu ada, artefak mengikuti retensi audit; semua bisa diubah per domain.
8. ~~Source `cdc`: UPDATE/DELETE dan peringatan replication slot.~~ Diputuskan di §5.6: operasi mengikuti konfigurasi seperti Debezium, dan slot diawasi oleh control plane.
9. ~~`route.revision` di `evaluation_id`?~~ Diputuskan: masuk, bersama posisi sumber. Hasil terkini per (`pipeline@version`, `node_id`, `record_id`) (§5.5).
10. **Urutan per subject selama snapshot CDC.** Snapshot dibaca per chunk primary key, bukan urutan waktu kejadian, sementara insert baru (D) bisa datang di tengah snapshot (A, B, C). Fitur stateful butuh riwayat subject yang urut dan lengkap.
    Hasil uji spike (`test-snapshot.sh`, 6000 baris snapshot dalam 24 chunk, 1000 insert selama snapshot):
    - Flink CDC **tidak** menyelipkan baris WAL ke tengah snapshot. Baris `op=c` pertama keluar tepat setelah baris snapshot terakhir.
    - Insert yang PK-nya jatuh di chunk yang belum dibaca, atau di chunk terakhir yang tak berbatas atas, ikut terbaca **sebagai baris snapshot** (`op=r`): 586/1000 dengan PK acak, 1000/1000 dengan PK urut waktu.
    - Di dalam satu chunk, urutan keluar baris tidak mengikuti PK. Bahkan dengan PK urut waktu, 52% baris snapshot datang sebelum transaksi lebih lama dari akun yang sama (91% dengan PK acak).

    Opsi awal dan statusnya:
    - *Interleave* (D langsung dinilai di tengah snapshot): tidak terjadi di Flink CDC, sehingga tidak bisa dipilih tanpa menulis ulang source.
    - *Bootstrap per `op`* (baris `op=r` hanya mengisi state): **gugur**. `op=r` tidak berarti data lama, sehingga 574 dari 1000 transaksi live tidak dinilai.
    - *Hybrid* (D dinilai dengan tanda `history = partial`, lalu dinilai ulang): masih mungkin, tetapi tidak menyelesaikan urutan acak di dalam snapshot itu sendiri.

    **Bootstrap berdasarkan event time: terbukti di spike** (`--snapshot-mode eventtime`, varian ke-4 `test-snapshot.sh`).
    - Mekanismenya: record ditahan per subject di keyed state sampai penanda "snapshot selesai" datang, lalu diurutkan menurut event time. Record dilepas hanya sampai event time tertinggi yang sudah datang dari WAL. Baris yang lebih lama dari waktu mulai snapshot hanya mengisi state; yang lebih baru dinilai, apa pun `op`-nya.
    - Hasil: riwayat belum lengkap 0, record tidak berurutan 0, semua 1000 D dinilai, dan FPR D 0.010, setara assessment. Bandingkan dengan 0.014–0.024 saat snapshot dinilai apa adanya.
    - Harganya latensi: D ditahan sampai snapshot selesai dan WAL menyusul (p50 5,4 dtk, maks 22,8 dtk untuk snapshot ±20 dtk).
    - Penanda di spike dikirim decoder saat baris WAL pertama datang, sebagai record kontrol ber-key sentinel ke tiap subtask. Channel keyed yang FIFO menjamin penanda datang setelah semua baris snapshot milik subtask itu.

    Keputusan lanjutan dan sisa pekerjaannya:
    - ~~**Penanda yang andal.**~~ **Terbukti di spike** (`test-snapshot-end.sh`), kontraknya di §5.7 `snapshot.end_marker`. Tanpa penanda, tabel idle melepas 0 dari 6000 baris. Dengan heartbeat fase stream dan tabel heartbeat, 6000 dari 6000 dilepas, dan penanda datang 1,57 dtk setelah baris snapshot terakhir.
    - ~~**Restore di tengah snapshot.**~~ **Terbukti di spike**, tanpa checkpoint status penanda. Kill -9 di tengah snapshot lalu restore menghasilkan 7000 dari 7000 baris (dengan insert selama snapshot dan selama job mati) dan 6000 dari 6000 (tabel idle), tanpa duplikat, tanpa yang hilang, dan tanpa record tidak berurutan dalam 3 run berturut-turut. Uji ini menemukan bahwa progres WAL harus disiarkan ke semua subtask. Bila tidak, subtask yang belum menerima baris WAL setelah restore menganggap sumber idle dan melepas terlalu dini (§5.7 butir 2).
    - ~~**Batas memori.**~~ Diputuskan (§5.4): batas per subject. Saat penuh, record tertua dilepas dengan `history = partial`, dan job tidak gagal.
    - ~~**Asumsi urutan.**~~ Diputuskan (§5.4): `allowed_lateness` opsional, bawaan 0. Record yang tetap terlambat dinilai dengan `history = partial`.
    - ~~**Izin tulis tabel heartbeat.**~~ Diputuskan (§5.7): wajib bila `end_marker` dipakai. Tanpa izin, `probe` gagal dan `snapshot.mode: eventtime` ditolak; `score` tetap bisa dipilih.
    - ~~**Konfigurasi.**~~ Diputuskan (§5.4): `snapshot.mode: score | eventtime` per node `onnx_infer`, wajib eksplisit untuk node dengan fitur riwayat. Kolom event time wajib dideklarasikan di source.
11. **Plugin connector (§5.7):**
    - ~~Membungkus connector Flink SQL tanpa kode.~~ Ditunda sesudah v1: risiko bentrok dependensi besar.
    - ~~Classloader terpisah per plugin, atau cukup *shading*?~~ Diputuskan: *shading* wajib, satu classloader per job (§5.7). Classloader per plugin baru dipertimbangkan bila connector penting terbukti tidak bisa di-shade.
    - ~~Kapan plugin node transform dibuka?~~ Ditunda sesudah v1.
    - ~~Format penanda "snapshot selesai" di SPI.~~ Semantiknya ditetapkan di §5.7: penanda per subtask, progres dan "sudah menyusul" sebagai watermark. Bentuk Java-nya di Arus SPI masih perlu ditulis.
12. **Replikasi (§5.8):**
    - ~~Mode muat massal untuk snapshot awal.~~ Ditunda sesudah v1, sampai ada tabel besar yang nyata.
    - ~~Pemeriksaan konsistensi sumber–tujuan.~~ Ditunda sesudah v1. Bila dibuat: checksum per rentang key, sebagai fitur opsional.
13. **Domain dan berbagi lintas domain (§6.5, §9.1):**
    - ~~Bolehkah feature set dan ML context juga `shared`?~~ Diputuskan (§6.5): hanya model.
    - ~~Bolehkah pipeline memakai route domain lain?~~ Diputuskan (§6.5): tidak; route selalu satu domain dengan pipeline-nya.
    - ~~Pindah domain?~~ Diputuskan (§6.5): tidak didukung; buat ulang di domain baru.
14. **Context dispatch (§5.9):**
    - ~~Output kategori dan perubahan dispatch tanpa redeploy.~~ Diputuskan: `value_kind: category` (§4.4); pemetaan key ikut versi pipeline, model pemilih context berganti hot lewat Route.
    - ~~Laya sebagai model pemilih context: ekspor ke ONNX, kesetaraan, dan latensi.~~ Diuji (spike `laya-onnx`): ekspor dengan exporter dynamo setara (selisih logit 3,7·10⁻⁵), input bisa disusun di Java identik dengan Python, tetapi biayanya ±0,28 core-detik per record pendek (12–14 record/dtk per mesin 8 core). Persyaratannya masuk §5.9 dan §6.4.
    - ~~**Anggaran jalur model.**~~ Diputuskan (§5.9): jalur model dibatasi per node (`capacity`); antrean penuh atau timeout menjadi tidak yakin dan keluar lewat `unmatched`. Model lebih kecil (distilasi) atau kuantisasi statis/fp16 baru dikerjakan bila ada kebutuhan rate yang nyata; int8 dinamis sudah terbukti merusak encoder.
    - ~~Label untuk model pemilih context.~~ Diputuskan (§5.9): dari perutean manual record `unmatched`, ditambah sampel acak record yang dirutekan model, sebagai feedback (§10.2).
15. **Perlindungan field (§5.10):**
    - ~~PII di dalam teks bebas.~~ Diputuskan (§5.10): mode `redact` mengganti pola PII di operator source. Redaksi bersifat upaya terbaik; yang terlewat ditangani audit sampel, bukan dijamin.
    - Detektor PII berbasis model (NER) sebagai pengganti atau pelengkap pola: belum diuji, termasuk biayanya per record.
    - ~~Siapa yang menandai field sensitif?~~ Diputuskan (§5.10): katalog schema per sumber. Pipeline hanya boleh menambah atau memperketat.
    - ~~**Algoritma `randomized`.**~~ Diputuskan (§5.10): AEAD bernonce 192 bit (XChaCha20-Poly1305 atau XAES-256-GCM). AES-GCM bernonce 96 bit ditolak karena batas ±2³² enkripsi per kunci tercapai dalam ±6 jam pada 100 ribu record/dtk dengan 2 field.
    - ~~**Rotasi kunci `deterministic`.**~~ Diputuskan (§5.10): kunci berumur panjang, dirotasi hanya lewat versi pipeline baru dengan state ditokenisasi ulang. Tidak ada rotasi terjadwal.
    - ~~**HMAC.**~~ Diputuskan (§5.10): `deterministic` hanya AES-SIV. HMAC menjadi mode terpisah `token` untuk field yang tidak boleh didekripsi di mana pun.
    - Rotasi `deterministic`/`token` lewat State Processor API: belum diuji, termasuk lamanya untuk state besar.
16. ~~**Error runtime di ekspresi (§5.2):**~~ Diputuskan: hasil NULL dan signal `INVALID`, job tidak gagal. Ini pengecualian resmi dari kesetaraan dengan node `sql`. Pertanyaan awalnya: pembagian dengan nol, cast string yang tidak valid, overflow di luar DECIMAL. Pilihannya: record diteruskan dengan signal `INVALID` dan hasil NULL, dikirim ke side output, atau job gagal seperti Flink SQL. Bila berbeda dari Flink SQL, janji kesetaraan dengan node `sql` perlu pengecualian yang tertulis.
