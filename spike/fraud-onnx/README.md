# Spike: Flink fraud detection + ONNX Runtime + Route

Membuktikan inti data plane Arus ([spec](../../docs/arus-spec.md)): tutorial *fraud detection* Flink dengan aturan `if` diganti model ONNX, model dipilih lewat **Route**, dan route bisa diganti **saat job berjalan tanpa restart**. Spike ini juga menguji **checkpoint/restore** dan source **CDC PostgreSQL**.

```
DataGeneratorSource  ─┐ (--source datagen)
  atau                ├─ keyBy(account) ─┐
Postgres CDC (WAL)  ──┘ (--source cdc)   ├─ OnnxScorer (KeyedBroadcastProcessFunction) ─ print (Universal Signal JSON)
Kafka arus.route.changed (compacted) ────┘ broadcast
                         checkpoint: keyed state + broadcast state + offset Kafka/WAL/datagen
```

## Menjalankan

```bash
./run.sh            # demo route hot-swap
./test-restore.sh   # kill -9 + restore dari checkpoint (datagen)
./test-cdc.sh       # source CDC PostgreSQL + kill -9 + restore
./test-snapshot.sh  # urutan per akun saat snapshot CDC banyak chunk + insert di tengahnya
docker compose down # matikan Kafka dan Postgres spike
```

Ketiga skrip menyalakan `docker-compose.yml` (Kafka 3.9 KRaft di `127.0.0.1:59092`, PostgreSQL 16 dengan `wal_level=logical` di `127.0.0.1:55499`), melatih release, dan mem-build jar bila belum ada. Helper bersama ada di `lib.sh`. Job-nya *unbounded* (terus mendengarkan route), jadi skrip menghentikannya setelah semua record keluar.

`run.sh`:
1. Menjalankan **satu** job Flink (3500 transaksi @ 100/dtk, parallelism 2).
2. Menerbitkan revisi route ke topik Kafka selama job berjalan:
   - rev 1: v1;
   - rev 2: v1 + shadow v2;
   - rev 3: v2;
   - rev 4: release palsu (harus ditolak);
   - rev 5: v2 dengan ambang lebih ketat.
3. Meringkas hasil dengan `analyze.py`.

Prasyarat: Java 17+ (diuji 21), Maven, Docker + Compose, `uv` (Python 3.12 diunduh otomatis).

## Isi

| Path | Isi |
|---|---|
| `trainer/train.py` | Dataset sintetis → `StandardScaler + IsolationForest` → ONNX. Kalibrasi `sigmoid(-20·decision)` ditanam di graph. Assessment (AUC, recall/FPR, rekomendasi ambang), uji kesetaraan sklearn vs ONNX, manifest release. |
| `releases/*.onnx, *.json` | Artefak dan manifest release: kontrak I/O, ambang, baseline fitur, lineage, hasil assessment dan kesetaraan. |
| `runtime/.../OnnxScorer.java` | Node `onnx_infer`. |
| `runtime/.../FraudOnnxJob.java` | Rangkaian job: source (datagen/CDC), route dari Kafka, checkpoint, `--restore`. Operator punya UID tetap. |
| `runtime/.../CdcToTransaction.java` | Event Debezium (JSON) → `Transaction`. Hanya `op=r` (snapshot) dan `c` (insert) yang dinilai. |
| `runtime/.../SeedSql.java` | Membuat SQL INSERT dari generator yang sama, untuk mengisi tabel CDC. |
| `docker-compose.yml`, `lib.sh` | Infra spike dan helper skrip. |
| `test-restore.sh`, `test-cdc.sh`, `analyze_restore.py` | Uji restore dan CDC, beserta pemeriksaannya. |
| `test-snapshot.sh`, `analyze_snapshot.py` | Uji urutan snapshot CDC (Lampiran D.10 spec). |
| `runtime/.../TransactionGenerator.java` | Transaksi sintetis + pola fraud: "kecil lalu besar" di akun baru, dan outlier besar. |
| `analyze.py` | Ringkasan per revisi route: recall, FPR, shadow, latensi. |

Cara kerja `OnnxScorer`:
- **Fitur stateful** dihitung dari keyed state (transaksi sebelumnya per akun). Akun tanpa riwayat (*cold*) memakai aturan `input.cold_start` dari manifest release, yaitu aturan yang sama dengan saat training. Provenance mencatat `subject_state`.
- Source transaksi dibaca dengan parallelism 1 supaya urutan event per akun terjaga, seperti topik Kafka yang di-key per akun.
- **Gerbang kompatibilitas** dijalankan sinkron dan deterministik: manifest ada, sha256 cocok, kontrak I/O sama. Semua subtask menerima atau menolak revisi yang sama.
- **Warm before swap**: session dibuat di thread latar. Record tetap dinilai dengan revisi lama sampai session baru siap.
- **Start dan restore**: kalau subtask belum punya revisi aktif sama sekali, record ditahan sampai session siap (maks. 60 dtk), alih-alih dikeluarkan sebagai `NOT_EVALUATED`. Saat restore, session dipanaskan sejak `initializeState`, sebelum record pertama datang.

## Hasil demo route (run 2026-12-05, route via Kafka)

Angka di bawah dari run file-route sebelumnya; run Kafka (`out/job.log`) memberi gambaran yang sama: 3500 record, missing 0, dup 0, rev 4 ditolak, hanya 2 `NOT_EVALUATED` (record yang datang sebelum route pertama terbaca dari Kafka; sebelumnya 49).

Release (dari `train.py`):

| Release | Data latih | Ambang (ragu / aktif) | AUC | Recall@aktif | FPR@aktif | Selisih sklearn↔ONNX |
|---|---|---|---|---|---|---|
| fraud-iforest-v1 | 20k, 100 pohon | 0.876 / 0.979 | 0.868 | 0.63 | 0.006 (cold 0.010) | 7.6e-7 |
| fraud-iforest-v2 | 50k, 300 pohon | 0.848 / 0.974 | 0.912 | 0.63 | 0.009 (cold 0.000) | 1.7e-6 |

Recall 0.63 berarti pola tahap "kecil" (transaksi pertama di akun baru) memang tidak bisa dideteksi dari satu transaksi tanpa riwayat. Tahap "besar" dan outlier tetap tertangkap 100%. Sebelum perbaikan cold-start, AUC 0.999 dan recall 1.00, tetapi angka itu terdongkrak artefak (lihat temuan 3).

Job (satu run, tanpa restart):

| Rev route | Release | n | ACTIVE | Recall | FPR | Shadow | p50 infer |
|---|---|---|---|---|---|---|---|
| – | (belum warm) | 49 | – | – | – | – | – |
| 1 | v1 | 811 | 16 | 0.64 | 0.003 | – | 1.5 ms |
| 2 | v1 (+shadow v2) | 941 | 26 | 0.63 | 0.010 | 941 | 2.2 ms |
| 3 | v2 | 992 | 25 | 0.63 | 0.008 | – | 5.9 ms |
| 4 | *ditolak: sha256 mismatch* | – | – | – | – | – | – |
| 5 | v2, ambang 0.9 / 0.995 | 707 | 13 | 0.62 | 0.000 | – | 6.2 ms |

False positive per state subject, sebelum dan sesudah perbaikan cold-start (`out/job.before-coldfix.log` vs `out/job.log`):

| State | n | FP sebelum | FP sesudah |
|---|---|---|---|
| cold (transaksi pertama akun) | 60 | 27 (45%) | **0** |
| warm | ±3290 | 28 (0,9%) | 19 (0,6%) |

Recall per tahap pola: outlier 25/25, tahap "besar" 36/36, tahap "kecil" 0/36 (sebelumnya 28/36, tetapi hanya karena artefak cold).

Ringkasnya:
- 3500 record keluar semua, tanpa ada yang hilang atau ganda.
- Revisi route berlaku dalam ±0,5 dtk di setiap subtask, termasuk waktu membangun session v2.
- Release palsu ditolak di gerbang, dan job tetap memakai rev 3.

## Temuan untuk desain Arus

1. **Membuat session ONNX bisa sangat lambat dan TIDAK BOLEH di thread operator.** Pada percobaan pertama dengan ORT Java 1.20, membuat session v2 (300 pohon) butuh **29 detik**. Selama itu seluruh stream berhenti, karena pemuatan berjalan di `processBroadcastElement`. Dengan ORT 1.32 waktunya turun ke ±0,5 dtk. Pemuatan tetap harus di thread latar, karena model yang lebih besar akan mengulang masalah yang sama.
2. **Pisahkan gerbang dari pemanasan.** Gerbang (hash, kontrak) murah dan deterministik, jadi dijalankan di jalur broadcast. Pemanasan (session + warm-up) dijalankan per subtask secara asinkron. Akibatnya revisi yang **dipakai** bisa sedikit tertinggal dari broadcast state, sehingga provenance WAJIB mencatat revisi yang benar-benar dipakai. Spike ini sudah melakukannya.
3. **False positive awal punya dua penyebab, dan keduanya sudah diperbaiki.**
   - **Imputasi cold-start berupa nilai sentinel.** Transaksi pertama diberi `secs_since_prev = 86400`. Di data latih, record cold hanya 0,5%, jadi nilai itu jatuh di wilayah yang hampir tak pernah dilihat model, dan 45% record cold di-flag. Di awal stream, *semua* akun cold. Perbaikannya: nilai imputasi diambil dari median data latih yang warm (828 dtk), dan aturannya ikut di manifest (`input.cold_start`) supaya trainer dan runtime sama persis. Menambah fitur `history_len` tidak akan menolong IsolationForest, karena record cold tetap langka sehingga tetap terisolasi.
   - **Urutan event per akun rusak.** `DataGeneratorSource` dengan 2 reader membagi idx menjadi 0.. dan 1750.., sehingga transaksi satu akun datang dari dua titik waktu: jedanya berjam-jam atau negatif (±1580 record). Perbaikannya: source dibaca dengan parallelism 1 (setara topik Kafka yang di-key per akun), ditambah penjaga supaya event time state tidak mundur.
   - **Assessment ikut tertipu.** Artefak yang sama membuat transaksi "kecil" pertama di akun baru tampak terdeteksi, sehingga AUC 0.999 dan recall 1.00. Setelah diperbaiki, AUC 0.87–0.91 dan recall 0.63. Ini angka yang jujur, karena satu transaksi kecil tanpa riwayat memang tidak bisa dibedakan. Karena itu assessment sekarang juga melaporkan `fpr_at_active_cold`. Aturannya ditambahkan ke spec §6.3, §6.4, §5.4, dan §8.5.
4. **Shadow menambah satu inference penuh per record** (di rev 2, v2 300 pohon ikut dijalankan untuk setiap record; `timings_ms.infer` hanya mengukur target, jadi biaya shadow belum terukur terpisah). Ini mendukung usulan `shadow_sample_rate`.
5. **Latensi inference satu baris**: ±2 ms (100 pohon) dan ±6 ms (300 pohon) di CPU, tanpa batching. Untuk throughput tinggi, perlu mini-batch per operator.
6. Ambang dari assessment ikut di manifest release, dan **override ambang di route berlaku seketika** (rev 5).
7. **Restore memulihkan broadcast state, tetapi tidak memulihkan session ONNX.** Pada percobaan pertama, 100 record pertama setelah restore keluar sebagai `NOT_EVALUATED`. Perbaikannya:
   - session dipanaskan langsung dari broadcast state di `initializeState` (sebelum `open()` selesai);
   - selama subtask belum punya revisi aktif sama sekali (start atau restore), record **ditahan** sampai session siap.
   Menahan record di sini aman, karena job memang sedang start. Perubahan route saat job berjalan tetap tidak pernah menahan record.
8. **Record yang diproses ulang setelah restore bisa dinilai dengan revisi yang lebih baru.** Data dan route sama-sama diputar ulang dari checkpoint, sehingga route yang terbit saat job mati bisa berlaku untuk record yang dulu dinilai dengan revisi lama. `evaluation_id` (pipeline, node, record, release) tetap sama walau ambangnya berbeda. Dengan sink transaksional (exactly-once), output A setelah checkpoint dibuang dan tidak ada kontradiksi. Dengan sink at-least-once seperti `print()` di spike ini, muncul dua signal dengan id sama tetapi state berbeda. Pilihannya:
   - sink signal WAJIB transaksional atau *upsert* per `evaluation_id`, di mana tulisan terakhir yang menang;
   - `route.revision` dimasukkan ke `evaluation_id`.
9. **CDC berjalan tanpa kode khusus di node inference.** Konsekuensi yang perlu diputuskan:
   - Arti UPDATE dan DELETE bagi signal (nilai ulang? tarik signal?). Di spike, keduanya hanya dihitung.
   - Urutan per subject saat snapshot bergantung pada chunk PK, bukan urutan commit.
   - Replication slot menahan WAL selama job mati. Pipeline CDC yang lama mati bisa memenuhi disk database.

10. **Snapshot CDC tidak pernah urut waktu, bahkan bila PK-nya urut waktu.** Lihat uji snapshot di bawah. Akibatnya untuk desain:
    - Teori "D dieksekusi di tengah snapshot" tidak terjadi di Flink CDC: baris dari WAL baru keluar setelah snapshot selesai. Yang terjadi justru sebaliknya: baris baru yang PK-nya jatuh di chunk yang belum dibaca ikut terbaca **sebagai baris snapshot** (`op=r`).
    - Karena itu `op=r` tidak berarti "data lama". Mode bootstrap yang memilah berdasarkan `op` membuang signal untuk 57% transaksi live di uji ini.
    - Pemilahan harus berdasarkan event time terhadap waktu mulai snapshot, dan baris per subject harus diurutkan ulang menurut event time sebelum dinilai. Mode `eventtime` membuktikannya: riwayat belum lengkap 0, tidak berurutan 0, semua D dinilai, FPR D 0.010. Harganya latensi selama snapshot berlangsung.
11. **Bug state ditemukan oleh uji ini:** record yang datang tidak berurutan tetap menimpa `lastAmount`, sehingga state berisi transaksi yang bukan terbaru. Sekarang state (jumlah dan waktu) hanya maju untuk record yang berurutan.

## Uji urutan snapshot (`test-snapshot.sh`)

Baris 0..5999 ada sebelum job jalan (snapshot, chunk 250 baris → 24 chunk). Baris 6000..6999 ("D") di-insert ±100/dtk **selama** snapshot, mulai setelah decoder melewati 1000 baris snapshot. Decoder dibatasi 300 baris/dtk supaya snapshot berlangsung ±20 dtk dan D jatuh di tengahnya. `VARIANTS="..."` menjalankan sebagian varian.

| | PK urut waktu, nilai semua | PK acak, nilai semua | PK acak, bootstrap per `op` | **PK acak, bootstrap per event time** |
|---|---|---|---|---|
| D terbaca snapshot (`op=r`) / dari WAL (`op=c`) | 1000 / 0 | 587 / 413 | 564 / 436 | 536 / 464 |
| Baris WAL pertama | – | tepat setelah baris snapshot terakhir | idem | idem |
| Baris snapshot dengan riwayat belum lengkap¹ | 1554 / 6000 | 5479 / 6000 | (tidak dinilai) | **0** (tidak dinilai, hanya mengisi state) |
| D dengan riwayat belum lengkap¹ | 845 / 1000 | 573 / 1000 | 552 / 1000 | **0 / 1000** |
| D yang dinilai tidak berurutan (`out_of_order`) | 809 | 573 | 579 | **0** |
| FPR D | 0.024 | 0.014 | 0.007 (hanya 425 dinilai) | **0.010** (setara assessment v2: 0.0086) |
| D yang **tidak dinilai** | 0 | 0 | 574 | **0** |
| D ditahan sebelum dinilai | – | – | – | p50 5,4 dtk, p95 19 dtk, maks 22,8 dtk |
| Duplikat / hilang | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

¹ Ada transaksi lebih lama dari akun yang sama yang diproses **setelahnya**.

Yang terlihat:
- **Di dalam satu chunk, urutan baris acak** (kelompok kecil terbalik, mis. 61, 60, …, 54, 69, 68, …), walau chunk dibaca berurutan. Ini bukan urutan PK. Dugaan: Flink CDC menormalkan perubahan selama chunk dibaca lewat map per PK, sehingga urutan keluarnya urutan map. Belum diverifikasi di kode Flink CDC. Jumlahnya juga berubah antar-run (3113 lalu 1554 baris pada varian PK urut).
- **Chunk terakhir tidak berbatas atas.** Dengan PK urut waktu, semua 1000 baris D (PK > max saat snapshot mulai) terbaca oleh chunk terakhir sebagai `op=r`.
- **Baris WAL tidak pernah diselipkan.** `op=c` pertama selalu tepat satu langkah setelah `op=r` terakhir. Baris D di chunk yang sudah selesai menunggu sampai snapshot selesai.
- Bootstrap per `op` menurunkan FPR D, tetapi 574 transaksi live tidak dinilai. Jadi pemilahan per `op` salah.

**Bootstrap per event time** (`--snapshot-mode eventtime`) menyelesaikan masalah urutan:
1. **Penanda snapshot selesai.** Decoder (parallelism 1) mengirim record kontrol `snapshot_end` saat baris WAL pertama datang, satu per subtask scorer. Record itu memakai akun sentinel (negatif) yang di-hash ke subtask tersebut. Channel keyed bersifat FIFO, sehingga tiap subtask menerima penanda setelah semua baris snapshot miliknya.
2. **Ditahan per akun.** Selama snapshot, semua record ditahan di keyed `ListState`.
3. **Dilepas berurutan.** Setelah penanda datang, record tiap akun diurutkan menurut event time, lalu dilepas sampai batas *progres WAL*: event time tertinggi insert WAL yang sudah dikirim decoder, dibawa in-band di setiap record. Dengan begitu, baris D yang terbaca snapshot tidak mendahului baris D lebih lama yang masih antre di WAL.
4. **Pemilahan per event time, bukan per `op`.** Baris yang lebih lama dari cutoff (waktu mulai snapshot; di spike: `max(ts)` sebelum job jalan, karena jam datanya sintetis) hanya mengisi state. Baris yang lebih baru dinilai, apa pun `op`-nya.
5. **Pelepasan saat idle.** Bila progres WAL berhenti selama 2 dtk, sisa record dilepas. Di run ini pelepasan idle tidak diperlukan, karena insert terakhir datang lewat WAL.

Harga yang dibayar adalah **latensi**: D ditahan sampai snapshot selesai dan WAL menyusul (maks 22,8 dtk di sini, hampir selama snapshot). Batasannya:
- penanda tidak pernah datang bila tidak ada insert setelah snapshot;
- flag `snapshotDone` dan progres WAL belum di-checkpoint, sehingga restore di tengah snapshot belum ditangani;
- progres WAL mengandaikan urutan commit mengikuti event time;
- buffer tidak dibatasi.

## Uji checkpoint/restore (`test-restore.sh`)

Skenario:
1. Job A berjalan (datagen, checkpoint tiap 2 dtk). Route rev 1 → 2 → 3 dikirim lewat Kafka.
2. Job A di-*kill -9* di tengah stream (±1850 record).
3. Selagi job mati, rev 4 (palsu) dan rev 5 (ambang ketat) dikirim ke Kafka.
4. Job B di-restore dari checkpoint terakhir A.

| Pemeriksaan | Hasil |
|---|---|
| Kelengkapan | 3500/3500 seq, missing 0 |
| Keyed state | Record cold pada 100 akun lama di job B: **0 dari 1708**. State fitur pulih. |
| Broadcast state | B mulai dengan rev 3 dari checkpoint. Rev 4 ditolak "broadcast state stays at rev=3". |
| Offset Kafka | Rev 4 dan 5 yang dikirim saat job mati tetap terbaca setelah restore. |
| Posisi source | B mulai dari seq 1756 (posisi checkpoint), bukan dari 0. |
| `NOT_EVALUATED` setelah restore | **0** (sebelum perbaikan: 100, lihat temuan 7) |
| Record yang diproses ulang | 94 (seq setelah checkpoint terakhir A). `evaluation_id` dan skor identik 94/94. **State berbeda di 2 record**, karena B memakai rev 5 yang terbit saat job mati (temuan 8). |

## Uji CDC PostgreSQL (`test-cdc.sh`)

Flink CDC 3.4 (`PostgresIncrementalSource`, plugin `pgoutput`) membaca tabel `public.transactions`.

1. Baris 0..999 di-insert sebelum job jalan, lalu dibaca lewat **snapshot** (`op=r`).
2. Baris 1000..2999 di-insert saat job jalan (±100/dtk), lalu dibaca dari **WAL** (`op=c`).
3. Job A di-*kill -9* di tengah streaming. Insert tetap berjalan selama job mati.
4. Job B di-restore dari checkpoint.
5. Satu UPDATE dan satu DELETE dikirim di akhir.

| Pemeriksaan | Hasil |
|---|---|
| Snapshot → streaming | 1000 baris snapshot, lalu insert dari WAL, tanpa jeda dan tanpa celah |
| Kelengkapan | 3000/3000 seq, missing 0 |
| Restore | B melanjutkan dari posisi WAL di checkpoint. Insert yang terjadi saat job mati tidak hilang. Keyed state utuh (cold 0 dari 1372 di akun lama). |
| Record yang diproses ulang | 116, identik 116/116 (route tidak berubah) |
| UPDATE / DELETE | Diterima sebagai `op=u` / `op=d`, dihitung, tidak dinilai |
| Replication slot | `arus_spike` tidak aktif setelah job berhenti; `confirmed_flush_lsn` maju per checkpoint |
| Deteksi | FPR 0.009 (setara assessment v2 0.0086), recall tahap yang bisa dideteksi 1.00 |

Untuk menjalankannya perlu tiga dependensi tambahan: `flink-connector-base`, `flink-table-api-java` (dipakai chunk splitter CDC), dan jackson-bom 2.17.2 (Debezium membawa `jackson-core` versi lama yang bentrok).

## Batasan spike

- Release dibaca dari folder lokal, bukan object storage.
- Restore diuji dari *retained checkpoint* di MiniCluster lokal (satu JVM), belum dari savepoint dengan perubahan job atau di cluster sungguhan. Perubahan parallelism saat restore belum diuji.
- `test-cdc.sh` memakai snapshot satu chunk. Snapshot banyak chunk diuji di `test-snapshot.sh` (temuan 10), tetapi tanpa restore di tengah snapshot.
- Penanda "snapshot selesai" di spike diturunkan dari baris WAL pertama. Flink CDC tidak mengirim penanda eksplisit, sehingga tabel tanpa insert baru setelah snapshot tidak pernah melepas record yang ditahan, kecuali lewat pelepasan idle (yang baru jalan setelah penanda datang).
- Canary dan aturan pencocokan field belum diimplementasikan.
- Hasil di-`print()`, bukan ke sink Kafka atau signal store.
- Data sintetis, dan pola fraud-nya sengaja mudah dideteksi. Angka recall bukan klaim kualitas model.
