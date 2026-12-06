# Spike: evaluator ekspresi SQL di operator DataStream

Menguji keputusan D.3 ([spec](../../docs/arus-spec.md) §5.2): semua ekspresi pipeline (`map`, `filter`, `validate`, `derive`) memakai **subset ekspresi SQL**, sintaks yang sama dengan node `sql`. Ekspresi tidak dijalankan planner Flink, tetapi dikompilasi sekali lalu dievaluasi per record **di dalam operator Arus mana pun**, termasuk operator source dan sink.

Yang ingin dibuktikan:
1. Ekspresi SQL tunggal bisa dikompilasi tanpa planner Flink, lalu dievaluasi per record dengan cepat di dalam operator DataStream.
2. Subset ditegakkan saat kompilasi: hanya fungsi deterministik, satu record, tipe ketat, dan aturan field terlindungi (§5.10).
3. **Satu bahasa, satu semantik.** Ekspresi yang sama memberi hasil yang **sama persis** dengan node `sql` (Flink SQL).

## Menjalankan

```bash
mvn -q -DskipTests package
java --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
     --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED \
     --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
     --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED \
     --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED \
     -jar target/sql-expr-spike.jar 1000000
```

Tidak butuh Docker. Satu kali jalan (±1 menit) menjalankan empat bagian:

| Bagian | Isi |
|---|---|
| ekspresi yang ditolak | 18 ekspresi yang WAJIB gagal dikompilasi (X1–X9 subset, P1–P9 field terlindungi) |
| ekspresi yang diterima | 13 ekspresi: tipe hasil, field yang dibaca, kebenaran terhadap baseline Java tulisan tangan atas 1 juta baris, ns/record |
| di dalam job Flink | `RichMapFunction` parallelism 2 mengompilasi semua ekspresi di `open()` lalu mengevaluasi 500 ribu baris |
| kesetaraan dengan Flink SQL | ekspresi yang sama dijalankan sebagai `SELECT seq, <expr> FROM R` di `StreamTableEnvironment` dan dibandingkan nilai per nilai (20 ribu baris) |

## Cara kerja

```
teks ekspresi
  → SqlParser.parseExpression        tepat satu ekspresi; subquery dan OVER ditolak
  → cek "seperti ditulis" (SqlNode)  aturan field terlindungi + daftar field yang dibaca
  → validasi "SELECT <expr> FROM R"  schema port; coercion implisit dimatikan
  → RexNode, bentuk Project(TableScan)
  → cek subset (RexNode)             dinamis, tidak deterministik, FILTER harus BOOLEAN, derive utuh
  → FlinkSemantics.rewrite           semantik Flink di tempat runtime Calcite berbeda
  → RexExecutorImpl (Janino)         bytecode; eval(Object[] row) per record
```

Komponennya adalah Apache Calcite 1.42 (`calcite-core`), yang juga menjadi dasar Flink SQL. Field terlindungi di luar `derive` bertipe `VARBINARY` (ciphertext), sehingga sebagian besar penyalahgunaan sudah gagal di tahap validasi tipe.

Berkas:
- `SqlExpr.java` berisi compiler dan evaluator.
- `FlinkSemantics.java` berisi penyesuaian semantik ke Flink.
- `ExprSchema.java` berisi schema port dan mode proteksi.
- `Txn.java` berisi data uji deterministik, dengan pengganti ciphertext randomized dan deterministic.
- `Cases.java` berisi kasus dan baseline Java.
- `FlinkParity.java` berisi uji kesetaraan.
- `Main.java` menjalankan semuanya.

## Hasil

Diukur di JDK 21, 16 core. Output lengkap ada di `out/run.txt`.

**Ditolak, 18/18.**
- **Subset (X1–X9):**
  - waktu sistem (`CURRENT_TIMESTAMP`);
  - `RAND()`;
  - subquery;
  - agregasi;
  - `OVER`;
  - field salah ketik;
  - klausa tambahan (`... FROM other`);
  - filter non-BOOLEAN;
  - `amount + status` (tipe salah).
- **Field terlindungi (P1–P9):**
  - randomized dibandingkan dengan literal;
  - deterministic dibandingkan dengan literal;
  - fungsi atas ciphertext;
  - `derive` yang mengembalikan nilai utuh, termasuk lewat `UPPER(TRIM(..))`;
  - subquery ke tabel;
  - `nik = '3201' OR TRUE`;
  - `CAST(nik AS VARCHAR) IS NULL`.

**Diterima, 13/13, 0 selisih:**
- terhadap baseline Java, 1 juta baris;
- di job Flink, 500 ribu baris, 2 subtask;
- terhadap Flink SQL, 20 ribu baris.

| id | ekspresi | tipe hasil | ns/record (Java) |
|---|---|---|---|
| F1 | `amount > 100 AND status = 'PAID'` | BOOLEAN NOT NULL | 25 (11) |
| F2 | `nik IS NOT NULL AND card_number IS NULL` | BOOLEAN NOT NULL | 33 (12) |
| F3 | `nik = nik_ref` (keduanya deterministic) | BOOLEAN | 42 (12) |
| M1 | `CASE WHEN status = 'PAID' THEN amount * 1.1 ELSE 0 END` | DOUBLE NOT NULL | 35 (16) |
| M2 | `UPPER(TRIM(merchant)) \|\| '-' \|\| CAST(account_id AS VARCHAR)` | VARCHAR | 97 (48) |
| M3 | `COALESCE(note, 'none')` | VARCHAR NOT NULL | 68 (15) |
| M4 | `CAST(amount AS DECIMAL(18, 2))` | DECIMAL(18, 2) | 93 (84) |
| M7 | `CAST(amount * 1e16 AS DECIMAL(18, 2))` (overflow) | DECIMAL(18, 2) | 121 (116) |
| M8 | `CAST(CAST(amount AS DECIMAL(18, 3)) AS DECIMAL(18, 1))` | DECIMAL(18, 1) | 104 (103) |
| M5 | `EXTRACT(HOUR FROM ts)` | BIGINT NOT NULL | 23 (36) |
| M6 | `nik` (diteruskan sebagai ciphertext) | VARBINARY NOT NULL | 26 (158) |
| D1 | `derive: SUBSTRING(card_number FROM 1 FOR 6)` | VARCHAR | 68 (20) |
| D2 | `derive: SUBSTRING(nik FROM 1 FOR 4)` | VARCHAR NOT NULL | 36 (21) |

Kompilasi butuh 6–20 ms per ekspresi. Ekspresi pertama butuh ±75 ms untuk pemanasan Calcite dan Janino. Dalam job Flink, 13 ekspresi dikompilasi dalam ±155 ms per subtask di `open()`.

## Temuan

1. **Evaluator bisa disematkan.** Calcite `RexExecutorImpl` menghasilkan bytecode yang dievaluasi 25–120 ns per record, ±2–4× kode Java tulisan tangan. Untuk pipeline puluhan ribu record/dtk, biaya ini tidak berarti. Evaluator tidak butuh planner Flink, sehingga bisa dipakai di source, sink, dan operator `KeyedProcessFunction` mana pun. Satu instance dipakai per subtask, karena evaluatornya tidak thread-safe.

2. **Runtime Calcite ≠ Flink SQL.** `CAST(DOUBLE AS DECIMAL(18,2))`:
   - Calcite **memotong** digit, tanpa memeriksa presisi. Hasilnya 9.941 dari 20.000 nilai berbeda dari Flink SQL, mis. `85.45` vs `85.44`.
   - Flink (`DecimalDataUtils.castFrom`) membulatkan **HALF_UP** dari `BigDecimal.valueOf(double)`, dan memberi **NULL** bila nilainya butuh lebih dari `p` digit.

   Kesimpulannya, "pakai Calcite" saja tidak memenuhi janji satu bahasa D.3. Semantiknya harus **dipatok ke Flink SQL** dan diuji.
   - Spike ini menulis ulang `CAST(.. AS DECIMAL)` ke fungsi bersemantik Flink (`FlinkSemantics`).
   - Uji kesetaraan terhadap Flink SQL menjadi gerbang wajib bagi setiap fungsi yang masuk subset.

3. **Flink sendiri tidak konsisten soal NULL.** Flink memberi tipe `CAST(amount * 1e16 AS DECIMAL(18, 2))` sebagai **NOT NULL**, tetapi menghasilkan NULL saat overflow. Job lalu gagal di sink: `Column 'EXPR$1' is NOT NULL, however, a null value is being written into it`. Evaluator Arus memberi tipe hasil **nullable** untuk cast ke DECIMAL. Uji kesetaraan membungkus query Flink dengan `CASE WHEN seq >= 0 THEN <expr> END`. Untuk node `sql`, ini perlu dicatat di dokumentasi pemakai.

4. **Coercion implisit harus dimatikan.** Dengan setelan default, Calcite menerima `amount + status > 1`, yang di-cast diam-diam saat runtime. `SqlValidator.Config.withTypeCoercionEnabled(false)` membuatnya gagal validasi. Aturan ini juga menutup celah cast implisit atas ciphertext.

5. **Aturan field terlindungi harus dicek pada ekspresi seperti ditulis, bukan setelah disederhanakan.**
   - Calcite menyederhanakan `nik = '3201' OR TRUE` menjadi `TRUE` dan membuang `nik IS NOT NULL` pada field NOT NULL. Pelanggaran dan jejak baca (lineage) bisa hilang sebelum RexNode diperiksa.
   - Karena itu ada dua lapis cek: di `SqlNode` (seperti ditulis, sumber `reads`) dan di `RexNode` (menangkap cast yang ditambah validator).
   - `CASE` menyimpan WHEN/THEN sebagai `SqlNodeList`, sehingga penelusurannya perlu ikut masuk ke list. Sebelum diperbaiki, `reads` untuk M1 kosong.

6. **Fungsi yang dipanggil dari bytecode harus `public`.** Janino menolak memanggil method dari kelas package-private dengan pesan "No applicable constructor/method", padahal signature-nya cocok. Janino juga tidak melakukan boxing, sehingga parameternya harus primitif. Null ditangani kode yang dihasilkan sebelum memanggil (strict null policy).

7. **Calcite Arus dan Calcite Flink bisa hidup berdampingan.** Uji kesetaraan menjalankan `calcite-core` 1.42 (evaluator) bersama `flink-table-planner-loader` 1.20 dalam satu JVM tanpa bentrok. Planner Flink memuat Calcite-nya sendiri di classloader terpisah. Di runtime Arus, evaluator cukup memakai `calcite-core` yang di-*shade* (D.11).

## Belum diuji

- Cakupan fungsi. Hanya ±15 fungsi yang dipakai di sini. Subset resmi perlu daftar fungsi eksplisit (*allow-list*), masing-masing dengan kasus kesetaraan terhadap Flink SQL: string, tanggal/zona waktu, pembagian integer, `ROUND`, perbandingan VARCHAR dengan spasi di ujung, dan semantik NULL di `AND`/`OR`.
- `TIMESTAMP_LTZ` dan zona waktu sesi. Spike ini memakai UTC dan `TIMESTAMP(3)` saja.
- Tipe bersarang (ROW, ARRAY, MAP) dari schema port.
- Penanganan error runtime, mis. pembagian dengan nol dan cast string tak valid: apakah record mendapat signal `INVALID` atau job gagal.
- Biaya memori dan waktu kompilasi untuk pipeline dengan ratusan ekspresi. Kompilasi terjadi di `open()` setiap restore.
