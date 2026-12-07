# Spike: Laya sebagai model pemilih context lewat ONNX

Menguji Lampiran D.14 [spec](../../docs/arus-spec.md): bisakah [Laya](https://github.com/NandhaKishorM/laya) menjadi model pemilih context untuk record tanpa key (§5.9) di data plane yang hanya menjalankan ONNX (P7)? Yang diuji:
1. Ekspor ke ONNX.
2. Apakah output ONNX sama dengan PyTorch.
3. Apakah input bisa disusun di Java persis seperti di Python.
4. Latensi dan throughput per record di CPU lewat ONNX Runtime Java.

Checkpoint yang dipakai adalah `convaiinnovations/laya-multilingual`:
- encoder mmBERT-base (ModernBERT, 22 layer, hidden 768, vocab 256 ribu) dengan head keputusan 2 layer;
- 322 juta parameter, 61% di antaranya tabel embedding vocab.

Model ini menjawab pertanyaan bertipe (`choice`, `score`, `noul`) atas sebuah state, dalam satu forward pass. Pemilih context adalah satu pertanyaan `choice`: "tim mana yang menangani kasus di `text`?", dengan lima context sebagai opsinya ([py/spike_setup.py](py/spike_setup.py)).

## Menjalankan

```bash
./run.sh            # ekspor, kesetaraan, kuantisasi, varian head, lalu Java
```

- Butuh checkpoint di `/mnt/data/laya-env` (venv tempat package `laya` 0.4.9 dipasang; checkpoint di cache HF-nya). Tidak ada akses jaringan saat jalan.
- `onnx`, `onnxruntime`, dan `onnxscript` dipasang ke `.pydeps/` (di-ignore), sehingga venv Laya tidak diubah.
- Output ada di `out/`. `laya.onnx` berukuran 1,2 GiB.
- Diukur di AMD Ryzen 7 5800U (8 core / 16 thread), JDK 21, ONNX Runtime 1.32.

## Hasil

**Ekspor dan kesetaraan** (19 record: 16 pendek ±105 token, 3 panjang 249–486 token; batas sliding attention 128 token):

| exporter | ukuran | argmax sama | selisih logit maks. | batch ber-padding |
|---|---|---|---|---|
| `torch.onnx.export(dynamo=False)` (TorchScript) | 1229 MiB | 16/16 | **2,43** | 0,60 |
| `torch.onnx.export(dynamo=True)` | 1231 MiB | 19/19 | **3,7·10⁻⁵** | 2,9·10⁻⁵ |

**Input di Java** (27 state, termasuk kutip, backslash, karakter kontrol, U+2028, emoji, `<mask>`, aksara CJK, Arab, Devanagari, Thai):

| tahap | identik dengan Python |
|---|---|
| state JSON | 27/27 |
| token id state (DJL `tokenizers` 0.41, `tokenizer.json` checkpoint) | 27/27 |
| sequence penuh (head + state + `[SEP]`) | 27/27 |
| logit ONNX Runtime Java vs PyTorch | argmax 19/19, selisih maks. 3,7·10⁻⁵ |

**Latensi per record** di Java (serialisasi, tokenisasi, dan inference; satu pemanggil):

| intra-op thread | pendek (±105 token) p50 / p99 | panjang (250–490 token) p50 / p99 |
|---|---|---|
| 1 | 277 / 311 ms | 838 / 1985 ms |
| 4 | 134 / 155 ms | 392 / 875 ms |

Menyusun input saja (JSON, tokenizer, dan head) hanya 32 µs per record. Angka latensi dan throughput berubah ±10% antar-run; yang tercantum dari `out/java.txt`.

**Throughput** (record pendek, record/dtk):

| cara | 1 | 4 | 8 | 16 |
|---|---|---|---|---|
| satu session bersama, intra-op 1, N thread pemanggil | 3,4 | 8,9 | 12,4 | 11,9 |
| satu session, intra-op 16, micro-batch N record | 5,5 | 6,7 | 6,1 | 5,7 |

**Memori.** Session pertama menambah RSS 1212 MiB, dan session kedua di JVM yang sama menambah 748 MiB lagi. Memuat tokenizer butuh 5,5 dtk (vocab 256 ribu), memuat session 2,8–3,7 dtk.

**Kuantisasi int8 dinamis** (ONNX Runtime `quantize_dynamic`, per-channel):

| yang dikuantisasi | ukuran | argmax sama dengan PyTorch | p50 pendek, 4 thread |
|---|---|---|---|
| tidak ada (fp32) | 1231 MiB | 19/19 | 116 ms |
| semua MatMul/Gemm | 883 MiB | 2/19 | 68 ms |
| MatMul berbobot saja | 883 MiB | 2/19 | 69 ms |
| encoder saja (88 MatMul) | 915 MiB | 4/19 | 73 ms |
| head keputusan saja (8 MatMul) | 1198 MiB | 19/19 | 113 ms |

**Panjang head pertanyaan** (lewat `laya.onnx_agent.ONNXAgent` atas graph yang sama, 16 record pendek, semua core):

| varian | token p50 | benar | p50 |
|---|---|---|---|
| instruksi + deskripsi opsi lengkap | 106 | 11/16 | 156 ms |
| hanya nama opsi | 55 | 13/16 | 102 ms |
| deskripsi pendek | 65 | 14/16 | 109 ms |

Angka "benar" adalah zero-shot atas 16 contoh buatan sendiri. Angka ini hanya menunjukkan bahwa head yang lebih pendek tidak lebih buruk, bukan akurasi model.

## Temuan

1. **Ekspor ONNX bisa dan setara, tetapi hanya dengan exporter dynamo.**
   - Exporter TorchScript (`dynamo=False`) menghasilkan graph yang termuat dan argmax-nya kebetulan sama, tetapi logitnya bergeser sampai 2,4. Itu cukup untuk mengubah keputusan di dekat batas, dan merusak kalibrasi probabilitas yang menjadi dasar `UNCERTAIN`.
   - Exporter dynamo setara sampai 3,7·10⁻⁵, termasuk untuk sequence yang melewati jendela sliding attention, jauh lebih panjang dari dummy ekspor, dan batch ber-padding.
   - Untuk ekspor, fast path `nn.TransformerEncoderLayer` harus dimatikan (`torch.backends.mha.set_fastpath_enabled(False)`), karena operator fused-nya tidak punya terjemahan ONNX.
   - Pelajarannya untuk §6.4: uji kesetaraan wajib membandingkan logit dengan toleransi, bukan hanya argmax atau label.
2. **Input bisa disusun di Java persis seperti di Python, asal tiga hal ikut di release:**
   - `tokenizer.json`;
   - head pertanyaan yang sudah di-tokenisasi (`[CLS] <tipe> instruksi [SEP] [MASK] opsi0 … [SEP]`) beserta posisi marker opsinya;
   - aturan serialisasi state.

   Head hanya bergantung pada pertanyaan, jadi bisa dihitung sekali saat compile. Per record, runtime cukup menyerialisasi state, men-tokenisasi, dan menyambungnya.

   Serialisasi state harus meniru `json.dumps(ensure_ascii=False)` Python byte demi byte, termasuk separator `", "`/`": "` dan escape `\u00XX` huruf kecil. Writer JSON umum seperti Jackson berbeda di separator. Bedanya tidak memunculkan error, hanya menggeser token dan diam-diam mengubah prediksi.
3. **Biayanya dua orde di atas model tabular.**
   - Satu record pendek butuh ±0,28 core-detik (±26 GFLOP: ±125 juta parameter non-embedding × ±105 token). Bandingkan dengan 2–6 ms di spike fraud-onnx.
   - Satu mesin 8 core hanya sanggup 12–14 record/dtk.
   - Biaya ini tidak bisa ditekan dengan batching, karena modelnya compute-bound, bukan terbatas bandwidth bobot: micro-batch malah lebih lambat dari pemanggil paralel. Menambah thread di atas jumlah core fisik juga tidak menolong.
   - Akibatnya, jalur model `context_dispatch` hanya layak untuk porsi kecil record (yang tidak membawa key) dan harus dipanggil secara async dengan kapasitas terbatas. Jalur key tetap jalur utama.
4. **Head pertanyaan adalah sebagian besar biaya.** Pertanyaan dan deskripsi opsi memakan 85 dari ±105 token. Karena encoder-nya bidirectional, head tidak bisa di-cache terpisah dari state: semua token dihitung ulang tiap record. Memangkas deskripsi opsi menurunkan latensi ±35% tanpa terlihat merusak akurasi di sampel kecil ini. Teks pertanyaan perlu diperlakukan sebagai bagian dari release, karena mengubahnya mengubah biaya dan perilaku.
5. **Kuantisasi int8 dinamis merusak encoder.**
   - Mengkuantisasi encoder mmBERT membalik 15–17 dari 19 jawaban. Penyebab yang paling mungkin adalah aktivasi outlier di ModernBERT (belum dibuktikan).
   - Head keputusan aman dikuantisasi, tetapi tidak memberi keuntungan.
   - Ukuran juga hampir tidak turun, karena 61% bobot ada di tabel embedding (Gather) yang tidak ikut dikuantisasi.
6. **Memori: satu session per JVM.**
   - Session fp32 memakan ±1,2 GiB RSS, dan session kedua menambah ±750 MiB.
   - `OrtSession.run` aman dipanggil dari banyak thread. Karena itu runtime perlu satu session bersama per TaskManager, bukan satu per subtask.
   - Memuat tokenizer dan session ±8–9 dtk, sehingga pergantian release lewat Route harus memuat di latar belakang sebelum berpindah.
7. **Kemampuan zero-shot:** benar 11–14 dari 16 contoh tanpa pelatihan. Ini bukan penilaian akurasi. Assessment sungguhan butuh label "context mana yang benar", yang masih pertanyaan terbuka di D.14.

## Belum diuji

- Model yang lebih kecil, mis. distilasi ke encoder 6 layer atau classifier yang dilatih langsung di atas embedding, dan apakah masih cukup akurat.
- Kuantisasi statis dengan kalibrasi, fp16/bf16, dan pemangkasan vocab embedding ke token yang benar-benar dipakai.
- Pertanyaan `choice` dengan beberapa jawaban sekaligus (multi-context) dan kalibrasi `UNCERTAIN` (temperature, abstain).
- Inference di dalam operator Flink: async I/O, kapasitas antrean, perilaku saat backpressure, timeout → `UNCERTAIN`.
- GPU.
