# GDE: Generic Decision Engine
## Universal Evaluation & Signal Platform — Architecture Specification v1

| | |
|---|---|
| Status | **DRAFT v1: konsep dikunci, teknologi belum** |
| Tanggal | 2026-12-04 |
| Status arsip | **Digantikan** oleh [Arus spec](../arus-spec.md) (2026-12-05). Disimpan sebagai riwayat. |
| Normatif | §1–§13. Lampiran A bersifat **non-normatif** (kandidat teknologi). |

Kata **WAJIB**, **TIDAK BOLEH**, **SEBAIKNYA**, dan **BOLEH** dipakai dalam arti normatif (setara MUST, MUST NOT, SHOULD, MAY).

---

## 1. Tujuan dan batas

### 1.1 Apa itu GDE
GDE **mengorkestrasi berbagai mekanisme evaluasi** (aturan, statistik, ML, evaluator lain) terhadap suatu *subject*, lalu menerbitkan **universal signals** beserta skor, bukti, penjelasan, dan provenance.

| Sistem | Yang dilakukan | Beda dengan GDE |
|---|---|---|
| ML Inference Engine | Menjalankan model | GDE memperlakukan model sebagai salah satu evaluator |
| Transaction Anomaly Engine | Mengevaluasi transaksi | GDE mengevaluasi subject apa pun |
| Rules Engine | Menjalankan aturan | GDE memperlakukan aturan sebagai salah satu evaluator |
| **GDE** | Orkestrasi evaluasi → universal signals | — |

### 1.2 Prinsip utama
> **The engine must not understand the business; it must understand the evaluation.**

Domain boleh berkembang (subject baru, fitur baru, evaluator baru) tanpa memaksa perubahan pada core engine.

### 1.3 Prinsip arsitektur
| # | Prinsip | Konsekuensi normatif |
|---|---|---|
| P1 | **Domain agnostic** | Core TIDAK BOLEH memuat konsep HR, finance, procurement, inventory, dsb. Semua makna domain berada di registry (schema, profil, evaluator). |
| P2 | **Subject agnostic** | Subject bisa objek, aktivitas, event, transaksi, atau kondisi sistem. Core hanya mengenal `subject_type` sebagai string terdaftar. |
| P3 | **Evaluation agnostic** | Core memanggil evaluator lewat SPI (§7) tanpa mengetahui mekanisme internalnya. |
| P4 | **Signal standardized** | Semua hasil WAJIB memakai Universal Signal Contract (§8). |
| P5 | **Evidence based** | Setiap sinyal WAJIB dapat ditelusuri ke bukti, fitur, evaluator, dan versi (§8.5, §8.6). |
| P6 | **Multi-tenant aware** | Setiap konfigurasi, data, artefak, dan threshold WAJIB punya scope eksplisit (§10). |
| P7 | **Human & action independent** | GDE TIDAK BOLEH bergantung pada workflow review atau tindakan bisnis. Hasilnya tidak berisi kata kerja tindakan (approve, block, review). |
| P8 | **Extensible** | Evaluator, feature provider, aggregator, calibrator, transport baru ditambahkan lewat SPI/registry tanpa mengubah core. |

### 1.4 Batas tanggung jawab
```
 INPUT                     GENERIC DECISION ENGINE                         OUTPUT                      EXTERNAL CONSUMERS
 Subject      ─┐   ┌──────────────────────────────────────────────┐   ┌─ Signals          ─┐   ┌─ Business applications
 Context      ─┼──▶│ Schema · Feature · Registry · Evaluation ·   │──▶├─ Scores            ├──▶├─ Monitoring
 Data         ─┤   │ Aggregation                                  │   ├─ Evidence          │   ├─ Analytics
 Features     ─┘   └──────────────────────────────────────────────┘   ├─ Explanation       │   └─ Review systems
                                                                       └─ Provenance       ─┘
```
**GDE berhenti pada penerbitan hasil evaluasi. Konsumen menentukan tindakan.**

### 1.5 Bukan tanggung jawab GDE (non-goals)
- Menentukan tindakan bisnis (menolak, menahan, menyetujui, mengirim notifikasi).
- Menjalankan workflow review atau case management.
- Menyimpan data master domain (GDE hanya menyimpan salinan input evaluasi yang diperlukan untuk provenance, sesuai kebijakan retensi).
- Melatih model. Pipeline training adalah **produsen artefak** di luar core; GDE menerima, memvalidasi, dan menjalankan artefaknya (§9.4).

---

## 2. Glosarium

| Istilah | Definisi |
|---|---|
| **Scope** | Wilayah berlakunya sebuah entitas: `global`, `tenant:<id>`, atau `tenant:<id>/subject_type:<t>`. |
| **Subject** | Hal yang dievaluasi; diidentifikasi `subject_type` + `subject_id`. |
| **Subject Type** | Jenis subject terdaftar, punya schema data dan fitur. Contoh (bukan bagian core): `attendance.check_in`, `invoice.submitted`, `host.health`. |
| **Context** | Keterangan keadaan saat evaluasi: waktu kejadian, sumber, kanal, lokasi, korelasi. Bukan data subject itu sendiri. |
| **Data** | Payload subject sesuai schema subject type. |
| **Feature** | Nilai turunan yang dipakai evaluator; bisa *provided* (dikirim pemanggil) atau *derived* (dihitung feature provider). |
| **Feature Set** | Kumpulan definisi fitur berversi untuk satu subject type. |
| **Evaluator** | Unit evaluasi yang menerima data + fitur dan menghasilkan sinyal. Jenis: `rule`, `statistical`, `ml`, `external`, `composite`. |
| **Evaluator Version** | Versi tak berubah (immutable) dari evaluator beserta konfigurasi & artefaknya. |
| **Signal Type** | Jenis sinyal terdaftar dengan semantik universal (mis. `ANOMALY`). |
| **Signal** | Hasil evaluasi untuk satu signal type pada satu evaluasi. |
| **Score** | Nilai numerik sinyal, ternormalisasi 0–1. |
| **Signal State** | `ACTIVE`, `UNCERTAIN`, `INACTIVE`, `NOT_EVALUATED`. |
| **Evidence** | Fakta yang mendasari sinyal: nilai fitur, aturan yang terpenuhi, referensi data, pembanding. |
| **Explanation** | Penjelasan yang dapat dibaca manusia, berbasis template + parameter, dapat dilokalkan. |
| **Provenance** | Catatan lengkap asal hasil: versi engine, profil, evaluator, artefak (hash), schema, feature set, policy, waktu. |
| **Evaluation Profile** | Konfigurasi berversi yang mengikat subject type ke daftar evaluator, aggregation policy, dan threshold policy dalam suatu scope. |
| **Aggregation Policy** | Aturan menggabungkan output beberapa evaluator per signal type. |
| **Threshold Policy** | Ambang score → signal state per signal type. |
| **Feedback** | Kebenaran lapangan (ground truth) yang dikirim pihak luar tentang suatu evaluasi. Masukan opsional untuk dataset; GDE tidak bergantung padanya (P7). |
| **Dataset** | Kumpulan fitur + label berversi, sumber bagi pipeline training eksternal. |

---

## 3. Domain model

```
Scope ─┬─ SubjectType ── SubjectSchema(v) ── FeatureSet(v) ── FeatureDefinition
       │                                                         └─ FeatureProvider (SPI)
       ├─ SignalType (core | extension)
       ├─ Evaluator ── EvaluatorVersion(v) ─┬─ Artifact (hash)
       │                                    └─ emits: SignalType[]
       ├─ EvaluationProfile(v) ─┬─ binds: SubjectType
       │                        ├─ uses: EvaluatorVersion[] (mode: active | shadow)
       │                        ├─ AggregationPolicy(v)
       │                        └─ ThresholdPolicy(v)
       └─ Dataset(v) ── Feedback[]

EvaluationRequest ─▶ Evaluation ─┬─ EvaluatorRun[] ── RawSignal[]
                                 └─ EvaluationResult ─┬─ Signal[] ── Evidence[] / Explanation
                                                      └─ Provenance
```

Aturan model:
- Semua entitas konfigurasi **berversi dan immutable** setelah dipublikasikan; perubahan = versi baru.
- `Evaluation` selalu mereferensikan **versi persis** setiap entitas yang dipakai, sehingga hasil dapat direproduksi.
- Subject type, signal type ekstensi, profil, dan evaluator dapat dibuat di scope `global` atau `tenant`.

---

## 4. Signal type

### 4.1 Semantik
Signal type menyatakan **sifat hasil evaluasi**, bukan makna bisnis.

| Atribut | Isi |
|---|---|
| `code` | Kode stabil, huruf besar. Core: tanpa namespace. Ekstensi: `<namespace>.<NAME>` (mis. `acme.CUSTOM_RISK`). |
| `description` | Arti universal. |
| `value_kind` | `probability` (0–1 terkalibrasi), `score` (0–1 tidak terkalibrasi), `boolean`. |
| `default_aggregation` | Cara gabung bawaan (§6.5). |
| `scope` | `global` (core) atau tenant. |
| `status` | `active`, `deprecated`, `retired`. Kode tidak pernah dipakai ulang. |

### 4.2 Core signal set v1
| Kode | Arti universal |
|---|---|
| `ANOMALY` | Subject menyimpang dari pola normal pembanding (dirinya sendiri, kelompok, atau populasi). |
| `SUSPECT` | Subject menyerupai pola yang sebelumnya dinyatakan negatif oleh sumber kebenaran. |
| `INVALID` | Subject melanggar aturan validitas atau konsistensi yang terdefinisi. |
| `INCOMPLETE` | Data atau fitur yang diperlukan untuk evaluasi tidak lengkap. |
| `DUPLICATE` | Subject merupakan pengulangan atau salinan subject lain. |
| `LATE_DATA` | Data diterima melampaui batas waktu wajar dari waktu kejadian. |

Core set hanya bertambah lewat revisi spesifikasi. Kebutuhan lain memakai signal type ekstensi.

### 4.3 Ringkasan evaluasi (summary state)
Diturunkan dari signal state, **tanpa makna tindakan**:

| Summary | Kondisi |
|---|---|
| `CLEAR` | Semua sinyal yang dievaluasi `INACTIVE`. |
| `SIGNALED` | Minimal satu sinyal `ACTIVE`. |
| `UNCERTAIN` | Tidak ada `ACTIVE`, minimal satu `UNCERTAIN`. |
| `UNSCORED` | Evaluasi gagal atau tidak ada sinyal yang dapat dievaluasi. |

---

## 5. Component architecture

```
                    ┌──────────────────────────── GDE CORE ─────────────────────────────┐
 Ingress ──────────▶│ Request Gateway ─▶ Schema Validator ─▶ Profile Resolver           │
 (API / event       │                                         │                          │
  adapters, SPI)    │                                         ▼                          │
                    │                     Feature Resolver ◀── FeatureProvider (SPI)     │
                    │                                         │                          │
                    │                                         ▼                          │
                    │                     Evaluation Orchestrator                        │
                    │                       │ paralel, timeout, isolasi                  │
                    │                       ▼                                            │
                    │                     Evaluator Host ◀── Evaluator (SPI)             │
                    │                       │                 ArtifactLoader (SPI)       │
                    │                       ▼                                            │
                    │                     Calibrator (SPI) ─▶ Aggregator (SPI)           │
                    │                                         │                          │
                    │                                         ▼                          │
                    │                     Threshold Applier ─▶ Result Assembler          │
                    │                                           (evidence, explanation,  │
                    │                                            provenance)             │
                    └───────────────────────────────────────────┬───────────────────────┘
                                                                ▼
                                                   Result Publisher (SPI) ─▶ consumers
 ┌──────────── CONTROL PLANE ────────────┐   ┌──────── DATA PLANE (pendukung) ────────┐
 │ Registry Service                      │   │ Evaluation Store (hasil + provenance) │
 │ Evaluator Lifecycle Manager           │   │ Feedback Ingest                       │
 │ Policy Admin (aggregation, threshold) │   │ Dataset Builder                       │
 │ Artifact Validation                   │   │ Monitoring (drift, latensi, kualitas) │
 └───────────────────────────────────────┘   └───────────────────────────────────────┘
```

| Komponen | Tanggung jawab |
|---|---|
| Request Gateway | Menerima permintaan, menetapkan `evaluation_id`, idempotensi, scope tenant. |
| Schema Validator | Validasi data & context terhadap schema subject type versi yang berlaku. |
| Profile Resolver | Memilih profil sesuai urutan resolusi scope (§10.2). |
| Feature Resolver | Menggabungkan fitur *provided* dan *derived*; menandai fitur hilang. |
| Evaluation Orchestrator | Menjalankan evaluator aktif & shadow secara paralel, dengan timeout dan isolasi kegagalan. |
| Evaluator Host | Memuat & menjalankan implementasi evaluator lewat SPI. |
| Calibrator | Memetakan output mentah ke skala signal type. |
| Aggregator | Menggabungkan output antar-evaluator per signal type. |
| Threshold Applier | Score → signal state; menghitung summary. |
| Result Assembler | Menyusun evidence, explanation, provenance sesuai kontrak. |
| Result Publisher | Mengirim hasil ke transport (sinkron/asinkron). |
| Registry Service | CRUD & versi seluruh entitas konfigurasi. |
| Evaluator Lifecycle Manager | Transisi status evaluator, gerbang promosi. |
| Artifact Validation | Integritas, kompatibilitas, dan uji kesetaraan artefak. |
| Evaluation Store | Riwayat hasil + provenance untuk audit & replay. |
| Feedback Ingest | Menerima ground truth dari pihak luar, terhubung ke `evaluation_id`. |
| Dataset Builder | Membentuk dataset berversi dari evaluasi + feedback. |
| Monitoring | Latensi, error, distribusi skor, drift, kualitas per evaluator/signal/tenant. |

---

## 6. Evaluation lifecycle

### 6.1 Mode evaluasi
| Mode | Perilaku |
|---|---|
| `sync` | Pemanggil menunggu hasil (anggaran waktu ditentukan profil). |
| `async` | Diterima, hasil diterbitkan kemudian. |
| `batch` | Banyak subject sekaligus. |
| `replay` | Evaluasi ulang subject historis dengan versi yang **dipin** atau versi terbaru, untuk perbandingan. |

Evaluator berstatus `shadow` selalu dijalankan **tanpa memengaruhi** hasil utama; hasilnya disimpan terpisah.

### 6.2 State evaluasi
```
RECEIVED ─▶ VALIDATED ─▶ FEATURES_RESOLVED ─▶ EVALUATING ─▶ AGGREGATED ─▶ COMPLETED ─▶ PUBLISHED
    │            │                │                 │
    ▼            ▼                ▼                 ▼
 REJECTED    REJECTED         (fitur hilang      PARTIAL (sebagian evaluator gagal/timeout)
 (duplikat   (schema tidak    → lanjut, sinyal   FAILED  (tidak ada evaluator yang berhasil)
  idempoten)  valid)           terkait NOT_EVALUATED)
```
- `REJECTED`: masukan tidak sah; tidak ada sinyal.
- `PARTIAL`: hasil tetap diterbitkan; sinyal dari evaluator gagal bernilai `NOT_EVALUATED`.
- `FAILED`: diterbitkan dengan summary `UNSCORED`.
- Hasil yang sudah `PUBLISHED` **immutable**. Evaluasi ulang menghasilkan evaluasi baru yang mereferensikan evaluasi lama (`supersedes`).

### 6.3 Langkah evaluasi
1. Terima request; tetapkan `evaluation_id`; cek idempotency key `(tenant, subject_type, subject_id, idempotency_key)`.
2. Resolusi scope dan profil (§10.2); pin semua versi.
3. Validasi data & context terhadap schema.
4. Resolusi fitur: provided → derived (FeatureProvider) → catat fitur hilang.
5. Jalankan evaluator aktif & shadow paralel, dengan timeout per evaluator.
6. Kalibrasi output tiap evaluator.
7. Agregasi per signal type.
8. Terapkan threshold → signal state → summary.
9. Susun evidence, explanation, provenance.
10. Simpan & terbitkan.

### 6.4 Lifecycle evaluator
```
DRAFT ─▶ VALIDATED ─▶ SHADOW ─▶ ACTIVE ─▶ DEPRECATED ─▶ RETIRED
            ▲  (gagal validasi → kembali DRAFT)
```
| Transisi | Gerbang |
|---|---|
| DRAFT → VALIDATED | Artefak lolos integritas, kontrak I/O sesuai, uji kesetaraan (jika artefak hasil konversi). |
| VALIDATED → SHADOW | Didaftarkan ke profil sebagai shadow. |
| SHADOW → ACTIVE | Metrik per signal type lolos ambang promosi pada data shadow; disetujui pemilik scope. |
| ACTIVE → DEPRECATED | Ada pengganti aktif; tetap dapat dipakai replay. |
| DEPRECATED → RETIRED | Tidak dipakai profil mana pun; artefak tetap disimpan sesuai retensi audit. |

### 6.5 Agregasi (bawaan)
| Strategi | Arti |
|---|---|
| `max` (bawaan) | Ambil score tertinggi antar-evaluator. |
| `weighted_mean` | Rata-rata berbobot (bobot di policy). |
| `priority` | Ambil dari evaluator dengan prioritas tertinggi yang berhasil. |
| `any_active` / `all_active` | Untuk `boolean`. |
Strategi lain ditambahkan lewat Aggregator SPI.

---

## 7. Service Provider Interfaces (SPI)

Antarmuka dinyatakan secara **netral bahasa**. Implementasi boleh in-process, out-of-process, atau remote; core hanya melihat kontrak ini.

### 7.1 Evaluator SPI
```
interface Evaluator {
  describe() -> EvaluatorDescriptor
      // kind, emits: SignalType[], required_features[], optional_features[],
      // value_kind per signal, deterministic: bool, typical_latency_class
  validate(config, artifact_ref) -> ValidationReport
  evaluate(EvaluationInput) -> EvaluatorOutput
}

EvaluationInput  { evaluation_id, scope, subject{type,id}, context, data, features{name→value},
                   missing_features[], config }
EvaluatorOutput  { status: OK | PARTIAL | ERROR,
                   signals: [{ type, raw_value, evidence[], explanation_keys[] }],
                   diagnostics{}, duration_ms }
```
Aturan: evaluator TIDAK BOLEH mengirim sinyal di luar `emits`; TIDAK BOLEH punya efek samping eksternal; WAJIB mengembalikan evidence untuk setiap sinyal bukan-nol.

### 7.2 FeatureProvider SPI
```
interface FeatureProvider {
  describe() -> { provides: FeatureDefinition[], requires: (data paths | features)[] }
  resolve(subject, context, data, available_features) -> { features{}, missing[] }
}
```
Feature provider boleh stateful (mis. agregat jendela waktu per subject) selama state-nya ber-scope tenant.

### 7.3 Calibrator SPI
`calibrate(signal_type, raw_value, evaluator_version) -> value(0..1)`

### 7.4 Aggregator SPI
`aggregate(signal_type, [{evaluator_version, value, evidence}], policy) -> { value, contributing[] }`

### 7.5 ArtifactLoader SPI
`load(artifact_ref{uri, format, hash}) -> LoadedArtifact` — WAJIB memverifikasi hash; TIDAK BOLEH memuat format yang dapat mengeksekusi kode arbitrer saat dimuat.

### 7.6 Ingress / Publisher SPI
Adapter transport untuk menerima request dan menerbitkan hasil (API, event stream, batch file). Kontrak payload tetap §8/§12.

---

## 8. Universal Signal Contract v1

### 8.1 Evaluation Result
```json
{
  "contract_version": "1.0",
  "evaluation_id": "ev_01J…",
  "supersedes": null,
  "scope": { "tenant_id": "t_123" },
  "subject": { "type": "attendance.check_in", "id": "att_987", "ref": "optional://uri" },
  "occurred_at": "2026-12-04T07:58:12Z",
  "evaluated_at": "2026-12-04T07:58:13Z",
  "mode": "async",
  "status": "COMPLETED",
  "summary": "SIGNALED",
  "signals": [ /* §8.2 */ ],
  "evidence": [ /* §8.3 */ ],
  "provenance": { /* §8.5 */ }
}
```
`status`: `COMPLETED | PARTIAL | FAILED`. `summary`: §4.3.

### 8.2 Signal
```json
{
  "type": "ANOMALY",
  "state": "ACTIVE",
  "value": 0.82,
  "value_kind": "probability",
  "thresholds": { "uncertain": 0.5, "active": 0.7 },
  "evidence_refs": ["e1", "e2"],
  "explanation": { "key": "core.anomaly.feature_deviation", "params": { "feature": "distance_from_previous_km", "value": 12.4 } },
  "sources": [ { "evaluator": "geo-anomaly", "version": "3", "value": 0.82, "role": "active" } ]
}
```
`state`: `ACTIVE | UNCERTAIN | INACTIVE | NOT_EVALUATED`. Sinyal yang dideklarasikan profil tapi tidak dapat dievaluasi WAJIB tetap muncul dengan `NOT_EVALUATED`.

### 8.3 Evidence
```json
{ "id": "e1", "kind": "feature", "name": "distance_from_previous_km", "value": 12.4,
  "baseline": { "p95": 1.8 }, "weight": 0.41, "source": "geo-anomaly@3" }
```
`kind`: `feature | rule | reference | comparison | data`. Evidence TIDAK BOLEH memuat data pribadi melebihi yang diizinkan kebijakan scope; bisa berupa referensi.

### 8.4 Explanation
- Berbasis `key` + `params`; teks dirender konsumen dari katalog terjemahan (per tenant/bahasa).
- Core menyediakan katalog kunci generik (`core.*`); evaluator boleh mendaftarkan kunci sendiri.

### 8.5 Provenance
```json
{
  "engine_version": "1.0.0",
  "profile": { "id": "p_att", "version": "7" },
  "subject_schema_version": "2",
  "feature_set_version": "4",
  "aggregation_policy_version": "1",
  "threshold_policy_version": "3",
  "evaluators": [
    { "id": "geo-anomaly", "version": "3", "artifact_hash": "sha256:…", "status": "OK", "duration_ms": 4, "role": "active" },
    { "id": "geo-anomaly", "version": "4", "artifact_hash": "sha256:…", "status": "OK", "duration_ms": 5, "role": "shadow" }
  ],
  "missing_features": [],
  "timings_ms": { "features": 3, "evaluate": 6, "total": 12 }
}
```
Hasil shadow tidak tampil di `signals`, hanya di provenance & Evaluation Store.

### 8.6 Aturan versi kontrak
- Perubahan **aditif** (field baru opsional) → minor (`1.x`).
- Perubahan makna/hapus field → major; dua versi major didukung paralel selama masa transisi.
- Konsumen WAJIB mengabaikan field yang tidak dikenal.

---

## 9. Registry

### 9.1 Entitas
`SubjectType`, `SubjectSchema`, `FeatureSet`, `FeatureDefinition`, `FeatureProvider`, `SignalType`, `Evaluator`, `EvaluatorVersion`, `Artifact`, `EvaluationProfile`, `AggregationPolicy`, `ThresholdPolicy`, `ExplanationCatalog`, `Dataset`.

### 9.2 Aturan umum
- Setiap entitas punya `scope`, `version`, `status`, `created_by`, `created_at`.
- Versi yang sudah dipublikasikan immutable.
- Penghapusan = pensiun (`retired`), bukan hapus fisik, selama masih direferensikan evaluasi tersimpan.
- Semua perubahan registry diaudit dan diterbitkan sebagai event (§12.2).

### 9.3 Kompatibilitas
Saat profil dipublikasikan, registry WAJIB memeriksa:
- fitur wajib setiap evaluator tersedia di feature set;
- `emits` evaluator ⊆ signal type yang berlaku di scope;
- threshold tersedia untuk setiap signal type yang di-emit;
- versi schema kompatibel.

### 9.4 Artefak
- Disimpan beralamat konten (hash) dengan metadata format, ukuran, produsen (training run eksternal), dan lineage dataset.
- Format yang diterima didaftarkan sebagai **format profile**; format yang mengeksekusi kode saat dimuat ditolak.
- Artefak hasil konversi WAJIB lulus uji kesetaraan output terhadap sumbernya pada sampel acuan.

### 9.5 Dataset & feedback
- Feedback: `{ evaluation_id, signal_type?, truth: POSITIVE | NEGATIVE | UNKNOWN, source, at }`, opsional.
- Dataset dibentuk dari evaluasi + feedback dengan versi feature set tertentu; scope tenant, lintas tenant hanya dengan kebijakan eksplisit.
- GDE tidak mensyaratkan feedback untuk beroperasi (P7).

---

## 10. Multi-tenancy

### 10.1 Scope
| Entitas | Scope yang diizinkan |
|---|---|
| Core signal type, katalog `core.*` | global |
| Subject type, schema, feature set | global atau tenant |
| Evaluator, artefak | global atau tenant |
| Profil, threshold, aggregation policy | global, tenant, atau tenant/subject_type |
| Evaluasi, evidence, feedback, dataset | **selalu tenant** |

### 10.2 Urutan resolusi
`tenant/subject_type` → `tenant` → `global`. Entitas di scope lebih sempit mengesampingkan yang lebih luas.

### 10.3 Isolasi
- Data evaluasi, state feature provider, dan dataset TIDAK BOLEH terbaca lintas tenant.
- Evaluator global yang dilatih dari data banyak tenant hanya boleh ada dengan persetujuan eksplisit tiap tenant sumber.
- Kuota & batas laju per tenant.

---

## 11. ERD (konseptual)

```mermaid
erDiagram
  SCOPE ||--o{ SUBJECT_TYPE : owns
  SCOPE ||--o{ SIGNAL_TYPE : owns
  SCOPE ||--o{ EVALUATOR : owns
  SCOPE ||--o{ EVALUATION_PROFILE : owns
  SUBJECT_TYPE ||--o{ SUBJECT_SCHEMA : versions
  SUBJECT_TYPE ||--o{ FEATURE_SET : versions
  FEATURE_SET ||--o{ FEATURE_DEFINITION : contains
  FEATURE_DEFINITION }o--|| FEATURE_PROVIDER : "derived by"
  EVALUATOR ||--o{ EVALUATOR_VERSION : versions
  EVALUATOR_VERSION }o--o| ARTIFACT : uses
  EVALUATOR_VERSION }o--o{ SIGNAL_TYPE : emits
  EVALUATION_PROFILE ||--o{ PROFILE_EVALUATOR : binds
  PROFILE_EVALUATOR }o--|| EVALUATOR_VERSION : "active|shadow"
  EVALUATION_PROFILE }o--|| SUBJECT_TYPE : for
  EVALUATION_PROFILE }o--|| AGGREGATION_POLICY : uses
  EVALUATION_PROFILE }o--|| THRESHOLD_POLICY : uses
  EVALUATION ||--o{ EVALUATOR_RUN : has
  EVALUATION ||--o{ SIGNAL : produces
  SIGNAL ||--o{ EVIDENCE : "supported by"
  EVALUATION }o--|| EVALUATION_PROFILE : "pinned version"
  EVALUATION ||--o{ FEEDBACK : receives
  DATASET }o--o{ EVALUATION : "built from"
  DATASET }o--|| FEATURE_SET : "uses version"
  ARTIFACT }o--o| DATASET : "trained on"
```

---

## 12. API & event contract (konseptual)

### 12.1 API
| Operasi | Endpoint | Catatan |
|---|---|---|
| Evaluasi sinkron | `POST /v1/evaluations` | Body: scope, subject, context, data, features?, mode, idempotency_key. Respon: Evaluation Result. |
| Evaluasi batch | `POST /v1/evaluations:batch` | Respon: id batch; hasil via event/GET. |
| Ambil hasil | `GET /v1/evaluations/{id}` | Termasuk provenance; shadow hanya untuk peran admin. |
| Replay | `POST /v1/evaluations/{id}:replay` | `pin: original | latest`. |
| Feedback | `POST /v1/evaluations/{id}/feedback` | Opsional. |
| Registry | `GET/POST /v1/registry/{entity}`, `POST /v1/registry/{entity}/{id}/versions`, `POST …/versions/{v}:publish` | Entitas §9.1. |
| Lifecycle evaluator | `POST /v1/registry/evaluators/{id}/versions/{v}:transition` | Gerbang §6.4. |
| Validasi artefak | `POST /v1/artifacts:validate` | |
| Katalog signal type | `GET /v1/signal-types` | |

Semua endpoint ber-scope tenant dari identitas pemanggil; scope global hanya untuk peran platform.

### 12.2 Event
| Event | Diterbitkan saat |
|---|---|
| `gde.evaluation.requested` | (masuk) permintaan evaluasi asinkron |
| `gde.evaluation.completed` | hasil diterbitkan (payload = Evaluation Result) |
| `gde.evaluation.failed` | evaluasi `FAILED`/`REJECTED` |
| `gde.shadow.completed` | hasil shadow tersedia (untuk pemantauan) |
| `gde.feedback.recorded` | feedback diterima |
| `gde.registry.changed` | entitas registry dipublikasikan/berubah status |
| `gde.evaluator.transitioned` | lifecycle evaluator berubah |

Amplop event: `id, type, source, time, tenant_id, subject_type, subject_id, contract_version, data`. Kunci partisi: `tenant_id + subject_id` (urutan per subject terjaga).

---

## 13. Persyaratan non-fungsional

| Area | Persyaratan |
|---|---|
| Reproduksibilitas | Evaluasi dengan versi dipin + input sama WAJIB menghasilkan output sama untuk evaluator `deterministic`. |
| Idempotensi | Request ulang dengan idempotency key sama → hasil yang sama, tanpa evaluasi ganda. |
| Degradasi | Kegagalan sebagian evaluator → `PARTIAL`, bukan gagal total. GDE tidak boleh menjadi penghalang bagi sistem pemanggil. |
| Latensi | Kelas latensi per profil (mis. interaktif, near-real-time, batch); anggaran waktu per evaluator. |
| Keamanan | Integritas artefak (hash), larangan format yang mengeksekusi kode, isolasi evaluator, otorisasi per scope, audit registry. |
| Privasi | Minimisasi data di evidence; retensi per scope; hak subjek data dihormati konsumen (mis. UU PDP Pasal 10 — keputusan berdampak signifikan tidak boleh semata otomatis; GDE hanya penyedia sinyal). |
| Observabilitas | Metrik per tenant/subject type/evaluator/signal: latensi, error, distribusi skor, laju ACTIVE, drift, kesepakatan shadow vs active. |

---

## Lampiran A (non-normatif): kandidat teknologi deployment presensi

Belum dikunci. Dicatat agar keputusan sebelumnya tidak hilang.

| Kebutuhan | Kandidat |
|---|---|
| Transport event | Kafka (outbox/inbox platform rs) |
| Host evaluasi stream | Flink (feature provider stateful, orkestrasi asinkron) |
| Format artefak ML | ONNX (ekspor sklearn via `skl2onnx`); pickle/joblib ditolak |
| Training | sklearn di pipeline eksternal (multi-label, `CalibratedClassifierCV`) |
| Evaluator rule | Port aturan `suspicion.js` / `webdevice.js` |
| Cache & state | Redis |
| Store | PostgreSQL (registry, evaluation store), object storage untuk artefak & dataset |

## Lampiran B: pemetaan ke platform presensi

- `decision-service` = deployment GDE di platform presensi.
- Presensi mendaftarkan subject type (mis. `attendance.check_in`, `leave.request`, `time_entry`), schema, feature set, profil, dan evaluatornya. Semua itu **di luar core**.
- trx-attendance & UI review adalah **konsumen**: memetakan sinyal ke tindakan (antrean review, menahan proses hilir) dan mengirim hasil review sebagai feedback.

## Lampiran C: pertanyaan terbuka

1. Apakah core signal set v1 (§4.2) sudah final, termasuk nama `SUSPECT`?
2. Model scope: apakah perlu tingkat di antara global dan tenant (mis. *industry pack* / template bersama)?
3. Apakah `composite` evaluator (evaluator yang memakai sinyal evaluator lain) masuk v1 atau v2?
4. Kebijakan retensi default untuk evaluasi, evidence, dan dataset.
5. Kelas latensi standar dan anggaran waktu default.
6. Apakah feedback boleh per signal type atau hanya per evaluasi?
