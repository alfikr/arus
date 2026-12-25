# Arus

Engine stream ETL berbasis Flink dengan siklus hidup ML bawaan (dataset → training → assessment → release → route) dan inference ONNX yang menerbitkan universal signals (skor, evidence, provenance).

![Alur Arus: control plane dan data plane satu job Flink](docs/arus-flow.gif)

Record mengalir dari source lewat `protect` (field sensitif dienkripsi), validasi, dan `context_dispatch` ke `onnx_infer` per context, lalu `signal_merge` ke sink. Route mengganti release model saat job berjalan. Sink dataset dan feedback menjadi bahan training ulang. Gambar dibuat ulang dengan `python3 docs/tools/flow_gif.py`.

- Tutorial: [docs/tutorial.md](docs/tutorial.md) (replikasi PostgreSQL ke PostgreSQL/MySQL dan dari/ke SQL Server, dari `validate` sampai upgrade di cluster)
- Spesifikasi: [docs/arus-spec.md](docs/arus-spec.md)
- Riwayat: [docs/archive/gde-spec-v1.md](docs/archive/gde-spec-v1.md) (Generic Decision Engine, konsep pendahulu)

Status pembangunan: [docs/roadmap.md](docs/roadmap.md). M1.1 sampai M1.4 sudah jalan: replikasi PostgreSQL → PostgreSQL/MySQL lewat CLI, perlindungan field sensitif (`protect` di source, `decrypt` di sink), node `filter`, `map`, `schema_cast` dengan ekspresi SQL yang hasilnya sama dengan Flink SQL, dan operasional replikasi: `schema_change` (`fail`/`evolve`/`ignore`), `on_delete`, metrik Prometheus, `probe`, dan monitor replication slot. SQL Server didukung sebagai source CDC (`arus.cdc-sqlserver`) dan sebagai tujuan `arus.jdbc`.

```yaml
nodes:
  - { id: not-void, type: filter, where: "status <> 'void'" }
  - { id: shape, type: map, set: { customer: "UPPER(customer)", unit: "amount / qty" }, drop: [qty] }
  - { id: fit, type: schema_cast, casts: { amount: "DECIMAL(12, 1)" } }
```

```bash
mvn -B -DskipTests install
java -jar arus-cli/target/arus.jar plugins
java -jar arus-cli/target/arus.jar keygen > pii-key.json      # kunci untuk protect.key: ${file:pii-key.json}
java -jar arus-cli/target/arus.jar validate pipeline.yaml [--catalog catalog.yaml]
java -jar arus-cli/target/arus.jar probe pipeline.yaml        # koneksi, hak akses, wal_level, slot, publication
java -jar arus-cli/target/arus.jar monitor pipeline.yaml      # lag dan status replication slot, juga saat job mati
java -jar arus-cli/target/arus.jar run pipeline.yaml --checkpoints chk/ [--restore latest] [--parallelism N] [--metrics-port 9249]
testkit/e2e.sh   # uji end-to-end: database lewat docker compose, kill -9, restore, rescale
```

Komponen yang direncanakan:
- `arus-studio`: control plane, editor pipeline, dataset, training, release, route
- `arus-runtime`: job Flink + ONNX Runtime
- `arus-trainer`: worker Python (sklearn → ONNX)

Spike:
- [spike/fraud-onnx](spike/fraud-onnx/README.md): tutorial fraud detection Flink + ONNX Runtime + Route via Kafka yang diganti tanpa restart, checkpoint/restore, dan source CDC PostgreSQL, termasuk urutan snapshot, penanda snapshot selesai, dan restore di tengah snapshot
- [spike/sql-expr](spike/sql-expr/README.md): evaluator ekspresi SQL (Calcite) di operator DataStream, setara dengan Flink SQL
- [spike/field-protect](spike/field-protect/README.md): biaya enkripsi field sensitif (Tink: AES-GCM, AES-SIV, HMAC), plaintext di checkpoint, dan rotasi kunci
- [spike/laya-onnx](spike/laya-onnx/README.md): Laya (mmBERT) sebagai model pemilih context lewat ONNX Runtime Java: ekspor, kesetaraan input dan output dengan PyTorch, latensi, kuantisasi
