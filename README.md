# Arus

Engine stream ETL berbasis Flink dengan siklus hidup ML bawaan (dataset → training → assessment → release → route) dan inference ONNX yang menerbitkan universal signals (skor, evidence, provenance).

- Spesifikasi: [docs/arus-spec.md](docs/arus-spec.md)
- Riwayat: [docs/archive/gde-spec-v1.md](docs/archive/gde-spec-v1.md) (Generic Decision Engine, konsep pendahulu)

Komponen yang direncanakan:
- `arus-studio`: control plane, editor pipeline, dataset, training, release, route
- `arus-runtime`: job Flink + ONNX Runtime
- `arus-trainer`: worker Python (sklearn → ONNX)

Spike:
- [spike/fraud-onnx](spike/fraud-onnx/README.md): tutorial fraud detection Flink + ONNX Runtime + Route via Kafka yang diganti tanpa restart, checkpoint/restore, dan source CDC PostgreSQL
