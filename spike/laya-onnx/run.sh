#!/usr/bin/env bash
# Laya -> ONNX spike: export, parity, quantization, head variants, then the Java runtime.
set -euo pipefail
cd "$(dirname "$0")"
LAYA_ENV=${LAYA_ENV:-/mnt/data/laya-env}
PY="$LAYA_ENV/bin/python"
mkdir -p out
[ -d .pydeps/onnxruntime ] || "$LAYA_ENV/bin/pip" install -q --target .pydeps onnx onnxruntime onnxscript

cd py
"$PY" torch_baseline.py
EXPORTER=legacy "$PY" export_onnx.py && mv ../out/laya.onnx ../out/laya-legacy.onnx
EXPORTER=dynamo "$PY" export_onnx.py
for v in all weights encoder head; do VARIANT=$v "$PY" quantize.py; done
"$PY" head_variants.py
"$PY" dump_head.py
cd ..

(cd java && mvn -q -DskipTests package)
CKPT=$(ls -d "$LAYA_ENV"/hf/hub/models--convaiinnovations--laya-multilingual/snapshots/*)
java -Xmx2g -jar java/target/laya-onnx-spike.jar out "$CKPT" | tee out/java.txt
