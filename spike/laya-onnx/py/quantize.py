"""Dynamic int8 quantization of the exported graph: size, parity against PyTorch, and Python ORT latency."""
import json
import os
import time

from spike_setup import OUT, QUESTIONS

import numpy as np
import onnxruntime as ort
from onnxruntime.quantization import QuantType, quantize_dynamic

fp32 = os.path.join(OUT, "laya.onnx")
VARIANT = os.environ.get("VARIANT", "weights")   # all | weights | encoder | head
int8 = os.path.join(OUT, f"laya-int8-{VARIANT}.onnx")
if not os.path.exists(int8):
    import onnx
    t0 = time.perf_counter()
    exclude = []
    if VARIANT == "weights":
        # Only MatMuls with a weight operand. Activation x activation MatMuls (QK^T, AV) quantized
        # with one dynamic scale per tensor lose too much; the naive "all" variant flips 17/19 answers.
        g = onnx.load(fp32, load_external_data=False).graph
        weights = {t.name for t in g.initializer}
        exclude = [n.name for n in g.node if n.op_type == "MatMul" and not any(i in weights for i in n.input)]
        print(f"excluding {len(exclude)} activation x activation MatMuls")
    if VARIANT in ("encoder", "head"):
        # Quantize one side only, to find which part is sensitive.
        g = onnx.load(fp32, load_external_data=False).graph
        weights = {t.name for t in g.initializer}

        def scope(n):
            md = {p.key: p.value for p in n.metadata_props}
            return md.get("pkg.torch.onnx.name_scopes", "")
        keep = lambda n: (n.op_type == "MatMul" and any(i in weights for i in n.input)
                          and (("'m.encoder'" in scope(n)) == (VARIANT == "encoder")))
        exclude = [n.name for n in g.node if n.op_type in ("MatMul", "Gemm") and not keep(n)]
        print(f"quantizing {sum(1 for n in g.node if keep(n))} MatMuls ({VARIANT})")
    # quant_pre_process re-serializes a >1 GiB graph and fails on the protobuf limit; quantize directly.
    quantize_dynamic(fp32, int8, weight_type=QuantType.QInt8, per_channel=True,
                     op_types_to_quantize=["MatMul", "Gemm"], nodes_to_exclude=exclude)
    print(f"quantized in {time.perf_counter() - t0:.0f}s")

rows = json.load(open(os.path.join(OUT, "inputs.json")))
labels = list(QUESTIONS["context"]["criteria"])


def feed(r):
    n, k = len(r["input_ids"]), len(r["markers"])
    return {"input_ids": np.array([r["input_ids"]]), "attention_mask": np.ones((1, n), np.int64),
            "marker_pos": np.array([r["markers"]]), "marker_mask": np.ones((1, k), bool),
            "qtype": np.array([r["qtype"]])}


def softmax(z):
    e = np.exp(z - z.max())
    return e / e.sum()


result = {}
for name, path in [("fp32", fp32), ("int8", int8)]:
    for threads in (1, 4):
        so = ort.SessionOptions()
        so.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
        so.intra_op_num_threads = threads
        so.inter_op_num_threads = 1
        s = ort.InferenceSession(path, sess_options=so, providers=["CPUExecutionProvider"])
        s.run(["logits"], feed(rows[0]))
        agree = correct = 0
        dp = 0.0
        ms = []
        for r in rows:
            k = len(r["markers"])
            t0 = time.perf_counter()
            o = s.run(["logits"], feed(r))[0][0, :k]
            ms.append((time.perf_counter() - t0) * 1000)
            p, pt = softmax(o), softmax(np.array(r["torch_logits"]))
            dp = max(dp, float(np.abs(p - pt).max()))
            agree += int(p.argmax() == pt.argmax())
            correct += int(labels[int(p.argmax())] == r["label"])
        short = [m for r, m in zip(rows, ms) if len(r["input_ids"]) < 128]
        size = os.path.getsize(path) / 2**20
        print(f"{name} {threads} thr: {size:5.0f} MiB  argmax=torch {agree}/{len(rows)}  correct {correct}/{len(rows)}"
              f"  max|prob diff| {dp:.3f}  p50 short {np.median(short):6.1f} ms  "
              f"len 486: {ms[-2]:6.1f} ms")
        result[f"{name}-{threads}"] = {"size_mib": size, "agree": agree, "correct": correct, "max_prob_diff": dp,
                                       "p50_short_ms": float(np.median(short)), "ms": ms}
json.dump(result, open(os.path.join(OUT, f"quantize-{VARIANT}.json"), "w"), indent=1)
