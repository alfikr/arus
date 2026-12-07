"""Export Laya's DecisionModel to ONNX, then compare ONNX Runtime against PyTorch on the samples.

Writes out/laya.onnx, out/inputs.json (the encoded rows, so Java runs on exactly the same tensors)
and out/parity.json.
"""
import json
import os
import time

from spike_setup import CHECKPOINT, LONG_SAMPLES, OUT, QUESTIONS, SAMPLES, state

SAMPLES = SAMPLES + LONG_SAMPLES

import numpy as np
import torch
import laya
from laya.common import collate_items

torch.set_num_threads(int(os.environ.get("THREADS", "4")))
agent = laya.load(CHECKPOINT, device="cpu", backend="eager")
model = agent.model.eval()
ids = list(QUESTIONS)
internal = {q: agent._to_internal(QUESTIONS[q]) for q in ids}


def encode(text):
    return agent._encode_state(state(text), ids, internal)


def tensors(items):
    b = collate_items(items, agent.tok.pad_token_id)
    return (b["input_ids"], b["attention_mask"], b["marker_pos"], b["marker_mask"], b["qtype"])


class Wrapped(torch.nn.Module):
    def __init__(self, m):
        super().__init__()
        self.m = m

    def forward(self, input_ids, attention_mask, marker_pos, marker_mask, qtype):
        return self.m(input_ids, attention_mask, marker_pos, marker_mask, qtype)


encoded = [encode(t) for t, _ in SAMPLES]
# Dummy of two rows with different lengths, so batch and sequence axes are traced as dynamic.
dummy = tensors([encoded[0], encoded[2]])
names_in = ["input_ids", "attention_mask", "marker_pos", "marker_mask", "qtype"]
names_out = ["logits", "act_logits"]
dyn = {"input_ids": {0: "batch", 1: "seq"}, "attention_mask": {0: "batch", 1: "seq"},
       "marker_pos": {0: "batch", 1: "options"}, "marker_mask": {0: "batch", 1: "options"},
       "qtype": {0: "batch"}, "logits": {0: "batch", 1: "options"}, "act_logits": {0: "batch"}}
path = os.path.join(OUT, "laya.onnx")
exporter = os.environ.get("EXPORTER", "legacy")
t0 = time.perf_counter()
# eval + no_grad sends nn.TransformerEncoderLayer down its fused fast path
# (aten::_transformer_encoder_layer_fwd), which has no ONNX symbolic; export the plain maths.
torch.backends.mha.set_fastpath_enabled(False)
with torch.no_grad():
    if exporter == "legacy":
        torch.onnx.export(Wrapped(model), dummy, path, input_names=names_in, output_names=names_out,
                          dynamic_axes=dyn, opset_version=17, dynamo=False)
    else:
        torch.onnx.export(Wrapped(model), dummy, path, input_names=names_in, output_names=names_out,
                          dynamic_axes=dyn, dynamo=True, external_data=False)
size = sum(os.path.getsize(os.path.join(OUT, f)) for f in os.listdir(OUT) if f.startswith("laya.onnx"))
print(f"exported ({exporter}) in {time.perf_counter() - t0:.1f}s: {path}  {size / 2**20:.0f} MiB")

import onnxruntime as ort

so = ort.SessionOptions()
so.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
so.intra_op_num_threads = int(os.environ.get("THREADS", "4"))
sess = ort.InferenceSession(path, sess_options=so, providers=["CPUExecutionProvider"])


def softmax(z):
    e = np.exp(z - z.max())
    return e / e.sum()


rows, dumps, max_logit, max_prob, agree = [], [], 0.0, 0.0, 0
# single rows, plus one padded batch of all samples (padding is where exports usually break)
batch = tensors(encoded)
with torch.no_grad():
    tb = [x.numpy() for x in model(*batch)]
ob = sess.run(names_out, {n: (t.numpy().astype(bool) if n == "marker_mask" else t.numpy())
                          for n, t in zip(names_in, batch)})
batch_logit_diff = float(np.abs(tb[0] - ob[0]).max())
for i, ((text, label), items) in enumerate(zip(SAMPLES, encoded)):
    t = tensors([items])
    with torch.no_grad():
        tl, ta = (x.numpy() for x in model(*t))
    feed = {n: (x.numpy().astype(bool) if n == "marker_mask" else x.numpy()) for n, x in zip(names_in, t)}
    ol, oa = sess.run(names_out, feed)
    k = len(items[0]["markers"])
    pt, po = softmax(tl[0, :k]), softmax(ol[0, :k])
    dl, dp = float(np.abs(tl[0, :k] - ol[0, :k]).max()), float(np.abs(pt - po).max())
    max_logit, max_prob = max(max_logit, dl), max(max_prob, dp)
    agree += int(pt.argmax() == po.argmax())
    print(f"  row {i:2d} len {len(items[0]['ids']):4d}: |logit diff| {dl:.2e}")
    rows.append({"text": text, "len": len(items[0]["ids"]), "max_abs_logit_diff": dl, "max_abs_prob_diff": dp,
                 "argmax_torch": int(pt.argmax()), "argmax_onnx": int(po.argmax()),
                 "act_diff": float(np.abs(ta - oa).max())})
    dumps.append({"text": text, "label": label, "input_ids": items[0]["ids"], "markers": items[0]["markers"],
                  "qtype": items[0]["qtype"], "torch_logits": tl[0, :k].tolist(), "torch_act": ta[0].tolist()})

print(f"single rows: argmax agree {agree}/{len(SAMPLES)}, max |logit diff| {max_logit:.2e}, "
      f"max |prob diff| {max_prob:.2e}")
print(f"padded batch of {len(SAMPLES)}: max |logit diff| {batch_logit_diff:.2e}")
json.dump({"exporter": exporter, "size_mib": size / 2**20, "rows": rows, "batch_logit_diff": batch_logit_diff,
           "labels": list(QUESTIONS["context"]["criteria"])},
          open(os.path.join(OUT, f"parity-{exporter}.json"), "w"), indent=1, ensure_ascii=False)
json.dump(dumps, open(os.path.join(OUT, "inputs.json"), "w"), ensure_ascii=False)
