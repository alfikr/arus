"""Run the PyTorch Agent on the samples: accuracy, latency, and the encoded sequences for later steps."""
import json
import os
import time

from spike_setup import CHECKPOINT, OUT, QUESTIONS, SAMPLES, state

import torch
import laya

torch.set_num_threads(int(os.environ.get("THREADS", "4")))
agent = laya.load(CHECKPOINT, device="cpu", backend="eager")
print("checkpoint:", CHECKPOINT)
print("max_len / head_max_len:", agent.cfg.get("max_len"), agent.cfg.get("head_max_len"))

agent.predict_batch([state(SAMPLES[0][0])], QUESTIONS)  # warm-up
rows, correct = [], 0
for text, label in SAMPLES:
    t0 = time.perf_counter()
    r = agent.predict_batch([state(text)], QUESTIONS)[0]
    ms = (time.perf_counter() - t0) * 1000
    a = r["answers"]["context"]
    correct += a["choice"] == label
    rows.append({"text": text, "label": label, "choice": a["choice"], "probabilities": a["probabilities"],
                 "act": a["action"]["act_probability"], "tokens": r["usage"]["input_tokens"], "ms": ms})
    print(f"{ms:7.1f} ms {r['usage']['input_tokens']:4d} tok  {label:15s} -> {a['choice']:15s} "
          f"p={a['probabilities'][a['choice']]:.3f}  {text[:60]}")
print(f"accuracy {correct}/{len(SAMPLES)}")
json.dump(rows, open(os.path.join(OUT, "torch_baseline.json"), "w"), indent=1, ensure_ascii=False)
