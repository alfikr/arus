"""Accuracy and latency of shorter question heads, through laya's own ONNXAgent on the exported graph."""
import json, os, time
from spike_setup import CHECKPOINT, LONG_SAMPLES, OUT, QUESTIONS, SAMPLES, state
import numpy as np
from laya.onnx_agent import ONNXAgent

crit = QUESTIONS["context"]["criteria"]
variants = {
    "full (instructions + descriptions)": QUESTIONS,
    "labels only": {"context": {"type": "choice", "instructions": QUESTIONS["context"]["instructions"],
                                "criteria": list(crit)}},
    "short descriptions": {"context": {"type": "choice", "instructions": "Which team handles `text`?",
                                       "criteria": {"card_fraud": "card fraud", "transfer_fraud": "transfer scam",
                                                    "billing": "fee or bill", "account_change": "account change",
                                                    "other": "other"}}},
}
agent = ONNXAgent(CHECKPOINT, onnx_path=os.path.join(OUT, "laya.onnx"))
agent.session.disable_fallback()
res = {}
for name, qs in variants.items():
    agent.predict_batch([state(SAMPLES[0][0])], qs)
    correct, ms, toks = 0, [], []
    for text, label in SAMPLES:
        t0 = time.perf_counter()
        r = agent.predict_batch([state(text)], qs)[0]
        ms.append((time.perf_counter() - t0) * 1000)
        toks.append(r["usage"]["input_tokens"])
        correct += r["answers"]["context"]["choice"] == label
    print(f"{name:38s} tokens {int(np.median(toks)):4d}  correct {correct:2d}/{len(SAMPLES)}  p50 {np.median(ms):6.1f} ms")
    res[name] = {"tokens_p50": float(np.median(toks)), "correct": correct, "p50_ms": float(np.median(ms))}
json.dump(res, open(os.path.join(OUT, "head_variants.json"), "w"), indent=1)
