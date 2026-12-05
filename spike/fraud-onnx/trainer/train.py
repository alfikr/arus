"""Arus spike trainer: synthetic transactions -> IsolationForest -> ONNX release.

Mirrors the ML lifecycle of the Arus spec in miniature:
  dataset version (synthetic, seeded) -> training -> assessment -> release
  (ONNX artifact with preprocessing + calibration in one graph, I/O contract,
  recommended thresholds, feature baseline, equivalence test, lineage).

The feature logic and injected fraud patterns must stay in sync with
runtime/src/main/java/arus/spike/TransactionGenerator.java and OnnxScorer.java.
"""
import argparse
import hashlib
import json
import math
from pathlib import Path

import numpy as np
import onnx
import onnxruntime as ort
from onnx import TensorProto, helper, numpy_helper
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import FloatTensorType
from sklearn.ensemble import IsolationForest
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

FEATURES = ["amount", "prev_amount", "secs_since_prev", "amount_ratio"]
CALIB_K = 20.0          # anomaly_score = sigmoid(-K * decision_function)
SECS_CAP = 86_400.0
STEP_SECS = 12          # simulated event time between consecutive transactions
N_ACCOUNTS = 100


def features(amount, last, cold_secs):
    """Same convention as OnnxScorer.prepare().

    Cold state (first txn of an account) has no history: prev_amount is imputed as the
    current amount and secs_since_prev as cold_secs, the median gap of warm training rows.
    The rule ships in the release manifest (input.cold_start) so training and serving
    impute identically. Imputing a cap (86400) instead put every cold record in a region
    the model never saw, and 45% of them were flagged.
    """
    if last is None:
        prev, secs = amount, cold_secs
    else:
        prev, secs = last[0], min(SECS_CAP, max(0.0, last[1]))
    return [amount, prev, secs, amount / (prev + 1.0)]


def simulate(n, seed, inject, cold_secs):
    """Return (X, y, cold). inject=True mirrors the Java generator's fraud patterns."""
    rng = np.random.default_rng(seed)
    last = {}
    rows, labels, cold = [], [], []
    for idx in range(n):
        ts = idx * STEP_SECS
        kind = None
        if inject and idx % 97 == 0:
            acct, amount, kind = 900_000 + idx // 97, 0.5 + rng.random() * 0.4, "small_then_large"
        elif inject and idx % 97 == 1:
            acct, amount, kind = 900_000 + (idx - 1) // 97, 600 + rng.random() * 900, "small_then_large"
        elif inject and idx % 131 == 0:
            acct, amount, kind = int(rng.integers(N_ACCOUNTS)), 3000 + rng.random() * 4000, "outlier"
        else:
            acct, amount = int(rng.integers(N_ACCOUNTS)), math.exp(3.5 + 0.8 * rng.standard_normal())
        prev = last.get(acct)
        rows.append(features(amount, None if prev is None else (prev[0], ts - prev[1]), cold_secs))
        labels.append(0 if kind is None else 1)
        cold.append(prev is None)
        last[acct] = (amount, ts)
    return np.asarray(rows, dtype=np.float32), np.asarray(labels), np.asarray(cold)


def calibrate(decision):
    return 1.0 / (1.0 + np.exp(CALIB_K * decision))


def to_release_onnx(pipe):
    onx = convert_sklearn(
        pipe,
        initial_types=[("input", FloatTensorType([None, len(FEATURES)]))],
        target_opset={"": 17, "ai.onnx.ml": 3},
    )
    g = onx.graph
    g.initializer.append(numpy_helper.from_array(np.array([-CALIB_K], dtype=np.float32), name="calib_k"))
    g.node.append(helper.make_node("Mul", ["scores", "calib_k"], ["calib_logit"], name="calib_mul"))
    g.node.append(helper.make_node("Sigmoid", ["calib_logit"], ["anomaly_score"], name="calib_sigmoid"))
    g.output.append(helper.make_tensor_value_info("anomaly_score", TensorProto.FLOAT, [None, 1]))
    onnx.checker.check_model(onx)
    return onx


def build(release_id, seed, n_train, n_estimators, max_samples, out_dir):
    dataset_version = f"synthetic-txn-s{seed}-n{n_train}"
    # Cold-start imputation value = median gap of warm rows (a first pass with a placeholder).
    X_probe, _, cold_probe = simulate(n_train, seed, inject=False, cold_secs=0.0)
    cold_secs = round(float(np.median(X_probe[~cold_probe, 2])), 1)
    X_train, _, _ = simulate(n_train, seed, inject=False, cold_secs=cold_secs)
    pipe = Pipeline([
        ("scale", StandardScaler()),
        ("iforest", IsolationForest(n_estimators=n_estimators, max_samples=max_samples, random_state=seed)),
    ])
    pipe.fit(X_train)

    # Assessment: thresholds from held-out normal data, metrics on data with injected fraud.
    X_val, _, _ = simulate(20_000, seed + 100, inject=False, cold_secs=cold_secs)
    val_scores = calibrate(pipe.decision_function(X_val))
    th = {"uncertain": round(float(np.quantile(val_scores, 0.97)), 4),
          "active": round(float(np.quantile(val_scores, 0.995)), 4)}
    X_test, y_test, cold_test = simulate(20_000, seed + 200, inject=True, cold_secs=cold_secs)
    test_scores = calibrate(pipe.decision_function(X_test))
    active = test_scores >= th["active"]
    assessment = {
        "id": f"asm-{release_id}",
        "auc": round(float(roc_auc_score(y_test, test_scores)), 4),
        "recall_at_active": round(float(active[y_test == 1].mean()), 4),
        "fpr_at_active": round(float(active[y_test == 0].mean()), 4),
        "fpr_at_active_cold": round(float(active[(y_test == 0) & cold_test].mean()), 4),
        "test_rows": int(len(y_test)), "test_positives": int(y_test.sum()),
    }

    # Export + equivalence test (sklearn vs ONNX Runtime).
    onx = to_release_onnx(pipe)
    blob = onx.SerializeToString()
    sess = ort.InferenceSession(blob, providers=["CPUExecutionProvider"])
    onnx_scores = sess.run(["anomaly_score"], {"input": X_test[:2000]})[0].ravel()
    diff = float(np.max(np.abs(onnx_scores - test_scores[:2000])))
    tol = 1e-3
    if diff > tol:
        raise SystemExit(f"{release_id}: equivalence test failed, max diff {diff}")

    artifact = f"{release_id}.onnx"
    (out_dir / artifact).write_bytes(blob)
    manifest = {
        "release_id": release_id,
        "artifact": artifact,
        "sha256": hashlib.sha256(blob).hexdigest(),
        "opset": {"": 17, "ai.onnx.ml": 3},
        "input": {"tensor": "input", "dtype": "float32", "features": FEATURES,
                  "cold_start": {"prev_amount": {"from": "amount"},
                                 "secs_since_prev": {"value": cold_secs}}},
        "output": {"tensor": "anomaly_score", "signal": "ANOMALY", "value_kind": "probability"},
        "thresholds": {"ANOMALY": th},
        "baseline": {f: {"median": round(float(np.median(X_train[:, i])), 4),
                         "p95": round(float(np.quantile(X_train[:, i], 0.95)), 4)}
                     for i, f in enumerate(FEATURES)},
        "lineage": {"dataset_version": dataset_version, "assessment": assessment["id"],
                    "params": {"n_estimators": n_estimators, "max_samples": max_samples, "seed": seed}},
        "assessment": assessment,
        "equivalence": {"rows": 2000, "max_abs_diff": diff, "tolerance": tol, "passed": True},
    }
    (out_dir / f"{release_id}.json").write_text(json.dumps(manifest, indent=2))
    print(f"{release_id}: dataset={dataset_version} thresholds={th} "
          f"auc={assessment['auc']} recall@active={assessment['recall_at_active']} "
          f"fpr@active={assessment['fpr_at_active']} fpr_cold={assessment['fpr_at_active_cold']} "
          f"cold_secs={cold_secs} equiv_diff={diff:.2e}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="../releases")
    out = Path(ap.parse_args().out)
    out.mkdir(parents=True, exist_ok=True)
    build("fraud-iforest-v1", seed=1, n_train=20_000, n_estimators=100, max_samples=256, out_dir=out)
    build("fraud-iforest-v2", seed=2, n_train=50_000, n_estimators=300, max_samples=512, out_dir=out)


if __name__ == "__main__":
    main()
