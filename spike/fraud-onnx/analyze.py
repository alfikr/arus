"""Summarise spike output: per route revision / release, detection quality, shadow, latency."""
import json, re, sys
from collections import Counter, defaultdict

routes, rows = [], []
for line in open(sys.argv[1]):
    line = line.strip()
    if "[route]" in line or "[release]" in line:
        routes.append(line[line.index("["):]); continue
    m = re.match(r"^(\d+> )?(\{.*\})$", line)
    if m: rows.append(json.loads(m.group(2)))

print("\n== route / release log (each parallel subtask warms and swaps independently)")
for r in routes: print("  " + r)

seqs = sorted(int(r["record_id"][4:]) for r in rows)
print(f"\n== records: {len(rows)} (seq {seqs[0]}..{seqs[-1]}, missing={len(set(range(seqs[0], seqs[-1]+1)) - set(seqs))}, dup={len(seqs)-len(set(seqs))})")

groups = defaultdict(list)
for r in rows:
    p = r["provenance"]
    key = (p.get("route", {}).get("revision", "-"), p.get("release", {}).get("id", "(none)"))
    groups[key].append(r)

print("\n== per route revision / release")
print(f"  {'rev':>3} {'release':<18} {'n':>5}  {'ACTIVE':>6} {'UNCERT':>6} {'INACT':>6} {'N/E':>4}  {'recall':>6} {'fpr':>6}  {'shadow':>6}  {'p50ms':>6}")
for (rev, rel), rs in sorted(groups.items(), key=lambda kv: (str(kv[0][0]), kv[0][1])):
    st = Counter(r["signals"][0]["state"] for r in rs)
    pos = [r for r in rs if r["_truth"]["injected"]]
    neg = [r for r in rs if not r["_truth"]["injected"]]
    act = lambda r: r["signals"][0]["state"] == "ACTIVE"
    recall = f"{sum(map(act,pos))/len(pos):.2f}" if pos else "-"
    fpr = f"{sum(map(act,neg))/len(neg):.3f}" if neg else "-"
    shadow = sum(1 for r in rs if r["provenance"].get("shadow"))
    lat = sorted(r["provenance"].get("timings_ms", {}).get("infer", 0) for r in rs)
    p50 = f"{lat[len(lat)//2]:.3f}" if lat and lat[-1] else "-"
    print(f"  {rev:>3} {rel:<18} {len(rs):>5}  {st['ACTIVE']:>6} {st['UNCERTAIN']:>6} {st['INACTIVE']:>6} {st['NOT_EVALUATED']:>4}  {recall:>6} {fpr:>6}  {shadow:>6}  {p50:>6}")

def is_act(r): return r["signals"][0]["state"] == "ACTIVE"
def hist(r): return r["provenance"].get("subject_state", {}).get("history",
                   "cold" if r["provenance"]["features"].get("secs_since_prev") == 86400.0 else "warm")
scored = [r for r in rows if r["signals"][0]["state"] != "NOT_EVALUATED"]
print("\n== false positives by subject state (all scored records)")
for h in ("cold", "warm"):
    neg = [r for r in scored if not r["_truth"]["injected"] and hist(r) == h]
    if neg: print(f"  {h:<5} n={len(neg):>5}  FP={sum(map(is_act, neg)):>3}  FPR={sum(map(is_act, neg))/len(neg):.3f}")
print("\n== recall by pattern step (all scored records)")
steps = {"outlier": lambda r: r["_truth"]["injected"] == "outlier",
         "small (1st txn, fresh acct)": lambda r: r["_truth"]["injected"] == "small_then_large" and hist(r) == "cold",
         "large (2nd txn)": lambda r: r["_truth"]["injected"] == "small_then_large" and hist(r) == "warm"}
for name, pred in steps.items():
    pos = [r for r in scored if pred(r)]
    if pos: print(f"  {name:<28} n={len(pos):>3}  detected={sum(map(is_act, pos)):>3}  recall={sum(map(is_act, pos))/len(pos):.2f}")
ooo = sum(1 for r in rows if r["provenance"].get("subject_state", {}).get("out_of_order"))
print(f"\n== out-of-order records: {ooo}")

sample = next((r for r in rows if r["signals"][0]["state"] == "ACTIVE"
               and r["provenance"].get("route", {}).get("revision") == 2), None)
if sample:
    print("\n== sample ACTIVE signal (rev 2, with shadow)")
    print(json.dumps(sample, indent=2))
