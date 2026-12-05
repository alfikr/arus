"""Checks for test-restore.sh: job A (killed) + job B (restored from A's checkpoint)."""
import json, re, sys
from collections import Counter


def load(path):
    rows, logs = [], []
    for line in open(path):
        line = line.strip()
        m = re.match(r"^(\d+> )?(\{.*\})$", line)
        if m:
            rows.append(json.loads(m.group(2)))
        elif line.startswith("["):
            logs.append(line)
    return rows, logs


def seq(r): return int(r["record_id"][4:])
def state(r): return r["signals"][0]["state"]
def rev(r): return r["provenance"].get("route", {}).get("revision", "-")
def hist(r): return r["provenance"].get("subject_state", {}).get("history")


a, a_logs = load(sys.argv[1])
b, b_logs = load(sys.argv[2])
print(f"checkpoint used: {sys.argv[3]}")

print("\n== job A log (killed with SIGKILL)")
for l in a_logs: print("  " + l)
print("\n== job B log (restored)")
for l in b_logs: print("  " + l)

sa, sb = {seq(r): r for r in a}, {seq(r): r for r in b}
allseq = set(sa) | set(sb)
n = max(allseq) + 1
print(f"\n== coverage: A={len(a)} records (seq {min(sa)}..{max(sa)}), B={len(b)} records (seq {min(sb)}..{max(sb)})")
print(f"  distinct seq={len(allseq)} of {n}, missing={n - len(allseq)}")
dup_a = len(a) - len(sa); dup_b = len(b) - len(sb)
print(f"  duplicates inside A={dup_a}, inside B={dup_b}")

overlap = sorted(set(sa) & set(sb))
same_id = sum(1 for s in overlap if sa[s]["evaluation_id"] == sb[s]["evaluation_id"])
same_out = sum(1 for s in overlap
               if state(sa[s]) == state(sb[s])
               and sa[s]["signals"][0].get("value") == sb[s]["signals"][0].get("value"))
print(f"\n== replayed after restore (emitted by A after its last checkpoint, again by B): {len(overlap)}"
      + (f" (seq {overlap[0]}..{overlap[-1]})" if overlap else ""))
print(f"  same evaluation_id: {same_id}/{len(overlap)}   same state+value: {same_out}/{len(overlap)}")
if overlap and same_out < len(overlap):
    for s in overlap:
        if state(sa[s]) != state(sb[s]) or sa[s]["signals"][0].get("value") != sb[s]["signals"][0].get("value"):
            print(f"  differs seq={s}: A rev={rev(sa[s])} {state(sa[s])} {sa[s]['signals'][0].get('value')} | "
                  f"B rev={rev(sb[s])} {state(sb[s])} {sb[s]['signals'][0].get('value')}")
            break

print("\n== keyed state survived? (cold = feature state empty for that account)")
normal_b = [r for r in b if r["subject"]["value"] < 900_000 and state(r) != "NOT_EVALUATED"]
fresh_b = [r for r in b if r["subject"]["value"] >= 900_000 and state(r) != "NOT_EVALUATED"]
print(f"  B, 100 regular accounts (all seen before the checkpoint): cold={sum(hist(r)=='cold' for r in normal_b)} of {len(normal_b)}")
print(f"  B, fresh fraud accounts (first txn is legitimately cold):  cold={sum(hist(r)=='cold' for r in fresh_b)} of {len(fresh_b)}")

print("\n== records per route revision")
for name, rows in (("A", a), ("B", b)):
    c = Counter(rev(r) for r in rows)
    ne = sum(state(r) == "NOT_EVALUATED" for r in rows)
    print(f"  {name}: " + ", ".join(f"rev {k}: {v}" for k, v in sorted(c.items(), key=lambda kv: str(kv[0])))
          + f"   NOT_EVALUATED={ne}")
first_b = min(b, key=seq)
print(f"  first record of B: seq {seq(first_b)}, rev {rev(first_b)}, {state(first_b)}")

print("\n== detection over the whole stream (A + B, B wins on overlap)")
merged = {**sa, **sb}.values()
scored = [r for r in merged if state(r) != "NOT_EVALUATED"]
neg = [r for r in scored if not r["_truth"]["injected"]]
pos = [r for r in scored if r["_truth"]["injected"] and not (r["_truth"]["injected"] == "small_then_large" and hist(r) == "cold")]
act = lambda r: state(r) == "ACTIVE"
print(f"  FPR={sum(map(act, neg))/len(neg):.3f} (n={len(neg)})   recall on detectable steps={sum(map(act, pos))/len(pos):.2f} (n={len(pos)})")
