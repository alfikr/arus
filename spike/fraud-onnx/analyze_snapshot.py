"""Checks for test-snapshot.sh. Usage: analyze_snapshot.py SNAP LOG..."""
import json, re, sys
from collections import Counter, defaultdict

SNAP = int(sys.argv[1])


def load(path):
    rows = []
    for line in open(path):
        m = re.match(r"^(\d+> )?(\{.*\})$", line.strip())
        if m:
            rows.append(json.loads(m.group(2)))
    return rows


def seq(r): return int(r["record_id"][4:])
def state(r): return r["signals"][0]["state"]
def src(r): return r["provenance"].get("source", {})
def sstate(r): return r["provenance"].get("subject_state", {})
def act(r): return state(r) == "ACTIVE"


def fpr(rs):
    neg = [r for r in rs if not r["_truth"]["injected"] and state(r) != "NOT_EVALUATED"]
    return f"{sum(map(act, neg)) / len(neg):.3f} (n={len(neg)})" if neg else "-"


for path in sys.argv[2:]:
    rows = load(path)
    name = path.rsplit("/", 1)[-1][:-4]
    print(f"\n==== {name}: {len(rows)} records, distinct seq={len({seq(r) for r in rows})}, "
          f"dup={len(rows) - len({seq(r) for r in rows})}")
    # Processing order: an account lives on one subtask, whose lines are printed in the order it
    # processed them, so file order per account = processing order (≠ arrival when records are held).
    by_acct = defaultdict(list)
    for r in rows:
        by_acct[r["subject"]["value"]].append(r)
    rows.sort(key=lambda r: src(r)["arrival"])

    # partial history: an older transaction of the same account is processed AFTER this one
    partial = set()
    for rs in by_acct.values():
        later_min = float("inf")
        for r in reversed(rs):
            if later_min < seq(r):
                partial.add(seq(r))
            later_min = min(later_min, seq(r))

    live = [r for r in rows if seq(r) >= SNAP]
    snap = [r for r in rows if seq(r) < SNAP]
    last_r = max((src(r)["arrival"] for r in rows if src(r)["op"] == "r"), default=0)
    ops = Counter(src(r)["op"] for r in live)
    live_in_snap = [r for r in live if src(r)["op"] == "r"]
    print(f"  D (inserted during snapshot, n={len(live)}): op=r (read by a later chunk)={ops['r']}, "
          f"op=c (from the WAL)={ops['c']}")
    if ops["c"]:
        first_c = min(src(r)["arrival"] for r in live if src(r)["op"] == "c")
        print(f"    first op=c at arrival {first_c}; last snapshot row at arrival {last_r} "
              f"-> {'all WAL rows after the snapshot' if first_c > last_r else 'interleaved with the snapshot'}")
    if live_in_snap:
        ahead = sum(1 for r in live_in_snap if seq(r) in partial)
        print(f"    D rows read by the snapshot that overtook older rows of their account: {ahead}/{len(live_in_snap)}")

    print(f"  {'':<26}{'n':>6} {'partial hist':>13} {'out_of_order':>13} {'cold':>6} {'scored':>7}  FPR")
    for label, rs in (("snapshot rows (seq<%d)" % SNAP, snap), ("D rows", live)):
        sc = [r for r in rs if state(r) != "NOT_EVALUATED"]
        print(f"  {label:<26}{len(rs):>6} {sum(seq(r) in partial for r in rs):>13} "
              f"{sum(bool(sstate(r).get('out_of_order')) for r in rs):>13} "
              f"{sum(sstate(r).get('history') == 'cold' for r in rs):>6} {len(sc):>7}  {fpr(rs)}")
    # FPR split by ordering, over everything scored
    scored = [r for r in rows if state(r) != "NOT_EVALUATED"]
    ooo = [r for r in scored if sstate(r).get("out_of_order")]
    ino = [r for r in scored if not sstate(r).get("out_of_order")]
    print(f"  FPR scored in order: {fpr(ino)}   scored out of order: {fpr(ooo)}")
    # D detection: injected rows among D
    pos = [r for r in live if r["_truth"]["injected"] and state(r) != "NOT_EVALUATED"
           and not (r["_truth"]["injected"] == "small_then_large" and sstate(r).get("history") == "cold")]
    if pos:
        print(f"  D recall on detectable steps: {sum(map(act, pos)) / len(pos):.2f} (n={len(pos)})")
    held = sorted(src(r)["held_ms"] for r in live if "held_ms" in src(r))
    if held:
        q = lambda f: held[min(len(held) - 1, int(f * len(held)))]
        print(f"  D held before scoring (ms): p50={q(0.5)} p95={q(0.95)} max={held[-1]}  "
              f"(n={len(held)}; held until snapshot end + WAL catch-up)")
