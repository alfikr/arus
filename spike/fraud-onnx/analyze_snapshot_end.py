"""Checks for test-snapshot-end.sh. Usage: analyze_snapshot_end.py OUT SNAP TOTAL VARIANT..."""
import json, os, re, subprocess, sys
from collections import Counter

OUT, SNAP, TOTAL = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])


def load(path):
    rows, logs = [], []
    if not os.path.exists(path):
        return rows, logs
    for line in open(path):
        line = line.strip()
        m = re.match(r"^(\d+> )?(\{.*\})$", line)
        if m:
            rows.append(json.loads(m.group(2)))
        elif line.startswith("["):
            logs.append(line)
    return rows, logs


def seq(r): return int(r["record_id"][4:])
def status(r): return r["status"] if "status" in r else r["signals"][0]["state"]


for v in sys.argv[4:]:
    if v.startswith("idle"):
        rows, logs = load(f"{OUT}/{v}.log")
        start = int(open(f"{OUT}/{v}.start").read())
        print(f"\n==== {v}: {len(rows)} of {SNAP} snapshot rows released "
              f"(distinct seq={len({seq(r) for r in rows})})")
        kinds = Counter(r["signals"][0]["state"] for r in rows)
        if rows: print(f"  signal states: {dict(kinds)}  (all rows predate the cutoff -> state only)")
        marker = [l for l in logs if l.startswith("[cdc] snapshot_end")]
        if marker:
            m = re.search(r" at (\d{13}) ", marker[0])
            print(f"  marker: {marker[0]}")
            if m: print(f"  marker {int(m.group(1)) - start} ms after job start")
        else:
            print("  marker: never sent -> held rows never released")
        err = f"{OUT}/{v}.err"
        npe = sum("primaryKeyColumns()" in l for l in open(err)) // 4 if os.path.exists(err) else 0
        restarts = sum(l.startswith("[route]") and "restored" in l for l in logs) // 2
        print(f"  job restarts from checkpoint: {restarts}  (NPE in chunk backfill: {'yes' if npe else 'no'})")
    elif v.startswith("restore"):
        a, a_logs = load(f"{OUT}/{v}-a.log")
        b, b_logs = load(f"{OUT}/{v}-b.log")
        want = TOTAL if v == "restore" else SNAP
        print(f"\n==== {v} (checkpoint {open(f'{OUT}/{v}.chk').read().strip()})")
        print(f"  job A (killed mid-snapshot): {len(a)} records out "
              f"(eventtime holds everything until the marker)")
        for l in a_logs:
            if l.startswith("[cdc] snapshot rows=") and l.endswith("=3000"): print(f"  A: {l}")
        sb = [seq(r) for r in b]
        missing = sorted(set(range(want)) - set(sb))
        print(f"  job B: {len(b)} records, distinct seq={len(set(sb))}, dup={len(sb) - len(set(sb))}, "
              f"missing={len(missing)}" + (f" e.g. {missing[:5]}" if missing else ""))
        for l in b_logs:
            if l.startswith("[cdc] snapshot_end") or l.startswith("[job]"): print(f"  B: {l}")
        reread = re.search(r"snapshot rows=(\d+)", next((l for l in b_logs if l.startswith("[cdc] snapshot_end")), ""))
        if reread:
            print(f"  B re-read {reread.group(1)} snapshot rows after restore "
                  f"(A had read 3000+ of {SNAP}; the rest came from held keyed state in the checkpoint)")
        print("  per-account order in B (same checks as test-snapshot.sh):")
        sys.stdout.flush()
        subprocess.run([sys.executable, os.path.join(os.path.dirname(__file__), "analyze_snapshot.py"),
                        str(SNAP), f"{OUT}/{v}-b.log"], check=False)
