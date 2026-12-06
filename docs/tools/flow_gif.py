"""Renders docs/arus-flow.gif: Arus control plane + data plane, records moving through one job.

    python3 docs/tools/flow_gif.py [out.gif]

Drawn at 2x and downscaled for antialiasing. The loop is seamless: records and the two route
changes repeat every N frames.
"""
import math
import sys
from PIL import Image, ImageDraw, ImageFont

W, H, S = 1280, 660, 2
N, FRAME_MS, SPAWN_EVERY, SPEED = 96, 70, 8, 14.5
FONT = "/usr/share/fonts/truetype/noto/NotoSans-%s.ttf"
ARROW_FONT = "/usr/share/fonts/truetype/noto/NotoSansMath-Regular.ttf"   # Noto Sans has no U+2192
F = {k: ImageFont.truetype(FONT % w, sz * S) for k, (w, sz) in {
    "title": ("Bold", 22), "sub": ("Regular", 13), "node": ("SemiBold", 13), "nsub": ("Regular", 10.5),
    "panel": ("Bold", 11.5), "note": ("Regular", 12), "legend": ("Regular", 12.5)}.items()}

BG, PANEL_CP, PANEL_DP = "#f8fafc", "#eef2ff", "#f1f5f9"
INK, MUTED, LINE, BOX = "#0f172a", "#64748b", "#94a3b8", "#ffffff"
BLUE, PURPLE, ACCENT = "#3b82f6", "#7c3aed", "#0ea5e9"
SIG = {"INACTIVE": "#10b981", "UNCERTAIN": "#f59e0b", "ACTIVE": "#ef4444"}

Y, YA, YB = 420, 340, 500
NODES = {  # name: (cx, cy, w, title, subtitle)
    "src": (95, Y, 120, "source cdc", "Postgres WAL"),
    "protect": (250, Y, 120, "protect", "enkripsi · derive"),
    "validate": (405, Y, 120, "validate · dedup", "INVALID · DUPLICATE"),
    "dispatch": (565, Y, 120, "context_dispatch", "key → context"),
    "inferA": (760, YA, 150, "onnx_infer", "FRAUD · fraud-v1"),
    "inferB": (760, YB, 150, "onnx_infer", "CREDIT_RISK · credit-v3"),
    "merge": (945, Y, 120, "signal_merge", "summary"),
    "kafka": (1150, 330, 150, "Kafka", "topik signal"),
    "store": (1150, 420, 150, "signal_store", "riwayat · review"),
    "jdbc": (1150, 510, 150, "jdbc", "decrypt di sink"),
    "dataset": (150, 140, 170, "Dataset", "versi · lineage"),
    "train": (395, 140, 170, "Training · Assessment", "per ML context"),
    "registry": (640, 140, 170, "Model Registry", "release ONNX + manifest"),
    "route": (885, 140, 170, "Route", "fraud-route · rev 1"),
}
BH = 62
DATA_NODES = ["src", "protect", "validate", "dispatch", "inferA", "inferB", "merge", "kafka", "store", "jdbc"]
SINKS = [("kafka", 330), ("store", 420), ("jdbc", 510)]


def rect(name):
    cx, cy, w, *_ = NODES[name]
    return cx - w / 2, cy - BH / 2, cx + w / 2, cy + BH / 2


def inside(name, p):
    x0, y0, x1, y1 = rect(name)
    return x0 <= p[0] <= x1 and y0 <= p[1] <= y1


def lane_path(lane_y, sink_y):
    return [(95, Y), (310, Y), (565, Y), (655, Y), (655, lane_y), (760, lane_y), (835, lane_y),
            (860, lane_y), (860, Y), (945, Y), (1040, Y), (1040, sink_y), (1150, sink_y)]


def cum(path):
    d = [0.0]
    for a, b in zip(path, path[1:]):
        d.append(d[-1] + math.dist(a, b))
    return d


def at(path, d, dist):
    for i in range(1, len(path)):
        if dist <= d[i]:
            a, b = path[i - 1], path[i]
            t = (dist - d[i - 1]) / max(1e-9, d[i] - d[i - 1])
            return a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t
    return path[-1]


# records: context lane, signal, sink
RECORDS = []
SIGNALS = ["INACTIVE", "INACTIVE", "ACTIVE", "INACTIVE", "UNCERTAIN", "INACTIVE"]
for i in range(N // SPAWN_EVERY):
    lane = YB if i % 3 == 2 else YA
    path = lane_path(lane, SINKS[i % 3][1])
    RECORDS.append({"spawn": i * SPAWN_EVERY, "path": path, "d": cum(path),
                    "protect_at": cum(path)[1], "infer_at": cum(path)[6], "signal": SIGNALS[i % len(SIGNALS)]})

ROUTE_EVENTS = [(18, "fraud-v2", 2), (66, "fraud-v1", 3)]   # pulse start frame, new target, revision
PULSE_LEN = 14
ROUTE_PATH = [(885, 171), (885, 255), (760, 255), (760, YA - BH / 2)]


def route_state(f):
    """Current target/revision and the pulse progress (None when no pulse is travelling)."""
    target, rev, pulse, flash = "fraud-v1", 1, None, 0
    for start, tgt, r in ROUTE_EVENTS:
        if f >= start + PULSE_LEN:
            target, rev = tgt, r
            if f < start + PULSE_LEN + 10:
                flash = 1
        elif f >= start:
            pulse = (f - start) / PULSE_LEN
            rev = r
    if f < ROUTE_EVENTS[0][0]:
        target, rev = "fraud-v1", 3   # continuing the loop: rev 3 rolled back to v1
    return target, rev, pulse, flash


_ARROWS = {}


def text(d, xy, string, font, fill, anchor="la"):
    """d.text with "→" drawn from a math font; anchor: (l|m|r)(a|m), baseline-aligned segments."""
    f = F[font]
    if "→" not in string:
        d.text(xy, string, font=f, fill=fill, anchor=anchor)
        return
    af = _ARROWS.setdefault(font, ImageFont.truetype(ARROW_FONT, round(f.size * 1.45)))
    parts = []
    for i, seg in enumerate(string.split("→")):
        if i:
            parts.append(("→", af))
        if seg:
            parts.append((seg, f))
    total = sum(d.textlength(t, font=ft) for t, ft in parts)
    x, y = xy
    x -= {"l": 0, "m": total / 2, "r": total}[anchor[0]]
    asc, desc = f.getmetrics()
    base = y + (asc if anchor[1] == "a" else (asc - desc) / 2 if anchor[1] == "m" else 0)
    for t, ft in parts:
        dy = f.size * 0.02 if ft is af else 0
        d.text((x, base + dy), t, font=ft, fill=fill, anchor="ls")
        x += d.textlength(t, font=ft)


def s(v):
    return tuple(x * S for x in v) if isinstance(v, tuple) else v * S


def wpx(v):   # line widths must be integers
    return max(1, round(v * S))


def arrow(d, pts, color=LINE, width=2, dashed=False, phase=0, head=True):
    if dashed:
        dash, gap, carry = 7, 6, -phase
        for a, b in zip(pts, pts[1:]):
            L = math.dist(a, b)
            ux, uy = (b[0] - a[0]) / L, (b[1] - a[1]) / L
            t = carry
            while t < L:
                t0, t1 = max(0, t), min(L, t + dash)
                if t1 > t0:
                    d.line([s((a[0] + ux * t0, a[1] + uy * t0)), s((a[0] + ux * t1, a[1] + uy * t1))],
                           fill=color, width=wpx(width))
                t += dash + gap
            carry = t - L
    else:
        d.line([s(p) for p in pts], fill=color, width=wpx(width), joint="curve")
    if head:
        (x0, y0), (x1, y1) = pts[-2], pts[-1]
        ang = math.atan2(y1 - y0, x1 - x0)
        tip = (x1, y1)
        l, w = 9, 4.5
        p1 = (x1 - l * math.cos(ang) + w * math.sin(ang), y1 - l * math.sin(ang) - w * math.cos(ang))
        p2 = (x1 - l * math.cos(ang) - w * math.sin(ang), y1 - l * math.sin(ang) + w * math.cos(ang))
        d.polygon([s(tip), s(p1), s(p2)], fill=color)


def node(d, name, active=False, flash=False, sub=None):
    cx, cy, w, title, subtitle = NODES[name]
    x0, y0, x1, y1 = rect(name)
    border = PURPLE if flash else (ACCENT if active else "#cbd5e1")
    fill = "#f5f3ff" if flash else ("#f0f9ff" if active else BOX)
    d.rounded_rectangle([s(x0), s(y0), s(x1), s(y1)], radius=s(10), fill=fill, outline=border,
                        width=wpx(2.5 if (active or flash) else 1.5))
    text(d, s((cx, cy - 9)), title, font="node", fill=INK, anchor="mm")
    text(d, s((cx, cy + 13)), sub or subtitle, font="nsub", fill=PURPLE if flash else MUTED, anchor="mm")


def dot(d, p, fill, ring=None, r=7):
    x, y = p
    if ring:
        d.ellipse([s(x - r - 3), s(y - r - 3), s(x + r + 3), s(y + r + 3)], fill=ring)
    d.ellipse([s(x - r), s(y - r), s(x + r), s(y + r)], fill=fill, outline="white", width=wpx(1.5))


def frame(f):
    img = Image.new("RGB", (W * S, H * S), BG)
    d = ImageDraw.Draw(img)
    text(d, s((40, 22)), "Arus", font="title", fill=INK)
    text(d, s((100, 30)), "stream ETL + ML lifecycle + Universal Signals: alur satu pipeline",
         font="sub", fill=MUTED)

    # panels
    d.rounded_rectangle([s(30), s(78), s(1250), s(205)], radius=s(14), fill=PANEL_CP)
    text(d, (s(46), s(86)), "CONTROL PLANE", font="panel", fill="#4f46e5")
    d.rounded_rectangle([s(30), s(222), s(1250), s(585)], radius=s(14), fill=PANEL_DP)
    text(d, (s(46), s(230)), "DATA PLANE · satu job Flink, UID operator = node_id", font="panel", fill="#475569")

    # feedback loop (dashed, moving)
    phase = (f * 1.3) % 13
    arrow(d, [(1225, 420), (1240, 420), (1240, 60), (150, 60), (150, 109)], color="#a5b4fc",
          dashed=True, phase=phase)
    text(d, s((700, 52)), "sink dataset + feedback review  →  dataset versi baru  →  training ulang",
         font="note", fill="#6366f1", anchor="mm")

    # control plane edges
    for a, b in (("dataset", "train"), ("train", "registry"), ("registry", "route")):
        arrow(d, [(rect(a)[2], 140), (rect(b)[0], 140)], color="#818cf8")
    text(d, s((1000, 128)), "revisi baru → broadcast state", font="note", fill="#4338ca")
    text(d, s((1000, 148)), "ganti release tanpa restart job", font="note", fill=MUTED)

    # route → inferA (dashed) + pulse
    target, rev, pulse, flash = route_state(f)
    arrow(d, ROUTE_PATH, color="#c4b5fd", dashed=True, phase=0)

    # data plane edges
    chain = ["src", "protect", "validate", "dispatch"]
    for a, b in zip(chain, chain[1:]):
        arrow(d, [(rect(a)[2], Y), (rect(b)[0], Y)])
    for ly in (YA, YB):
        arrow(d, [(rect("dispatch")[2], Y), (655, Y), (655, ly), (rect("inferA")[0], ly)])
        arrow(d, [(rect("inferA")[2], ly), (860, ly), (860, Y), (rect("merge")[0], Y)],
              head=(ly == YA))
    for name, sy in SINKS:
        arrow(d, [(rect("merge")[2], Y), (1040, Y), (1040, sy), (rect(name)[0], sy)])

    # record positions
    dots, busy = [], set()
    for r in RECORDS:
        age = (f - r["spawn"]) % N
        dist = age * SPEED
        if dist > r["d"][-1]:
            continue
        p = at(r["path"], r["d"], dist)
        hidden = [n for n in DATA_NODES if inside(n, p)]
        busy.update(hidden)
        if hidden:
            continue
        fill = SIG[r["signal"]] if dist >= r["infer_at"] else BLUE
        ring = PURPLE if dist >= r["protect_at"] and not (p[0] > 1040 and p[1] > 470) else None
        dots.append((p, fill, ring))

    # nodes
    for n in NODES:
        sub = None
        if n == "inferA":
            sub = f"FRAUD · {target}"
        if n == "route":
            sub = f"fraud-route · rev {rev}"
        node(d, n, active=n in busy or (n == "route" and pulse is not None),
             flash=(n == "inferA" and flash) or (n == "route" and flash), sub=sub)

    if pulse is not None:
        rp = cum(ROUTE_PATH)
        dot(d, at(ROUTE_PATH, rp, pulse * rp[-1]), PURPLE, r=6)
    for p, fill, ring in dots:
        dot(d, p, fill, ring)

    # legend
    ly = 612
    x = 40
    items = [(BLUE, None, "record"), (BLUE, PURPLE, "field sensitif terenkripsi (§5.10)"),
             (SIG["INACTIVE"], PURPLE, "INACTIVE"), (SIG["UNCERTAIN"], PURPLE, "UNCERTAIN"),
             (SIG["ACTIVE"], PURPLE, "ACTIVE"), (PURPLE, None, "revisi route")]
    for fill, ring, label in items:
        dot(d, (x + 8, ly), fill, ring, r=6)
        text(d, s((x + 22, ly)), label, font="legend", fill=INK, anchor="lm")
        x += 40 + d.textlength(label, font=F["legend"]) / S
    text(d, s((1240, ly)), "signal keluar sebagai Evaluation Result (§8)", font="legend",
         fill=MUTED, anchor="rm")
    return img.resize((W, H), Image.LANCZOS)


def main():
    out = sys.argv[1] if len(sys.argv) > 1 else "docs/arus-flow.gif"
    frames = [frame(f) for f in range(N)]
    pal = frames[0].quantize(colors=128, method=Image.Quantize.MEDIANCUT)
    q = [fr.quantize(palette=pal, dither=Image.Dither.NONE) for fr in frames]
    q[0].save(out, save_all=True, append_images=q[1:], duration=FRAME_MS, loop=0, optimize=True, disposal=1)
    if len(sys.argv) > 2:
        for i in map(int, sys.argv[2].split(",")):
            frames[i].save(f"{sys.argv[3]}/frame-{i}.png")
    print(out, len(q), "frames")


if __name__ == "__main__":
    main()
