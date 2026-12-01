"""Draw the README plots from docs/data/*.csv:  python3 scripts/plots.py"""
import csv, os, statistics
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.join(os.path.dirname(__file__), "..")
D = lambda *p: os.path.join(ROOT, "docs", *p)
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({
    "font.size": 10, "text.color": INK, "axes.labelcolor": MUTED,
    "axes.edgecolor": GRID, "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.spines.top": False, "axes.spines.right": False, "figure.dpi": 150,
})

def rows(name):
    with open(D("data", name)) as f:
        return [r for r in csv.DictReader(l for l in f if not l.startswith("#"))]

# 1. Balance
b = rows("balance.csv")
vn = sorted({int(r["vnodes"]) for r in b})
mx = [statistics.mean(float(r["max_over_avg"]) for r in b if int(r["vnodes"]) == v) for v in vn]
mn = [statistics.mean(float(r["min_over_avg"]) for r in b if int(r["vnodes"]) == v) for v in vn]
fig, ax = plt.subplots(figsize=(6.4, 3.6))
ax.plot(vn, mx, color=BLUE, lw=2, marker="o", ms=5)
ax.plot(vn, mn, color=ORANGE, lw=2, marker="o", ms=5)
ax.axhline(1, color=MUTED, lw=1, ls="--")
ax.set_xscale("log"); ax.set_xticks(vn); ax.set_xticklabels(vn)
ax.set_xlabel("virtual nodes per storage node (log scale)")
ax.set_ylabel("keys on node ÷ average")
ax.text(vn[0] * 1.15, mx[0], "fullest node", color=INK, va="center")
ax.text(vn[0] * 1.15, mn[0], "emptiest node", color=INK, va="center")
ax.text(2, 1.04, "perfect balance", color=MUTED, ha="left", va="bottom", fontsize=9)
ax.set_title("Balance: 10 nodes, 1M keys, mean of 5 rings", loc="left", fontsize=11)
fig.tight_layout(); fig.savefig(D("balance.png")); plt.close(fig)

# 2. Movement (adds)
m = [r for r in rows("movement.csv") if r["change"] == "add"]
n1 = [int(r["nodes_before"]) + 1 for r in m]
fig, ax = plt.subplots(figsize=(6.4, 3.6))
for key, col, lab in [("mod_n_moved", ORANGE, "hash mod N"), ("ring_moved", BLUE, "our ring (100 vnodes)"), ("ideal", AQUA, "ideal 1/N")]:
    ys = [float(r[key]) for r in m]
    ax.plot(n1, ys, color=col, lw=2, marker="o" if key != "ideal" else None, ms=4, ls="--" if key == "ideal" else "-")
    dy = {"ideal": -0.035, "ring_moved": 0.035}.get(key, 0)
    ax.text(n1[-1] + 0.3, ys[-1] + dy, lab, color=INK, va="center")
ax.set_xlim(1.5, n1[-1] + 4.8); ax.set_ylim(0, 1)
ax.set_xlabel("nodes after adding one (N)"); ax.set_ylabel("fraction of keys that move")
ax.set_title("Movement when a node is added, 1M keys", loc="left", fontsize=11)
fig.tight_layout(); fig.savefig(D("movement.png")); plt.close(fig)

# 3. Latency during an add (run 1)
s = rows("migration-samples-1.csv")
with open(D("data", "migration-samples-1.csv")) as f:
    took = float([l for l in f if l.startswith("#")][0].split()[3])
fig, ax = plt.subplots(figsize=(6.8, 3.8))
for mov, col, lab in [("0", BLUE, "keys not moving"), ("1", ORANGE, "keys moving")]:
    xs = [float(r["at_ms"]) for r in s if r["moving"] == mov]
    ys = [max(float(r["latency_ms"]), 0.05) for r in s if r["moving"] == mov]
    ax.scatter(xs, ys, s=6, color=col, alpha=0.5, linewidths=0, label=lab)
ax.axvspan(0, took, color="#f2f2f2", zorder=0)
ax.text(took / 2, 250, f"add-node ({took:.0f} ms)", ha="center", va="center", color=MUTED, fontsize=9)
ax.set_ylim(0.04, 500)
ax.set_yscale("log")
ax.set_xlabel("time since add-node started (ms)"); ax.set_ylabel("latency (ms, log scale)")
ax.legend(loc="upper right", frameon=False, markerscale=3)
ax.set_title("Latency of each request around an add (200k keys, 30% move)", loc="left", fontsize=11)
fig.tight_layout(); fig.savefig(D("migration-latency.png")); plt.close(fig)
print("wrote docs/balance.png docs/movement.png docs/migration-latency.png")
