"""
Weak scaling: more work and more workers together.                python3 tests/whole_db_merge/Weak/weak.py [--quick]

N workers and N load suppliers (N = 1, 2, 4, 8). Supplier i has its own block of 16 test cities; the test puts TBO's own hotels for
those cities into the database first (125 per city), and the supplier lists 70% of them, noisy, plus 30% hotels TBO does not have.
So every city is the same size, and each worker gets the same amount: 16 cities, about 2,000 listings, whatever N is
(the cities of block i get partitions 0-15, and the 16 partitions are shared out evenly). Ideal: the time stays flat.

Figures: W1 time vs workers with a flat ideal line, W2 weak-scaling efficiency, W3 throughput with the ideal line.
"""
import math
import statistics
import sys
from pathlib import Path

FOLDER = Path(__file__).resolve().parent
sys.path.insert(0, str(FOLDER.parent))
from common import load, plot, runner   # noqa: E402

NAME = "weak"


def plan(quick=False):
    return dict(n=[1, 2] if quick else [1, 2, 4, 8], per_city=125)


def measurements(p):
    return [dict(n=n, per_city=p["per_city"]) for n in p["n"]]


def measure(spec):
    return load.measure(load.blocks(spec["n"], spec["per_city"]), spec["n"], catalogue_blocks=(spec["n"], spec["per_city"]))


def estimate(spec, cal):
    ms = {m["spec"]["n"]: m for m in cal["measurements"] if "seconds" in m}
    if not ms:
        return None
    reset = statistics.mean(m["reset"]["workers"] for m in ms.values())
    top = max(ms)
    t = ms[spec["n"]]["seconds"] if spec["n"] in ms else ms[top]["seconds"] * (1 + 0.25 * math.log2(spec["n"] / top))
    gen = statistics.mean(sum(g["seconds"] for g in m["generated"]) / max(1, len(m["generated"])) for m in ms.values() if m["generated"]) if any(m["generated"] for m in ms.values()) else 2
    return reset + t + gen * spec["n"] + 3 * spec["n"]


def rows(d):
    out = []
    for m in d["measurements"]:
        if "seconds" in m:
            out.append(dict(n=m["spec"]["n"], seconds=m["seconds"], publish=m["publish_s"], hotels=m["hotels"], per_s=m["hotels"] / m["seconds"], f1=m["score"]["f1"]))
    out.sort(key=lambda r: r["n"])
    if out:
        for r in out:
            r["efficiency"] = out[0]["seconds"] / r["seconds"] if out[0]["n"] == 1 else None
    return out


def figures(d, folder):
    r = rows(d)
    if not r:
        return plot.nothing(folder / "W1_time_vs_workers.png", "Weak scaling", "no measurements yet")
    ns = [x["n"] for x in r]
    note = "per worker: 16 cities, ~2,000 supplier hotels vs 2,000 of TBO's"

    fig, ax = plot.new("W1  Merge time as work and workers grow together", "N workers, N suppliers, the same work per worker. Dashed: ideal (flat)")
    ax.axhline(r[0]["seconds"], color=plot.REF, ls="--", lw=1.3, label="ideal")
    ax.plot(ns, [x["seconds"] for x in r], color=plot.BLUE, marker="o", label="every partition done")
    ax.plot(ns, [x["publish"] for x in r], color=plot.ORANGE, marker="s", label="ingestor done publishing")
    for x in r:
        ax.annotate(f"{x['seconds']:.1f} s", (x["n"], x["seconds"]), xytext=(0, 9), textcoords="offset points", ha="center", fontsize=10)
    plot.workers_axis(ax, ns)
    ax.set_xlabel("workers = suppliers")
    ax.set_ylim(bottom=0, top=max(max(x["seconds"], x["publish"]) for x in r) * 1.25)
    ax.set_ylabel("seconds")
    ax.legend(loc="upper left")
    plot.footer(fig, d, note)
    plot.save(fig, folder / "W1_time_vs_workers.png")

    fig, ax = plot.new("W2  Weak-scaling efficiency", "Time with 1 worker / time with N (same work per worker). 100% = perfectly flat")
    ax.axhline(100, color=plot.REF, ls="--", lw=1.3)
    e = [(x["n"], 100 * x["efficiency"]) for x in r if x["efficiency"]]
    ax.plot([a for a, _ in e], [b for _, b in e], color=plot.BLUE, marker="o")
    for a, b in e:
        ax.annotate(f"{b:.0f}%", (a, b), xytext=(0, 9), textcoords="offset points", ha="center", fontsize=10)
    plot.workers_axis(ax, ns)
    ax.set_xlabel("workers = suppliers")
    ax.set_ylim(0, 115)
    ax.set_ylabel("efficiency (%)")
    plot.footer(fig, d, note)
    plot.save(fig, folder / "W2_efficiency.png")

    fig, ax = plot.new("W3  Throughput as workers are added", "Supplier hotels merged per second (with their offers). Dashed: ideal (N times one worker)")
    ax.plot(ns, [r[0]["per_s"] * n / r[0]["n"] for n in ns], color=plot.REF, ls="--", lw=1.3, label="ideal")
    ax.plot(ns, [x["per_s"] for x in r], color=plot.BLUE, marker="o", label="measured")
    for x in r:
        ax.annotate(f"{x['per_s']:.0f}/s", (x["n"], x["per_s"]), xytext=(8, 8), textcoords="offset points", fontsize=10)
    plot.workers_axis(ax, ns, log=False)
    ax.set_xlabel("workers = suppliers")
    ax.set_ylim(bottom=0)
    ax.set_ylabel("hotels per second")
    ax.legend(loc="upper left")
    plot.footer(fig, d, note)
    plot.save(fig, folder / "W3_throughput.png")


def summary(d):
    r = rows(d)
    if not r:
        return "Not run yet."
    out = ["| workers = suppliers | supplier hotels | time | ingestor done publishing | efficiency | hotels / s | hotel F1 |", "|---:|---:|---:|---:|---:|---:|---:|"]
    for x in r:
        eff = f"{100 * x['efficiency']:.0f}%" if x["efficiency"] else "–"
        out.append(f"| {x['n']} | {x['hotels']:,} | {x['seconds']:.1f} s | {x['publish']:.1f} s | {eff} | {x['per_s']:.0f} | {x['f1']:.4f} |")
    return "\n".join(out)


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
