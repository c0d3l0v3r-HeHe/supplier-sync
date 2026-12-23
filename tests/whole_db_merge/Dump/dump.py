"""
Dump size: bigger whole-database dumps.                            python3 tests/whole_db_merge/Dump/dump.py [--quick]

Two load suppliers with 1,000, 10,000 and 100,000 hotels each (3 offers per hotel), spread over 10 test cities, about 70% of the hotels
in both, 4 workers, from an empty TBO database each time. Smallest first. 10 cities on 16 partitions and 4 workers: like any real
set of cities, the work is not split evenly (the ingestor numbers new cities in turn; the 10 land on partitions 0-9).

Figures: D1 time vs size (log-log, with a slope-1 line and the fitted slope), D2 throughput vs size, D3 share of time by stage.
"""
import statistics
import sys
from pathlib import Path

FOLDER = Path(__file__).resolve().parent
sys.path.insert(0, str(FOLDER.parent))
from common import fit, load, plot, runner   # noqa: E402

NAME = "dump"
CITIES = list(range(1, 11))


def plan(quick=False):
    return dict(sizes=[500, 1000] if quick else [1000, 10000, 100000], cities=10, workers=4)


def measurements(p):
    return [dict(size=s, cities=p["cities"], workers=p["workers"]) for s in sorted(p["sizes"])]


def measure(spec):
    return load.measure(load.pair(spec["size"], range(1, spec["cities"] + 1)), spec["workers"])


def estimate(spec, cal):
    ms = [m for m in cal["measurements"] if "seconds" in m]
    if not ms:
        return None
    f = fit.clipped(fit.power([m["spec"]["size"] for m in ms], [m["seconds"] for m in ms]), 1.0, 1.6)
    last = max(ms, key=lambda m: m["spec"]["size"])
    t = last["seconds"] * (spec["size"] / last["spec"]["size"]) ** f[1]
    gen = statistics.mean(sum(g["seconds"] for g in m["generated"]) / m["spec"]["size"] for m in ms if m["generated"]) if any(m["generated"] for m in ms) else 2e-4
    reset = statistics.mean(m["reset"]["workers"] for m in ms)
    return reset + t + gen * spec["size"] + 5


def rows(d):
    out = []
    for m in d["measurements"]:
        if "seconds" in m:
            out.append(dict(size=m["spec"]["size"], seconds=m["seconds"], read=m["read_s"], publish=m["publish_s"], hotels=m["hotels"], offers=m["offers"],
                            per_s=m["hotels"] / m["seconds"], f1=m["score"]["f1"], workers=m["workers"]))
    return sorted(out, key=lambda r: r["size"])


def slope(r):
    return fit.power([x["size"] for x in r], [x["seconds"] for x in r]) if len(r) > 1 else None


def figures(d, folder):
    r = rows(d)
    if not r:
        return plot.nothing(folder / "D1_time_vs_size.png", "Dump size", "no measurements yet")
    xs = [x["size"] for x in r]
    f = slope(r)
    note = "2 suppliers, ~70% shared hotels, 10 cities, 4 workers"

    fig, ax = plot.new("D1  Merge time vs dump size", "Hotels per supplier (log-log). Dashed: slope 1 = time grows as fast as the data"
                       + (f"; fitted slope {f[1]:.2f}" if f else ""))
    ax.plot(xs, [r[0]["seconds"] * x / xs[0] for x in xs], color=plot.REF, ls="--", lw=1.3, label="slope 1 (linear)")
    ax.plot(xs, [x["seconds"] for x in r], color=plot.BLUE, marker="o", label="measured")
    for x in r:
        ax.annotate(fit.human(x["seconds"]), (x["size"], x["seconds"]), xytext=(8, -12), textcoords="offset points", ha="left", fontsize=10)
    ax.set_xscale("log")
    plot.plain_log_y(ax)
    ax.set_xticks(xs)
    ax.set_xticklabels([f"{x:,}" for x in xs])
    ax.minorticks_off()
    ax.set_xlabel("hotels per supplier")
    ax.set_ylabel("seconds (log scale)")
    ax.legend(loc="upper left")
    plot.footer(fig, d, note)
    plot.save(fig, folder / "D1_time_vs_size.png")

    fig, ax = plot.new("D2  Throughput vs dump size", "Supplier hotels merged per second (both suppliers, with their offers). Flat = linear")
    ax.plot(xs, [x["per_s"] for x in r], color=plot.BLUE, marker="o")
    for x in r:
        ax.annotate(f"{x['per_s']:.0f}/s", (x["size"], x["per_s"]), xytext=(0, 9), textcoords="offset points", ha="center", fontsize=10)
    ax.set_xscale("log")
    ax.set_xticks(xs)
    ax.set_xticklabels([f"{x:,}" for x in xs])
    ax.minorticks_off()
    ax.set_ylim(0, max(x["per_s"] for x in r) * 1.25)
    ax.set_xlabel("hotels per supplier")
    ax.set_ylabel("hotels per second")
    plot.footer(fig, d, note)
    plot.save(fig, folder / "D2_throughput.png")

    fig, ax = plot.new("D3  Where the time goes, by dump size", "Share of the merge time. Workers start while the ingestor is still publishing")
    labels = [f"{x:,}" for x in xs]
    parts = [("ingestor reading the dumps", [x["read"] for x in r], plot.BLUE), ("ingestor publishing to Kafka", [x["publish"] - x["read"] for x in r], plot.ORANGE),
             ("workers finishing after that", [x["seconds"] - x["publish"] for x in r], plot.AQUA)]
    left = [0.0] * len(r)
    for name, vals, color in parts:
        share = [100 * v / x["seconds"] for v, x in zip(vals, r)]
        ax.barh(labels, share, left=left, color=color, label=name, height=0.55, edgecolor="white", linewidth=2)
        for i, (s, l0) in enumerate(zip(share, left)):
            if s >= 7:
                ax.text(l0 + s / 2, i, f"{s:.0f}%", ha="center", va="center", color="white", fontsize=10, fontweight="bold")
        left = [a + b for a, b in zip(left, share)]
    for i, x in enumerate(r):
        ax.text(101, i, fit.human(x["seconds"]), va="center", fontsize=10, color=plot.INK)
    ax.set_xlim(0, 112)
    ax.set_xlabel("% of the merge time")
    ax.set_ylabel("hotels per supplier")
    ax.grid(axis="y", visible=False)
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.14), ncol=3, fontsize=10)
    plot.footer(fig, d, note)
    plot.save(fig, folder / "D3_stages.png")


def summary(d):
    r = rows(d)
    if not r:
        return "Not run yet."
    out = ["| hotels per supplier | hotels + offers | time | reading | publishing done | hotels / s | hotel F1 |", "|---:|---:|---:|---:|---:|---:|---:|"]
    for x in r:
        out.append(f"| {x['size']:,} | {x['hotels']:,} + {x['offers']:,} | {fit.human(x['seconds'])} | {x['read']:.1f} s | {x['publish']:.1f} s | {x['per_s']:.0f} | {x['f1']:.4f} |")
    f = slope(r)
    if f:
        out.append(f"\nFitted: time grows as size^{f[1]:.2f} (1.00 = linear).")
    return "\n".join(out)


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
