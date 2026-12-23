"""
One very large city: the skew.                                    python3 tests/whole_db_merge/Skew/skew.py [--quick]

A city lives in one partition, so one worker does all of it. Two load suppliers put 1,000, 2,500, 5,000 and 10,000 hotels each
(about 70% the same hotels) into ONE test city, 4 workers, from an empty TBO database each time; and each size again spread over
16 cities. A bigger city is also bigger in area (the same hotels per km2), as real cities are.
The curve through the measured sizes is continued to 100,000 and 1,000,000 hotels as a dashed line: an estimate, not a measurement.

Before and after the large-city fix in the worker's blocking (worker/src/matching.rs: the city's own name is no house number, and a
key or word shared by more than min(2% of the city, 50) records is no hint). This script measures the current worker and saves
tests/results/whole_db_merge/skew_after_fix.json; the measurements from before the fix stay in skew.json and are drawn next to them.

Figures: C1 work per worker, C2 one city vs the same hotels in 16 cities, C3 time vs city size (to 1M, estimated),
C4 the busiest worker's memory vs city size (to 1M, estimated).
"""
import statistics
import sys
from pathlib import Path

import numpy as np

FOLDER = Path(__file__).resolve().parent
sys.path.insert(0, str(FOLDER.parent))
from common import fit, load, plot, results, runner   # noqa: E402

NAME = "skew_after_fix"
BEFORE = "skew"          # measured before the large-city fix; kept, drawn next to the new results
EXTRA = [100_000, 1_000_000]


def plan(quick=False):
    return dict(sizes=[500, 1000] if quick else [1000, 2500, 5000, 10000], workers=4, spread=True)


def measurements(p):
    out = []
    for s in sorted(p["sizes"]):                 # smallest first; each size spread over 16 cities too (cheap)
        if p.get("spread"):
            out.append(dict(size=s, cities=16, workers=p["workers"]))
        out.append(dict(size=s, cities=1, workers=p["workers"]))
    return out


def measure(spec):
    return load.measure(load.pair(spec["size"], range(1, spec["cities"] + 1)), spec["workers"])


def estimate(spec, cal):
    ms = [m for m in cal["measurements"] if "seconds" in m and m["spec"]["cities"] == 1]
    if not ms:
        return None
    reset = statistics.mean(m["reset"]["workers"] for m in ms)
    if spec["cities"] > 1:
        sp = [m for m in cal["measurements"] if "seconds" in m and m["spec"]["cities"] > 1]
        base = sp[0] if sp else ms[-1]
        return reset + base["seconds"] * (spec["size"] / base["spec"]["size"]) ** 1.1 + 5
    f = fit.clipped(fit.power([m["spec"]["size"] for m in ms], [m["seconds"] for m in ms]), 1.0, 3.0)
    last = max(ms, key=lambda m: m["spec"]["size"])
    return reset + last["seconds"] * (spec["size"] / last["spec"]["size"]) ** f[1] + spec["size"] * 4e-4 + 5


def one_city(d):
    out = []
    for m in d["measurements"]:
        if "seconds" in m and m["spec"]["cities"] == 1:
            busiest = max(m["workers"], key=lambda w: w["listings"])
            out.append(dict(size=m["spec"]["size"], seconds=m["seconds"], mem=busiest["mem_peak_mb"], cpu=busiest["cpu_s"], m=m, f1=m["score"]["f1"]))
    return sorted(out, key=lambda r: r["size"])


def spread(d):
    return [m for m in d["measurements"] if "seconds" in m and m["spec"]["cities"] > 1]


def fits(r):
    if len(r) < 2:
        return None, None
    return fit.power([x["size"] for x in r], [x["seconds"] for x in r]), fit.power([x["size"] for x in r], [x["mem"] for x in r])


def extrapolated(ax, r, f, key, fmt, unit_scale=1.0):
    """Measured points solid; the fitted curve dashed from the last point to 1M, with the 100k and 1M values written on it."""
    xs = [x["size"] for x in r]
    ax.plot(xs, [x[key] * unit_scale for x in r], color=plot.BLUE, marker="o", label="measured", zorder=3)
    if not f:
        return
    grid = [xs[-1] * (1_000_000 / xs[-1]) ** (i / 40) for i in range(41)]
    ax.plot(grid, [fit.at(f, x) * unit_scale for x in grid], color=plot.BLUE, ls="--", lw=1.6, alpha=0.8, label=f"estimate (fitted: size^{f[1]:.2f})")
    for x in EXTRA:
        y = fit.at(f, x) * unit_scale
        ax.plot([x], [y], marker="o", mfc="white", mec=plot.BLUE, mew=1.6, ms=8, zorder=4)
        ax.annotate(f"estimate\n{fmt(fit.at(f, x))}", (x, y), xytext=(-12, 0), textcoords="offset points", ha="right", va="bottom", fontsize=10, color=plot.INK)
    vals = [fit.at(f, x) * unit_scale for x in EXTRA] + [x[key] * unit_scale for x in r]
    ax.set_ylim(min(vals) / 2, max(vals) * 4)


TIME_TICKS = [(1, "1 s"), (10, "10 s"), (60, "1 min"), (600, "10 min"), (3600, "1 h"), (86400, "1 day"), (604800, "1 week"),
              (2592000, "1 month"), (31536000, "1 year"), (315360000, "10 years"), (3153600000, "100 years")]
MEM_TICKS = [(10, "10 MB"), (100, "100 MB"), (1024, "1 GB"), (10240, "10 GB"), (102400, "100 GB"), (1048576, "1 TB"), (10485760, "10 TB")]


def named_log_y(ax, ticks):
    """A log axis labelled in words (1 min, 1 h, 1 day ...) rather than raw numbers."""
    ax.set_yscale("log")
    lo, hi = ax.get_ylim()
    t = [(v, n) for v, n in ticks if lo <= v <= hi]
    ax.set_yticks([v for v, _ in t])
    ax.set_yticklabels([n for _, n in t])
    ax.minorticks_off()


def size_axis(ax, xs):
    ticks = sorted(set(xs) | set(EXTRA))
    ax.set_xscale("log")
    ax.set_xticks(ticks)
    ax.set_xticklabels([f"{x / 1000:g}k" if x < 1_000_000 else "1M" for x in ticks])
    ax.minorticks_off()
    ax.set_xlabel("hotels per supplier in the one city (2 suppliers)")


def before_data():
    return results.load(BEFORE)


def spread_at(d, size):
    return next((m for m in spread(d) if m["spec"]["size"] == size), None) if d else None


def figures(d, folder):
    r = one_city(d)
    if not r:
        return plot.nothing(folder / "C3_time_vs_city_size.png", "One large city", "no measurements yet")
    b = before_data()
    rb = one_city(b) if b else []
    ft, fm = fits(r)
    note = "2 suppliers, ~70% shared hotels, 4 workers; dashed = extrapolated, not measured"
    big = r[-1]
    sp = spread_at(d, big["size"])

    # C1 work per worker, largest size, after the fix
    fig, ax = plot.new("C1  Work per worker: one big city vs the same hotels in 16 cities",
                       f"CPU seconds each of the 4 workers used, {big['size']:,} hotels per supplier (after the fix)")
    one = sorted(big["m"]["workers"], key=lambda w: -w["listings"])
    sixteen = sorted(sp["workers"], key=lambda w: -w["listings"]) if sp else []
    x = np.arange(max(len(one), len(sixteen)))
    wdt = 0.38 if sixteen else 0.6
    b1 = ax.bar(x - (wdt / 2 if sixteen else 0), [w["cpu_s"] or 0 for w in one], wdt, color=plot.BLUE, label="1 city", edgecolor="white", linewidth=2)
    bars = [b1]
    if sixteen:
        bars.append(ax.bar(x + wdt / 2, [w["cpu_s"] or 0 for w in sixteen], wdt, color=plot.ORANGE, label="16 cities", edgecolor="white", linewidth=2))
    top = max(rect.get_height() for bb in bars for rect in bb)
    for bb in bars:
        for rect in bb:
            ax.annotate(f"{rect.get_height():.1f} s", (rect.get_x() + rect.get_width() / 2, rect.get_height()), xytext=(0, 3), textcoords="offset points",
                        ha="center", fontsize=9.5)
    ax.set_ylim(0, top * 1.25)
    ax.set_xticks(x)
    ax.set_xticklabels([f"worker {i + 1}" for i in x])
    ax.set_ylabel("CPU seconds")
    ax.grid(axis="x", visible=False)
    ax.legend(loc="upper right")
    plot.footer(fig, d, "workers sorted by how many hotels they hold")
    plot.save(fig, folder / "C1_work_per_worker.png")

    # C2 one city (before and after the fix) vs 16 cities, every size
    sizes = sorted({x["size"] for x in r} | {x["size"] for x in rb})
    fig, ax = plot.new("C2  The cost of the skew, before and after the fix",
                       "Merge time of the same hotels: in one city before the fix, in one city after it, and spread over 16 cities")
    groups = [("1 city, before the fix", {x["size"]: x["seconds"] for x in rb}, plot.REF),
              ("1 city, after the fix", {x["size"]: x["seconds"] for x in r}, plot.BLUE),
              ("16 cities, after the fix", {s_: m["seconds"] for s_ in sizes if (m := spread_at(d, s_))}, plot.ORANGE)]
    allv = [v for _, vals, _ in groups for v in vals.values()]
    xs = np.arange(len(sizes))
    w = 0.26
    for i, (lab, vals, col) in enumerate(groups):
        off = (i - 1) * w
        hs = [vals.get(s_) for s_ in sizes]
        ax.bar([xx + off for xx, h in zip(xs, hs) if h], [h for h in hs if h], w, color=col, label=lab, edgecolor="white", linewidth=1.5)
        for xx, h in zip(xs, hs):
            if h:
                ax.annotate(fit.human(h), (xx + off, h), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8.5, rotation=90)
            else:
                ax.annotate("not run", (xx + off, min(allv) / 2.5), ha="center", va="bottom", fontsize=8.5, rotation=90, color=plot.INK2)
    ax.set_yscale("log")
    ax.set_ylim(min(allv) / 3, max(allv) * 20)
    named_log_y(ax, TIME_TICKS)
    ax.set_xticks(xs)
    ax.set_xticklabels([f"{s_:,}" for s_ in sizes])
    ax.set_xlabel("hotels per supplier (2 suppliers)")
    ax.set_ylabel("merge time (log scale)")
    ax.grid(axis="x", visible=False)
    ax.legend(loc="upper left", fontsize=9.5)
    plot.footer(fig, d, "4 workers; before the fix 5,000 and 10,000 in one city were not run (too slow)")
    plot.save(fig, folder / "C2_one_city_vs_16.png")

    # C3 time, before and after
    fig, ax = plot.new("C3  Merge time vs hotels in one city, before and after the fix",
                       f"After: measured up to {r[-1]['size']:,}, the dashed curve continues the fit to 100k and 1M (estimate)")
    ax.set_yscale("log")
    if rb:
        fb, _ = fits(rb)
        ax.plot([x["size"] for x in rb], [x["seconds"] for x in rb], color=plot.REF, marker="s", label="before the fix, measured", zorder=3)
        if fb:
            gx = [rb[-1]["size"] * (r[-1]["size"] / rb[-1]["size"]) ** (i / 20) for i in range(21)]
            ax.plot(gx, [fit.at(fb, xx) for xx in gx], color=plot.REF, ls="--", lw=1.4,
                    label=f"before the fix, estimate (size^{fb[1]:.2f})")
    extrapolated(ax, r, ft, "seconds", fit.human)
    ax.lines[-len(EXTRA) - 2].set_label("after the fix, measured")
    ax.lines[-len(EXTRA) - 1].set_label(f"after the fix, estimate (size^{ft[1]:.2f})" if ft else "")
    lo, hi = ax.get_ylim()
    allv = [x["seconds"] for x in rb] + ([fit.at(fb, r[-1]["size"])] if rb and fb else [])
    ax.set_ylim(min(lo, min(x["seconds"] for x in r) / 2), max(hi, max(allv or [hi]) * 3))
    for s_, lab in ((300, "5 minutes"), (3600, "1 hour")):
        ax.axhline(s_, color=plot.REF, ls=":", lw=1.1)
        ax.text(250_000, s_ * 1.15, lab, color=plot.INK2, fontsize=10, ha="center")
    size_axis(ax, [x["size"] for x in r])
    named_log_y(ax, TIME_TICKS)
    ax.set_ylabel("merge time (log scale)")
    ax.legend(loc="lower right", fontsize=9.5)
    plot.footer(fig, d, note)
    plot.save(fig, folder / "C3_time_vs_city_size.png")

    # C4 memory, before and after
    ram_mb = d.get("machine", {}).get("ram_gb", 0) * 1024
    fig, ax = plot.new("C4  Memory of the worker holding the city", "Peak memory of the busiest worker, before and after the fix; dashed = estimate")
    ax.set_yscale("log")
    if rb:
        ax.plot([x["size"] for x in rb], [x["mem"] for x in rb], color=plot.REF, marker="s", label="before the fix, measured", zorder=3)
    extrapolated(ax, r, fm, "mem", fit.human_mb)
    ax.lines[-len(EXTRA) - 2].set_label("after the fix, measured")
    ax.lines[-len(EXTRA) - 1].set_label(f"after the fix, estimate (size^{fm[1]:.2f})" if fm else "")
    if ram_mb:
        lo, hi = ax.get_ylim()
        ax.set_ylim(lo, max(hi, ram_mb * 3))
        ax.axhline(ram_mb, color=plot.REF, ls=":", lw=1.3)
        ax.text(r[0]["size"], ram_mb * 1.1, f"this machine's RAM ({ram_mb / 1024:.0f} GB)", color=plot.INK2, fontsize=10)
    size_axis(ax, [x["size"] for x in r])
    named_log_y(ax, MEM_TICKS)
    ax.set_ylabel("peak memory (log scale)")
    ax.legend(loc="lower right", fontsize=9.5)
    plot.footer(fig, d, note)
    plot.save(fig, folder / "C4_memory_vs_city_size.png")


def summary(d):
    r = one_city(d)
    if not r:
        return "Not run yet."
    b = before_data()
    rb = {x["size"]: x for x in one_city(b)} if b else {}
    out = ["After the large-city fix in the worker's blocking (worker/src/matching.rs; see the README). Before = the same test on the worker "
           "before the fix (kept in `skew.json`).", "",
           "| hotels per supplier, one city | before the fix | after the fix | after: busiest worker CPU | after: peak memory | hotel F1 before → after | 16 cities, after |",
           "|---:|---:|---:|---:|---:|---:|---:|"]
    for x in r:
        bx = rb.get(x["size"])
        sp = spread_at(d, x["size"])
        out.append(f"| {x['size']:,} | {fit.human(bx['seconds']) if bx else 'not run (too slow)'} | {fit.human(x['seconds'])} | {x['cpu']:.0f} s | "
                   f"{fit.human_mb(x['mem'])} | {format(bx['f1'], '.4f') if bx else '—'} → {x['f1']:.4f} | {fit.human(sp['seconds']) if sp else '—'} |")
    ft, fm = fits(r)
    if ft:
        out.append(f"\nAfter the fix, fitted on {len(r)} sizes: time grows as size^{ft[1]:.2f}, memory as size^{fm[1]:.2f}. "
                   f"**Estimates** (not measured): 100k hotels in one city ≈ {fit.human(fit.at(ft, 1e5))} and {fit.human_mb(fit.at(fm, 1e5))}; "
                   f"1M ≈ {fit.human(fit.at(ft, 1e6))} and {fit.human_mb(fit.at(fm, 1e6))}.")
    if rb:
        fb, _ = fits(list(rb.values()))
        if fb:
            out.append(f"\nBefore the fix the time grew as size^{fb[1]:.2f} (fitted on {len(rb)} sizes); "
                       f"10,000 hotels in one city would have taken ≈ {fit.human(fit.at(fb, 1e4))} (estimate).")
    return "\n".join(out)


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
