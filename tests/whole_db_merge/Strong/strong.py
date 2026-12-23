"""
Strong scaling: the same work, more workers.                      python3 tests/whole_db_merge/Strong/strong.py [--quick]

Every measurement starts from an empty TBO database (its own catalogue only) and merges every supplier's whole database at once:
  "3 suppliers"   A, B, C
  "6 suppliers"   A, B, C and D, E, F (noisy copies of A, B, C, see common/data.py)
with 1, 2, 4, 8 and 16 workers, 3 runs each (runs go round: all worker counts once, then again, so a cut-short run still has every point).
Time = from pressing merge to every partition having applied every dump. The matching result must be the same at every worker count.

Figures: S1 time vs workers with the ideal line, S2 speed-up, S3 efficiency, S4 cores busy against the 12 fast threads\n(the 12-thread line is also drawn on S1-S3 when there are more than 12 workers).
"""
import math
import statistics
import sys
from pathlib import Path

FOLDER = Path(__file__).resolve().parent
sys.path.insert(0, str(FOLDER.parent))
from common import data, plot, runner, score, system   # noqa: E402

NAME = "strong"
SETS = {"3 suppliers": ["A", "B", "C"], "6 suppliers": ["A", "B", "C", "D", "E", "F"]}


def plan(quick=False):
    if quick:
        return dict(workers=[1, 4], runs=1, sets=list(SETS))
    return dict(workers=[1, 2, 4, 8, 16], runs=3, sets=list(SETS))


def measurements(p):
    return [dict(set=s, workers=w, run=r + 1) for s in p["sets"] for r in range(p["runs"]) for w in p["workers"]]


def prepare(p):
    if "6 suppliers" in p["sets"]:
        out = system.RESULTS / "data"
        if not (out / "keys.json").exists():
            system.log("   making D, E, F from A, B, C:", data.make_copies(out))


def copies_in():
    for c in "DEF":
        if not system.has_inside(f"copies/{c}.ndjson"):
            system.copy_in(system.RESULTS / "data" / f"{c}.ndjson", f"copies/{c}.ndjson")
        system.register(c, f"{system.TEST}/f/copies/{c}.ndjson", f"copy of {'ABC'['DEF'.index(c)]} (test)")


def measure(spec):
    codes = SETS[spec["set"]]
    reset = system.fast_reset(spec["workers"], after_ingestor=copies_in if len(codes) > 3 else None)
    use = system.Usage()
    m = system.merge(codes, tick=use.tick)
    m.update(use.done())
    rows = score.links()
    key = score.abc_key() | (score.copies_key() if len(codes) > 3 else {})
    return dict(m, reset=reset, score=score.scores(rows, key, score.catalogue_key()), fingerprint=score.fingerprint(rows))


def estimate(spec, cal):
    """From the quick run: its times at 1 and 4 workers, in between on a log-log line, above 4 no faster than at 4."""
    ms = [m for m in cal["measurements"] if "seconds" in m]
    if not ms:
        return None
    reset = statistics.mean(m["reset"]["workers"] for m in ms)
    pts = {}
    for m in ms:
        pts.setdefault(m["spec"]["set"], {})[m["spec"]["workers"]] = m["seconds"]
    t = pts.get(spec["set"]) or {w: s * 1.8 for w, s in pts.get("3 suppliers", {}).items()}
    if not t:
        return None
    ws = sorted(t)
    w = spec["workers"]
    if w in t:
        s = t[w]
    elif w > ws[-1]:
        s = t[ws[-1]]
    elif w < ws[0]:
        s = t[ws[0]] * ws[0] / w
    else:
        lo, hi = max(x for x in ws if x < w), min(x for x in ws if x > w)
        f = (math.log(w) - math.log(lo)) / (math.log(hi) - math.log(lo))
        s = math.exp(math.log(t[lo]) + f * (math.log(t[hi]) - math.log(t[lo])))
    return reset + s + 5


# ------------------------------------------------------------------ figures
def table(d):
    """{set: {workers: [seconds of each run]}}"""
    out = {}
    for m in d["measurements"]:
        if "seconds" in m:
            out.setdefault(m["spec"]["set"], {}).setdefault(m["spec"]["workers"], []).append(m["seconds"])
    return out


def stats(d):
    rows = []
    for s, per in table(d).items():
        base = statistics.mean(per[min(per)]) * min(per) if per else None      # time on 1 worker (or the fewest measured, scaled)
        for w in sorted(per):
            t = statistics.mean(per[w])
            rows.append(dict(set=s, workers=w, mean=t, lo=min(per[w]), hi=max(per[w]), runs=len(per[w]), speedup=base / t if base else None,
                             efficiency=base / t / w if base else None))
    return rows


def cores(d):
    """{(set, workers): average cores busy during the merge}, averaged over the runs."""
    out = {}
    for m in d["measurements"]:
        if "seconds" in m and m.get("workers"):
            cpu = sum(w["cpu_s"] or 0 for w in m["workers"]) + m.get("ingestor_cpu_s", 0) + m.get("tbo_db_cpu_s", 0) + m.get("kafka_cpu_s", 0)
            out.setdefault((m["spec"]["set"], m["spec"]["workers"]), []).append(cpu / m["seconds"])
    return {k: statistics.mean(v) for k, v in out.items()}


def figures(d, folder):
    rows = stats(d)
    if not rows:
        return plot.nothing(folder / "S1_time_vs_workers.png", "Strong scaling", "no measurements yet")
    ws = sorted({r["workers"] for r in rows})
    sets = [s for s in SETS if any(r["set"] == s for r in rows)]
    runs = max(r["runs"] for r in rows)
    note = f"{runs} run{'s' if runs > 1 else ''} per point; bars: fastest to slowest"

    # S1
    fig, ax = plot.new("S1  Merge time vs workers", "From an empty TBO database each time. Dashed: ideal (twice the workers, half the time)")
    for i, s in enumerate(sets):
        r = [x for x in rows if x["set"] == s]
        x, y = [q["workers"] for q in r], [q["mean"] for q in r]
        ax.errorbar(x, y, yerr=[[q["mean"] - q["lo"] for q in r], [q["hi"] - q["mean"] for q in r]], color=plot.SERIES[i], marker="o", capsize=3, label=s)
        ax.plot(ws, [y[0] * x[0] / w for w in ws], color=plot.SERIES[i], ls="--", lw=1.3, alpha=0.6)
        ax.annotate(f"{y[-1]:.1f} s", (x[-1], y[-1]), xytext=(6, 0), textcoords="offset points", fontsize=10, va="center")
    plot.plain_log_y(ax)
    plot.workers_axis(ax, ws)
    plot.fast_core_mark(ax, ws)
    ax.set_ylabel("seconds (log scale)")
    ax.legend(loc="lower left")
    plot.footer(fig, d, note)
    plot.save(fig, folder / "S1_time_vs_workers.png")

    # S2
    fig, ax = plot.new("S2  Speed-up vs workers", "Speed-up = time on 1 worker / time on N. Dashed diagonal: ideal")
    ax.plot([1, max(ws)], [1, max(ws)], color=plot.REF, ls="--", lw=1.3, label="ideal")
    for i, s in enumerate(sets):
        r = [x for x in rows if x["set"] == s]
        ax.plot([q["workers"] for q in r], [q["speedup"] for q in r], color=plot.SERIES[i], marker="o", label=s)
        ax.annotate(f"{r[-1]['speedup']:.1f}x", (r[-1]["workers"], r[-1]["speedup"]), xytext=(6, 0), textcoords="offset points", fontsize=10, va="center")
    plot.workers_axis(ax, ws, log=False)
    plot.fast_core_mark(ax, ws)
    ax.set_xlim(left=0.5)
    ax.set_ylim(bottom=0)
    ax.set_ylabel("speed-up (x)")
    ax.legend(loc="upper left")
    plot.footer(fig, d, note)
    plot.save(fig, folder / "S2_speedup.png")

    # S4: how much of the machine the merge used
    busy = cores(d)
    fig, ax = plot.new("S4  Where the fast cores run out", "Cores busy during the merge (CPU seconds of workers, ingestor, database and Kafka / merge time). "
                       "The laptop has 12 fast threads (6 P-cores x 2) and 4 slower E-cores; each worker runs up to 4 threads")
    for y, lab in ((plot.FAST_THREADS, "12 fast threads"), (16, "all 16 threads")):
        ax.axhline(y, color=plot.REF, ls=":", lw=1.4)
        ax.text(ws[0], y + 0.3, lab, color=plot.INK2, fontsize=10)
    for i, s in enumerate(sets):
        r = sorted((w, v) for (s2, w), v in busy.items() if s2 == s)
        ax.plot([w for w, _ in r], [v for _, v in r], color=plot.SERIES[i], marker="o", label=s)
        ax.annotate(f"{r[-1][1]:.1f}", r[-1], xytext=(6, 0), textcoords="offset points", fontsize=10, va="center")
    plot.workers_axis(ax, ws)
    ax.set_ylim(0, 18)
    ax.set_ylabel("cores busy (average)")
    ax.legend(loc="lower right")
    plot.footer(fig, d, note)
    plot.save(fig, folder / "S4_fast_threads.png")

    # S3
    fig, ax = plot.new("S3  Efficiency vs workers", "Efficiency = speed-up / workers. 100% = every worker fully used")
    ax.axhline(100, color=plot.REF, ls="--", lw=1.3)
    eff = {(q["set"], q["workers"]): 100 * q["efficiency"] for q in rows}
    for i, s in enumerate(sets):
        r = [x for x in rows if x["set"] == s]
        ax.plot([q["workers"] for q in r], [100 * q["efficiency"] for q in r], color=plot.SERIES[i], marker="o", label=s)
        for q in r:
            e = eff[(s, q["workers"])]
            higher = all(e >= v for (s2, w), v in eff.items() if w == q["workers"] and s2 != s)
            ax.annotate(f"{e:.0f}%", (q["workers"], e), xytext=(0, 8 if higher else -15), textcoords="offset points", ha="center", fontsize=9, color=plot.INK2)
    plot.workers_axis(ax, ws)
    plot.fast_core_mark(ax, ws)
    ax.set_ylim(0, 115)
    ax.set_ylabel("efficiency (%)")
    ax.legend(loc="lower left")
    plot.footer(fig, d, note)
    plot.save(fig, folder / "S3_efficiency.png")


def summary(d):
    rows = stats(d)
    if not rows:
        return "Not run yet."
    busy = cores(d)
    out = ["| suppliers | workers | time (mean) | fastest–slowest | speed-up | efficiency | cores busy | runs |", "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for r in rows:
        c = busy.get((r["set"], r["workers"]))
        out.append(f"| {r['set']} | {r['workers']} | {r['mean']:.1f} s | {r['lo']:.1f}–{r['hi']:.1f} s | {r['speedup']:.2f}x | {100 * r['efficiency']:.0f}% | "
                   f"{c:.1f} | {r['runs']} |" if c else f"| {r['set']} | {r['workers']} | {r['mean']:.1f} s | {r['lo']:.1f}–{r['hi']:.1f} s | {r['speedup']:.2f}x | "
                   f"{100 * r['efficiency']:.0f}% | – | {r['runs']} |")
    fp, f1 = {}, {}
    for m in d["measurements"]:
        if "fingerprint" in m:
            fp.setdefault(m["spec"]["set"], set()).add(m["fingerprint"])
            f1.setdefault(m["spec"]["set"], set()).add(m["score"]["f1"])
    out.append("")
    for s in fp:
        same = "the same result" if len(fp[s]) == 1 else f"{len(fp[s])} different results"
        out.append(f"- {s}: every run and worker count gave {same} (hotel F1 {', '.join(f'{x:.4f}' for x in sorted(f1[s]))}).")
    bad = [m for m in d["measurements"] if "error" in m or "skipped" in m]
    if bad:
        out.append(f"- {len(bad)} measurements failed or were skipped: " + "; ".join(f"{m['spec']} {m.get('error') or m.get('skipped')}" for m in bad[:5]))
    return "\n".join(out)


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
