"""
Test 3. The same stream, more workers.     python3 tests/stream/Strong/strong.py [--quick]

Supplier S0 streams one fixed rate (the normal mix) while 1, 2, 4, 8, 16 and 20 workers save it. The rate: 80% of the most one supplier
kept up with in the rate test of the same session (else 2,000 per second). Fewer workers may fall behind: then the changes they saved
per second is what they can do. 20 workers shows that past 16 (the number of partitions) the extra ones get nothing to do.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, max_steady, measure as run_point, ok, steady_spec   # noqa: E402

NAME, FOLDER = "strong", HERE
DEFAULT_RATE = 2000


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], workers=[1, 4, 16] if quick else [1, 2, 4, 8, 16, 20], step_s=6 if quick else 30,
                rate=None)


def prepare(p):
    SESSION.main(p["H"])


def rate_of(p):
    return p.get("rate") or (int(0.8 * max_steady()) if max_steady() else DEFAULT_RATE)


def measurements(p):
    r = rate_of(p)
    for w in p["workers"]:
        yield steady_spec(f"{w} worker{'s' if w > 1 else ''} at {r:,}/s", "S0", r, p["step_s"], workers=w)


def measure(spec):
    m = run_point(spec)
    m["idle_workers"] = sum(1 for x in m["usage"]["worker"]["per_container_pct"] if x < 1.0)
    return m


def figures(data, folder):
    ms = sorted(ok(data), key=lambda m: m["workers"])
    if not ms:
        return plot.nothing(folder / "ST1_saved_vs_workers.png", "Saved per second vs workers", "not measured")
    ws = [m["workers"] for m in ms]
    rate = ms[0]["spec"]["rate"]
    fig, ax = plot.new("Changes saved per second as workers are added",
                       f"Supplier S0 streams {rate:,} changes per second (80% prices / 20% hotels); hollow: fell behind")
    saved = [m["saved_per_s_during_release"] for m in ms]
    ax.axhline(rate, color=plot.REF, ls="--", lw=1.5)
    ax.text(ws[0], rate, f" sent: {rate:,}/s", va="bottom", fontsize=10, color=plot.INK2)
    ax.plot(ws, saved, color=plot.BLUE)
    for w, s, m in zip(ws, saved, ms):
        ax.plot([w], [s], marker="o", color=plot.BLUE, mfc=plot.BLUE if m.get("keeps_up") else "white", mew=2)
        if w > 16:
            plot.label(ax, w, s, f"{m['idle_workers']} idle", dx=0, dy=14, ha="center")
        else:
            plot.label(ax, w, s, f"{s:,.0f}", dx=0, dy=-15, ha="center")
    plot.log_x(ax, ws)
    plot.fast_core_mark(ax, ws)
    ax.set_ylim(0, max(rate, max(saved)) * 1.2)
    plot.count_axis(ax)
    ax.set_xlabel("workers")
    ax.set_ylabel("changes saved per second")
    plot.footer(fig, data)
    plot.save(fig, folder / "ST1_saved_vs_workers.png")

    fig, ax = plot.new("Delay as workers are added", f"The same stream, {rate:,} changes per second; hollow: fell behind (its delay kept growing)")
    ends = []
    for key, lab, col in (("median_s", "median", plot.BLUE), ("p95_s", "95%", plot.ORANGE)):
        ys = [max(m["delay"].get(key, 0), 1e-3) for m in ms]
        ax.plot(ws, ys, color=col)
        for w, y, m in zip(ws, ys, ms):
            ax.plot([w], [y], marker="o", color=col, mfc=col if m.get("keeps_up") else "white", mew=2)
        ends.append((ys[-1], lab))
    plot.log_x(ax, ws)
    plot.delay_axis(ax, [m["delay"].get(k) for m in ms for k in ("median_s", "p95_s")])
    plot.fast_core_mark(ax, ws, top=True)
    plot.end_labels(ax, ws[-1], [e[0] for e in ends], [e[1] for e in ends])
    ax.set_xlabel("workers")
    ax.set_ylabel("delay")
    plot.footer(fig, data)
    plot.save(fig, folder / "ST2_delay_vs_workers.png")


def summary(data):
    ms = sorted(ok(data), key=lambda m: m["workers"])
    if not ms:
        return ["- not measured"]
    out = [f"Rate: {ms[0]['spec']['rate']:,} changes per second.", "", "| workers | saved/s | median | 95% | keeps up | idle workers |",
           "|---:|---:|---:|---:|:---:|---:|"]
    for m in ms:
        d = m["delay"]
        out.append(f"| {m['workers']} | {m['saved_per_s_during_release']:,.0f} | {plot.seconds(d.get('median_s', 0))} | {plot.seconds(d.get('p95_s', 0))} | "
                   f"{'yes' if m.get('keeps_up') else 'no'} | {m['idle_workers']} |")
    return out


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
