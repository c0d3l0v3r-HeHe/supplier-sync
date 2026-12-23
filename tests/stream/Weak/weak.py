"""
Test 4. More workers, more stream: does the delay stay flat?     python3 tests/stream/Weak/weak.py [--quick]

300 changes per second for every worker (the normal mix): 1 worker gets 300/s, 16 get 4,800/s, from supplier S0. If the system scales,
the delay stays about the same whatever the number of workers.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, measure as run_point, ok, steady_spec   # noqa: E402

NAME, FOLDER = "weak", HERE


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], workers=[1, 4, 16] if quick else [1, 2, 4, 8, 16], per_worker=300, step_s=6 if quick else 30)


def prepare(p):
    SESSION.main(p["H"])


def measurements(p):
    for w in p["workers"]:
        yield steady_spec(f"{w} worker{'s' if w > 1 else ''} at {w * p['per_worker']:,}/s", "S0", w * p["per_worker"], p["step_s"], workers=w)


def measure(spec):
    return run_point(spec)


def figures(data, folder):
    ms = sorted(ok(data), key=lambda m: m["workers"])
    if not ms:
        return plot.nothing(folder / "W1_backlog_over_time.png", "Backlog over time", "not measured")
    per = data["plan"]["per_worker"]
    fig, ax = plot.new("How old the oldest unsaved change is, over each run",
                       f"{per} changes per second per worker, from supplier S0; flat lines mean TBO keeps up")
    cols = plot.ramp(len(ms))
    for m, c in zip(ms, cols):
        t, y = m["series"]["t"], m["series"]["oldest_s"]
        ax.plot(t, y, color=c, lw=1.6, label=f"{m['workers']} worker{'s' if m['workers'] > 1 else ''} · {m['spec']['rate']:,}/s")
    ax.set_xlabel("seconds since the supplier started")
    ax.set_ylabel("age of the oldest unsaved change")
    ax.set_xlim(left=0)
    ax.set_ylim(0, max(max(m["series"]["oldest_s"]) for m in ms) * 1.25 or 1)
    ax.yaxis.set_major_formatter(plot.FuncFormatter(lambda v, _: plot.seconds(v) if v > 0 else "0"))
    ax.legend(loc="upper right", fontsize=10)
    plot.footer(fig, data)
    plot.save(fig, folder / "W1_backlog_over_time.png")

    fig, ax = plot.new("Delay as workers and stream grow together", f"{per} changes per second per worker; dashed: the delay with 1 worker")
    ws = [m["workers"] for m in ms]
    ends = []
    for key, lab, col in (("median_s", "median", plot.BLUE), ("p95_s", "95%", plot.ORANGE)):
        ys = [max(m["delay"].get(key, 0), 1e-3) for m in ms]
        ax.plot(ws, ys, marker="o", color=col)
        ax.axhline(ys[0], color=col, ls="--", lw=1.2, alpha=0.7)
        ends.append((ys[-1], lab))
    plot.log_x(ax, ws)
    plot.delay_axis(ax, [m["delay"].get(k) for m in ms for k in ("median_s", "p95_s")])
    plot.fast_core_mark(ax, ws)
    ax.set_xlim(right=max(ws) * 1.6)
    plot.end_labels(ax, ws[-1], [e[0] for e in ends], [e[1] for e in ends])
    ax.set_xlabel("workers (and 300 changes per second each)")
    ax.set_ylabel("delay")
    plot.footer(fig, data)
    plot.save(fig, folder / "W2_delay_vs_workers.png")


def summary(data):
    ms = sorted(ok(data), key=lambda m: m["workers"])
    if not ms:
        return ["- not measured"]
    out = ["| workers | changes/s | median | 95% | oldest unsaved at the end | keeps up |", "|---:|---:|---:|---:|---:|:---:|"]
    for m in ms:
        d = m["delay"]
        out.append(f"| {m['workers']} | {m['spec']['rate']:,} | {plot.seconds(d.get('median_s', 0))} | {plot.seconds(d.get('p95_s', 0))} | "
                   f"{plot.seconds(m.get('backlog_at_release_end_s') or 0)} | {'yes' if m.get('keeps_up') else 'no'} |")
    return out


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
