"""
Test 6. Every change in one city.     python3 tests/stream/Skew/skew.py [--quick]

The same rate from supplier S0 to 16 workers, twice: spread over its 16 cities (16 partitions, so 16 workers share it), and all in one
city (one partition, so one worker does everything and the other 15 wait). Rate: half the most one supplier kept up with in the rate
test of the same session (else 1,000 per second). Measured: the delay, and each worker's CPU.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, bars, max_steady, measure as run_point, ok, steady_spec   # noqa: E402

NAME, FOLDER = "skew", HERE


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], step_s=6 if quick else 30, rate=None)


def prepare(p):
    SESSION.main(p["H"])


def measurements(p):
    r = p.get("rate") or (int(0.5 * max_steady()) if max_steady() else 1000)
    yield steady_spec("16 cities", "S0", r, p["step_s"], cities=None, spread=16)
    yield steady_spec("one city", "S0", r, p["step_s"], cities=[0], spread=1)


def measure(spec):
    return run_point(spec)


def figures(data, folder):
    ms = sorted(ok(data), key=lambda m: -m["spec"]["spread"])
    if not ms:
        return plot.nothing(folder / "SK1_delay_one_city.png", "One city vs 16", "not measured")
    groups = [m["spec"]["label"] for m in ms]
    rate = ms[0]["spec"]["rate"]
    fig, ax = plot.new("All changes in one city: one worker does all the work", f"Supplier S0, {rate:,} changes per second, 16 workers")
    vals = {"median": {g: m["delay"].get("median_s") for g, m in zip(groups, ms)}, "95%": {g: m["delay"].get("p95_s") for g, m in zip(groups, ms)}}
    bars(ax, groups, ["median", "95%"], vals)
    ax.set_ylabel("delay")
    plot.footer(fig, data)
    plot.save(fig, folder / "SK1_delay_one_city.png")

    fig, axes = plot.new("CPU of each worker", "In % of one core while the supplier was sending, busiest first", w=10, h=4.8, ncols=len(ms))
    axes = axes if len(ms) > 1 else [axes]
    top = max(max(m["usage"]["worker"]["per_container_pct"] or [1]) for m in ms) * 1.2
    for ax, m in zip(axes, ms):
        v = sorted(m["usage"]["worker"]["per_container_pct"], reverse=True)
        ax.bar(range(1, len(v) + 1), v, color=plot.BLUE, width=0.75, zorder=2)
        ax.set_title(m["spec"]["label"], loc="left", fontsize=12, color=plot.INK2)
        ax.set_ylim(0, top)
        ax.set_xlabel("worker (busiest first)")
        ax.grid(axis="x", visible=False)
    axes[0].set_ylabel("% of one core")
    plot.footer(fig, data)
    plot.save(fig, folder / "SK2_worker_cpu.png")


def summary(data):
    ms = sorted(ok(data), key=lambda m: -m["spec"]["spread"])
    if not ms:
        return ["- not measured"]
    out = [f"Rate: {ms[0]['spec']['rate']:,} changes per second.", "", "| changes in | median | 95% | keeps up | busiest worker | others (mean) |",
           "|---|---:|---:|:---:|---:|---:|"]
    for m in ms:
        d, v = m["delay"], sorted(m["usage"]["worker"]["per_container_pct"], reverse=True) or [0]
        rest = sum(v[1:]) / max(1, len(v) - 1)
        out.append(f"| {m['spec']['label']} | {plot.seconds(d.get('median_s', 0))} | {plot.seconds(d.get('p95_s', 0))} | {'yes' if m.get('keeps_up') else 'no'} | "
                   f"{v[0]:.0f}% | {rest:.0f}% |")
    return out


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
