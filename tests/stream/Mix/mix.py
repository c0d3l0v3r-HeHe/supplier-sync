"""
Test 5. Prices against hotel changes.     python3 tests/stream/Mix/mix.py [--quick]

The same rate from supplier S0 to 16 workers, three times: all price changes; the normal 80% prices / 20% hotel changes; half and half.
A hotel change (new phone and star rating) is matched again against the other supplier's hotels in its city, so it costs more.
Rate: half the most one supplier kept up with in the rate test of the same session (else 1,000 per second).
Measured: the delay of every change, and the workers' CPU time per 1,000 changes.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, bars, max_steady, measure as run_point, ok, steady_spec   # noqa: E402

NAME, FOLDER = "mix", HERE
NAMES = {0.0: "all prices", 0.2: "80% prices / 20% hotels", 0.5: "50% / 50%"}


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], shares=[0.0, 0.2, 0.5], step_s=6 if quick else 30, rate=None)


def prepare(p):
    SESSION.main(p["H"])


def measurements(p):
    r = p.get("rate") or (int(0.5 * max_steady()) if max_steady() else 1000)
    for s in p["shares"]:
        yield steady_spec(NAMES.get(s, f"{s:.0%} hotels"), "S0", r, p["step_s"], hotel_share=s, share=s)


def measure(spec):
    m = run_point(spec)
    w = m["usage"]["worker"]
    m["worker_cpu_s_per_1000"] = round(w["cpu_pct"] / 100 * m["measured_s"] / max(1, m["changes"]) * 1000, 3)
    return m


def figures(data, folder):
    ms = sorted(ok(data), key=lambda m: m["spec"]["share"])
    if not ms:
        return plot.nothing(folder / "M1_delay_by_mix.png", "Delay by mix", "not measured")
    groups = [m["spec"]["label"] for m in ms]
    rate = ms[0]["spec"]["rate"]
    fig, ax = plot.new("Delay by mix of changes", f"Supplier S0, {rate:,} changes per second, 16 workers")
    vals = {"median": {g: m["delay"].get("median_s") for g, m in zip(groups, ms)}, "95%": {g: m["delay"].get("p95_s") for g, m in zip(groups, ms)}}
    bars(ax, groups, ["median", "95%"], vals)
    ax.set_ylabel("delay")
    plot.footer(fig, data)
    plot.save(fig, folder / "M1_delay_by_mix.png")

    fig, ax = plot.new("What the workers spend per 1,000 changes", "CPU seconds of all workers together, per 1,000 changes saved")
    bars(ax, groups, ["CPU"], {"CPU": {g: m["worker_cpu_s_per_1000"] for g, m in zip(groups, ms)}}, fmt=lambda v: f"{v:.2f} s")
    ax.set_ylabel("worker CPU seconds per 1,000 changes")
    plot.footer(fig, data)
    plot.save(fig, folder / "M2_worker_cpu_by_mix.png")


def summary(data):
    ms = sorted(ok(data), key=lambda m: m["spec"]["share"])
    if not ms:
        return ["- not measured"]
    out = [f"Rate: {ms[0]['spec']['rate']:,} changes per second.", "", "| mix | median | 95% | keeps up | worker CPU per 1,000 changes |", "|---|---:|---:|:---:|---:|"]
    for m in ms:
        d = m["delay"]
        out.append(f"| {m['spec']['label']} | {plot.seconds(d.get('median_s', 0))} | {plot.seconds(d.get('p95_s', 0))} | {'yes' if m.get('keeps_up') else 'no'} | "
                   f"{m['worker_cpu_s_per_1000']:.2f} s |")
    return out


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
