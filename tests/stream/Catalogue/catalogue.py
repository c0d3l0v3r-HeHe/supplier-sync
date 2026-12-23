"""
Test 8. Hotel changes with a smaller and a bigger catalogue.     python3 tests/stream/Catalogue/catalogue.py [--quick]

Only hotel changes (new phone and star rating, so each is matched again; 0.5% remove the hotel), 200 per second, 16 workers, twice:
in the main world (Q and S0, H hotels per city) and in a world with many more hotels per city (QB and SB). A hotel is compared with
the other supplier's hotels in its city, so a bigger city means more to compare. Measured: delay, and worker CPU per hotel change.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, bars, measure as run_point, ok, steady_spec   # noqa: E402

NAME, FOLDER = "catalogue", HERE


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], H_big=150 if quick else 1000, rate=200, step_s=6 if quick else 30)


def prepare(p):
    SESSION.main(p["H"])
    SESSION.big(p["H_big"])


def measurements(p):
    yield steady_spec(f"{p['H']:,} hotels per city", "S0", p["rate"], p["step_s"], hotel_share=1.0, per_city=p["H"],
                      setup_hotels=2 * 16 * p["H_big"])        # the big world is merged before the first measurement
    yield steady_spec(f"{p['H_big']:,} hotels per city", "SB", p["rate"], p["step_s"], hotel_share=1.0, per_city=p["H_big"])


def measure(spec):
    m = run_point(spec)
    m["worker_cpu_ms_per_change"] = round(m["usage"]["worker"]["cpu_pct"] / 100 * m["measured_s"] / max(1, m["changes"]) * 1000, 3)
    return m


def figures(data, folder):
    ms = sorted(ok(data), key=lambda m: m["spec"]["per_city"])
    if not ms:
        return plot.nothing(folder / "C1_delay_by_catalogue.png", "Catalogue size", "not measured")
    groups = [m["spec"]["label"] for m in ms]
    fig, ax = plot.new("Hotel changes in small and big cities", f"Only hotel changes, {data['plan']['rate']} per second, 16 workers; two suppliers list every hotel")
    bars(ax, groups, ["median", "95%"], {"median": {g: m["delay"].get("median_s") for g, m in zip(groups, ms)},
                                         "95%": {g: m["delay"].get("p95_s") for g, m in zip(groups, ms)}})
    ax.set_ylabel("delay")
    plot.footer(fig, data)
    plot.save(fig, folder / "C1_delay_by_catalogue.png")

    fig, ax = plot.new("Worker CPU per hotel change", "CPU milliseconds of all workers together, per hotel change saved")
    bars(ax, groups, ["CPU"], {"CPU": {g: m["worker_cpu_ms_per_change"] for g, m in zip(groups, ms)}}, fmt=lambda v: f"{v:.1f} ms")
    ax.set_ylabel("worker CPU ms per hotel change")
    plot.footer(fig, data)
    plot.save(fig, folder / "C2_worker_cpu_per_change.png")


def summary(data):
    ms = sorted(ok(data), key=lambda m: m["spec"]["per_city"])
    if not ms:
        return ["- not measured"]
    out = ["| hotels per city | median | 95% | keeps up | worker CPU per hotel change |", "|---:|---:|---:|:---:|---:|"]
    for m in ms:
        d = m["delay"]
        out.append(f"| {m['spec']['per_city']:,} | {plot.seconds(d.get('median_s', 0))} | {plot.seconds(d.get('p95_s', 0))} | {'yes' if m.get('keeps_up') else 'no'} | "
                   f"{m['worker_cpu_ms_per_change']:.1f} ms |")
    return out


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
