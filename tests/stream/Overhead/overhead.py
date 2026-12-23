"""
Test 0. Does watching cost anything, and is the test supplier fast enough?     python3 tests/stream/Overhead/overhead.py [--quick]

  supplier check  the load suppliers' server alone hands out N changes, all released at once, to one reader in its own process:
                  it must manage at least 3 x the highest rate the rate test tries
  1 s vs 100 ms   the same measurement twice (supplier S0, 500 price changes per second, 16 workers), once checked every second and once
                  every 100 ms: throughput and delays must agree, and the checking's own CPU is reported
  exact           in the 100 ms run, TBO's own saved time of every price change whose offer changed once (offer.updated_at) against the
                  sampled one: how far off the sampled delays are
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import numpy as np   # noqa: E402

from common import plot, runner, system   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, measure as run_point, ok, steady_spec   # noqa: E402

NAME, FOLDER = "overhead", HERE


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], rate=500, step_s=6 if quick else 20, check_n=20000 if quick else 100000)


def prepare(p):
    SESSION.main(p["H"])


def measurements(p):
    yield dict(label="supplier check", kind="selftest", n=p["check_n"], release_s=p["check_n"] / 20000, rate=0, workers=system.STATE["workers"] or 16)
    for every in (1.0, 0.1):
        yield steady_spec(f"checked every {every:g} s", "S0", p["rate"], p["step_s"], hotel_share=0.0, every=every, exact=True, kind="pair")


def measure(spec):
    if spec["kind"] == "selftest":
        r = system.selftest(spec["n"])
        return dict(selftest=r, changes=r["changes"])
    return run_point(spec)


def figures(data, folder):
    ms = ok(data)
    pair = [m for m in ms if m["spec"].get("kind") == "pair"]
    if len(pair) < 2:
        return plot.nothing(folder / "O1_delays_by_checking.png", "Checking every 1 s vs every 100 ms", "not measured")
    fig, ax = plot.new("Checking every 1 s blurs the delays; 0.1 s comes close",
                       "Supplier S0, price changes; share of changes saved in TBO within a given delay. Exact: TBO's own saved time "
                       "(offer.updated_at) of offers changed once.")
    styles = [("checked every 1 s", plot.ORANGE, "-"), ("checked every 0.1 s", plot.BLUE, "-")]
    q = np.arange(0, 101)
    for m, (lab, col, ls) in zip(sorted(pair, key=lambda m: -m["every_s"]), styles):
        if m.get("delay_quantiles"):
            ax.plot(np.maximum(m["delay_quantiles"], 1e-3), q, color=col, ls=ls, label=f"{lab}: median {plot.seconds(m['delay']['median_s'])}")
    fast = min(pair, key=lambda m: m["every_s"])
    ex = fast.get("exact", {}).get("delay", {})
    if ex.get("n"):
        ax.scatter([max(ex["median_s"], 1e-3), max(ex["p95_s"], 1e-3)], [50, 95], color=plot.AQUA, zorder=4, s=60,
                   label=f"exact (offer.updated_at): median {plot.seconds(ex['median_s'])}, 95% {plot.seconds(ex['p95_s'])}")
    plot.log_x_seconds(ax)
    ax.set_xlabel("delay from made at the supplier to saved in TBO")
    ax.set_ylabel("% of changes")
    ax.set_ylim(0, 101)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), fontsize=10)
    plot.footer(fig, data)
    plot.save(fig, folder / "O1_delays_by_checking.png")

    fig, ax = plot.new("What the checking itself costs", "CPU of the test's checking thread, in % of one core, while the measurement ran")
    labels = [f"every {m['every_s']:g} s" for m in sorted(pair, key=lambda m: -m["every_s"])]
    vals = [m["sampler"]["cpu_pct_of_core"] for m in sorted(pair, key=lambda m: -m["every_s"])]
    b = ax.barh(labels, vals, color=plot.BLUE, height=0.5, zorder=2)
    for r, v, m in zip(b, vals, sorted(pair, key=lambda m: -m["every_s"])):
        ax.annotate(f"{v:.2f}% of a core · {m['sampler']['samples']} checks · TBO saved {m['saved_per_s_during_release']:,.0f}/s",
                    (r.get_width(), r.get_y() + r.get_height() / 2), xytext=(6, 0), textcoords="offset points", va="center", fontsize=10)
    ax.set_xlim(0, max(max(vals) * 4, 1))
    ax.set_xlabel("% of one core")
    ax.grid(axis="y", visible=False)
    plot.footer(fig, data)
    plot.save(fig, folder / "O2_checking_cost.png")


def summary(data):
    ms = ok(data)
    out = []
    st = next((m["selftest"] for m in ms if "selftest" in m), None)
    if st:
        out.append(f"- Supplier check: the test server alone handed out **{st['per_s']:,.0f} changes/s** ({st['changes']:,} in {st['seconds']} s).")
    for m in sorted([m for m in ms if m["spec"].get("kind") == "pair"], key=lambda m: -m["every_s"]):
        d, e = m["delay"], m.get("exact", {})
        out.append(f"- Checked every {m['every_s']:g} s: median {plot.seconds(d.get('median_s', 0))}, 95% {plot.seconds(d.get('p95_s', 0))}, "
                   f"TBO saved {m['saved_per_s_during_release']:,.0f}/s; checking used {m['sampler']['cpu_pct_of_core']:.2f}% of a core"
                   + (f"; sampled minus exact: median {plot.seconds(abs(e['sampled_minus_exact'].get('median_s', 0)))}" if e.get("sampled_minus_exact", {}).get("n") else ""))
    return out


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
