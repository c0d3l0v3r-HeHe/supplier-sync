"""
Test 2. More suppliers streaming at once.     python3 tests/stream/Suppliers/suppliers.py [--quick]

1, 2, 4 and 8 suppliers stream at the same time, each at the same rate (300 changes per second, the normal mix), to 16 workers. Each
supplier is one more open connection in the one ingestor process. Each level has its own 16 cities, shared out (16/n each), so no two
suppliers ever write to the same partition. Measured: the delay of every change, and the ingestor's CPU (one Python process: at most one core).
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, measure as run_point, ok, part   # noqa: E402

NAME, FOLDER = "suppliers", HERE


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], levels=[1, 4] if quick else [1, 2, 4, 8], rate_each=300, step_s=6 if quick else 30)


def prepare(p):
    SESSION.main(p["H"])
    for n in p["levels"]:
        SESSION.level(n)


def measurements(p):
    setup = 16 * p["H"] * sum(1 for n in p["levels"] if n > 1)     # every level's suppliers are merged before the first measurement
    for i, n in enumerate(p["levels"]):
        codes = SESSION.level_codes(n)
        yield dict(label=f"{n} supplier{'s' if n > 1 else ''}", n=n, parts=[part(c, p["rate_each"], p["step_s"]) for c in codes], workers=16,
                   release_s=p["step_s"], rate=p["rate_each"] * n, setup_hotels=setup if i == 0 else 0)


def measure(spec):
    return run_point(spec)


def figures(data, folder):
    ms = sorted(ok(data), key=lambda m: m["spec"]["n"])
    if not ms:
        return plot.nothing(folder / "SU1_delay_vs_suppliers.png", "Delay vs suppliers", "not measured")
    ns = [m["spec"]["n"] for m in ms]
    each = data["plan"]["rate_each"]
    fig, ax = plot.new("Delay as more suppliers stream at the same time",
                       f"Each supplier {each} changes per second (80% prices / 20% hotels), 16 workers")
    ends = []
    for key, lab, col in (("median_s", "median", plot.BLUE), ("p95_s", "95%", plot.ORANGE), ("worst_s", "worst", plot.AQUA)):
        ys = [max(m["delay"].get(key, 0), 1e-3) for m in ms]
        ax.plot(ns, ys, marker="o", color=col)
        ends.append((ys[-1], lab))
    plot.log_x(ax, ns)
    plot.delay_axis(ax, [m["delay"].get(k) for m in ms for k in ("median_s", "worst_s")])
    ax.set_xlim(right=max(ns) * 1.6)
    plot.end_labels(ax, ns[-1], [e[0] for e in ends], [e[1] for e in ends])
    ax.set_xlabel("suppliers streaming at once")
    ax.set_ylabel("delay")
    plot.footer(fig, data)
    plot.save(fig, folder / "SU1_delay_vs_suppliers.png")

    fig, ax = plot.new("The one ingestor process as suppliers are added",
                       "Its CPU in % of one core (one Python process uses at most one core)")
    cpu = [m["usage"]["ingestor"]["cpu_pct"] for m in ms]
    ax.plot(ns, cpu, marker="o", color=plot.BLUE)
    for n, c in zip(ns, cpu):
        plot.label(ax, n, c, f"{c:.0f}%", dx=0, dy=13, ha="center")
    ax.axhline(100, color=plot.CRITICAL, ls="--", lw=1.5)
    ax.text(ns[0], 100, " one core", va="bottom", fontsize=10, color=plot.INK2)
    plot.log_x(ax, ns)
    ax.set_xticklabels([f"{n}\n{n * each:,}/s in all" for n in ns])
    ax.set_ylim(0, max(110, max(cpu) * 1.2))
    ax.set_xlim(right=max(ns) * 1.5)
    ax.set_xlabel("suppliers streaming at once")
    ax.set_ylabel("% of one core")
    plot.footer(fig, data)
    plot.save(fig, folder / "SU2_ingestor_cpu.png")


def summary(data):
    ms = sorted(ok(data), key=lambda m: m["spec"]["n"])
    out = ["| suppliers | changes/s in all | median | 95% | keeps up | ingestor CPU |", "|---:|---:|---:|---:|:---:|---:|"]
    for m in ms:
        d = m["delay"]
        out.append(f"| {m['spec']['n']} | {m['spec']['rate']:,} | {plot.seconds(d.get('median_s', 0))} | {plot.seconds(d.get('p95_s', 0))} | "
                   f"{'yes' if m.get('keeps_up') else 'no'} | {m['usage']['ingestor']['cpu_pct']:.0f}% of a core |")
    return out if ms else ["- not measured"]


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
