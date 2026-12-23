"""
Test 7. A burst.     python3 tests/stream/Burst/burst.py [--quick]

Supplier S0 streams a steady 500 changes per second, then releases 20,000 changes at one instant (as after a big price update), then
steady again. Measured: the highest delay and backlog, how long TBO takes to be back to normal, and how many changes sat between the
supplier and Kafka (sent by the supplier, not yet in Kafka: the ingestor's queue of at most 5,000, its current group, and the network
buffers; when the queue is full the ingestor stops reading and the supplier has to wait).
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import numpy as np   # noqa: E402

from common import gen, plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, measure as run_point, ok   # noqa: E402

NAME, FOLDER = "burst", HERE


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], rate=500, before_s=5 if quick else 20, burst=5000 if quick else 20000,
                after_s=10 if quick else 40)


def prepare(p):
    SESSION.main(p["H"])


def measurements(p):
    at = gen.burst(p["rate"], p["before_s"], p["burst"], p["after_s"])
    yield dict(label=f"{p['burst']:,} at once", parts=[dict(code="S0", at=at, hotel_share=0.2)], workers=16, release_s=at[-1],
               rate=len(at) / at[-1], burst_at=p["before_s"], cap_s=max(60.0, p["after_s"]))


def measure(spec):
    m = run_point(spec)
    s = m["series"]
    t, b = np.asarray(s["t"]), np.asarray(s["behind"])
    calm = b[(t > 1) & (t < spec["burst_at"])]
    normal = float(np.percentile(calm, 95)) * 2 + 50 if len(calm) else 100.0
    after = (t > spec["burst_at"]) & (b <= normal)
    later = t[after & (t > spec["burst_at"] + 0.2)]
    m["recovery_s"] = round(float(later[0] - spec["burst_at"]), 2) if len(later) else None
    m["normal_backlog"] = round(normal, 1)
    m["most_in_ingestor"] = max((x for _, x in s["in_ingestor"]), default=None)
    return m


def figures(data, folder):
    ms = ok(data)
    if not ms:
        return plot.nothing(folder / "B1_burst_timeline.png", "Burst", "not measured")
    m = ms[0]
    s, sp = m["series"], m["spec"]
    fig, ax = plot.new(f"{sp['label']}: how far behind TBO falls, and for how long",
                       f"Supplier S0, steady {data['plan']['rate']} changes per second around the burst, 16 workers")
    ax.plot(s["t"], s["behind"], color=plot.BLUE, label="made, not yet in TBO")
    if s.get("in_ingestor"):
        ax.plot([a for a, _ in s["in_ingestor"]], [b for _, b in s["in_ingestor"]], color=plot.ORANGE, label="sent by the supplier, not yet in Kafka")
    ax.axvline(sp["burst_at"], color=plot.REF, ls="--", lw=1.5)
    ax.text(sp["burst_at"], 1.01, "burst", transform=ax.get_xaxis_transform(), va="bottom", ha="center", fontsize=10, color=plot.INK2)
    ax.axhline(5000, color=plot.REF, ls=":", lw=1.2)
    ax.text(max(s["t"]), 5000, "ingestor queue: 5,000 ", ha="right", va="bottom", fontsize=9.5, color=plot.INK2)
    if m.get("recovery_s") is not None:
        ax.axvspan(sp["burst_at"], sp["burst_at"] + m["recovery_s"], color=plot.BAND, zorder=0, lw=0)
        plot.label(ax, sp["burst_at"] + m["recovery_s"], max(s["behind"]) * 0.6, f"back to normal after {m['recovery_s']:g} s")
    ax.set_xlabel("seconds since the supplier started")
    ax.set_ylabel("changes")
    ax.set_ylim(bottom=0)
    plot.count_axis(ax)
    ax.legend(loc="upper right", bbox_to_anchor=(0.99, 0.98))
    plot.footer(fig, data)
    plot.save(fig, folder / "B1_burst_timeline.png")

    fig, ax = plot.new("Age of the oldest unsaved change around the burst", "How long the oldest change still on its way to TBO has waited")
    ax.plot(s["t"], s["oldest_s"], color=plot.BLUE)
    ax.axvline(sp["burst_at"], color=plot.REF, ls="--", lw=1.5)
    peak = int(np.argmax(s["oldest_s"]))
    plot.label(ax, s["t"][peak], s["oldest_s"][peak], f"at most {plot.seconds(s['oldest_s'][peak])}")
    ax.set_xlabel("seconds since the supplier started")
    ax.set_ylabel("seconds")
    ax.set_ylim(bottom=0)
    plot.footer(fig, data)
    plot.save(fig, folder / "B2_oldest_unsaved.png")


def summary(data):
    ms = ok(data)
    if not ms:
        return ["- not measured"]
    m = ms[0]
    d = m["delay"]
    return [f"- {m['spec']['label']} on top of {data['plan']['rate']} per second: at most **{m['most_behind_changes']:,} changes** behind, the oldest "
            f"waited **{plot.seconds(m['most_behind_s'])}**; back to normal after **{m['recovery_s']} s**" if m.get("recovery_s") is not None else
            f"- {m['spec']['label']}: did not get back to normal within the measurement",
            f"- Delays over the whole run: median {plot.seconds(d.get('median_s', 0))}, 95% {plot.seconds(d.get('p95_s', 0))}, worst {plot.seconds(d.get('worst_s', 0))}",
            f"- Most changes between the supplier and Kafka at once: {m.get('most_in_ingestor')}"]


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
