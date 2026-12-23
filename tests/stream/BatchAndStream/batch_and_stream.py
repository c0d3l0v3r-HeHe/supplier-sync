"""
Test 10. A supplier that sends the same changes through batch and stream (like supplier C).     python3 tests/stream/BatchAndStream/batch_and_stream.py [--quick]

Supplier SC offers one change log through both feeds; the ingestor reads both, so every change reaches the workers twice (stream at once,
batch at its next pull, every 5 s). Each must be saved once: the second copy has the same version and is ignored. Checked with TBO's own
saved time of every offer changed once (offer.updated_at): it must be the time of the first copy, not the second. Price changes only,
500 per second, 16 workers.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, bars, measure as run_point, ok, steady_spec   # noqa: E402

NAME, FOLDER = "batch_and_stream", HERE


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], rate=500, step_s=6 if quick else 20)


def prepare(p):
    SESSION.main(p["H"])
    SESSION.sc()


def measurements(p):
    yield steady_spec("batch and stream", "SC", p["rate"], p["step_s"], hotel_share=0.0, exact=True, setup_hotels=16 * p["H"])


def measure(spec):
    return run_point(spec)


def figures(data, folder):
    ms = ok(data)
    if not ms:
        return plot.nothing(folder / "BS1_delay_by_feed.png", "Batch and stream", "not measured")
    m = ms[0]
    pt = m.get("per_topic", {})
    groups = [g for g in ("stream", "batch") if g in pt] + ["first copy"]
    vals = {"median": {**{g: pt[g]["delay"].get("median_s") for g in groups if g in pt}, "first copy": m["delay"].get("median_s")},
            "95%": {**{g: pt[g]["delay"].get("p95_s") for g in groups if g in pt}, "first copy": m["delay"].get("p95_s")}}
    sc = m.get("exact", {}).get("saved_copy", {})
    fig, ax = plot.new("The same changes through stream and batch", f"Supplier SC, {data['plan']['rate']} price changes per second, 16 workers. "
                       f"Saved from the first copy: {sc.get('first copy', 0):,}; from the second: {sc.get('second copy', 0):,}")
    bars(ax, groups, ["median", "95%"], vals)
    ax.set_ylabel("delay")
    plot.footer(fig, data)
    plot.save(fig, folder / "BS1_delay_by_feed.png")


def summary(data):
    ms = ok(data)
    if not ms:
        return ["- not measured"]
    m = ms[0]
    sc, c = m.get("exact", {}).get("saved_copy", {}), m["correct"]
    pt = m.get("per_topic", {})
    return [f"- {m['changes']:,} changes, each sent through both feeds: TBO equals the supplier: **{'yes' if c['ok'] else 'NO'}**; "
            f"saved from the first copy: **{sc.get('first copy', 0):,}**, from the second: **{sc.get('second copy', 0):,}**, unclear {sc.get('unclear', 0)}",
            f"- Stream copy: median {plot.seconds(pt.get('stream', {}).get('delay', {}).get('median_s', 0))}; batch copy: median "
            f"{plot.seconds(pt.get('batch', {}).get('delay', {}).get('median_s', 0))} (it is pulled every 5 s)"]


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
