"""
Test 1. How fast can one supplier stream?     python3 tests/stream/Rate/rate.py [--quick]

Supplier S0 streams the normal mix (80% prices, 20% hotel changes) to 16 workers, at 50 changes per second, then faster step by step,
until TBO stops keeping up (the delay keeps growing). For every step: the delay of every change (median, 95%, worst), how many changes
the ingestor sent to Kafka at a time (its group size: whatever has arrived, up to 1,000), and the ingestor's CPU.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, runner   # noqa: E402
from common.session import SESSION   # noqa: E402
from common.suite import H_MAIN, measure as run_point, ok, steady_spec   # noqa: E402

NAME, FOLDER = "rate", HERE
STATE = {"stop": False}


def plan(quick=False):
    return dict(H=H_MAIN["quick" if quick else "full"], rates=[100, 1000, 4000] if quick else [50, 100, 200, 500, 1000, 2000, 4000, 8000, 16000],
                step_s=6 if quick else 30, hotel_share=0.2)


def prepare(p):
    SESSION.main(p["H"])
    STATE["stop"] = False


def measurements(p):
    for r in p["rates"]:
        if STATE["stop"]:
            return
        yield steady_spec(f"{r}/s", "S0", r, p["step_s"], hotel_share=p["hotel_share"])


def measure(spec):
    m = run_point(spec)
    if m.get("keeps_up") is False:
        STATE["stop"] = True                       # the next steps would only fall further behind
    else:
        SESSION.max_steady = max(SESSION.__dict__.get("max_steady") or 0, spec["rate"])
    return m


def limit(ms):
    good = [m["spec"]["rate"] for m in ms if m.get("keeps_up")]
    bad = [m["spec"]["rate"] for m in ms if m.get("keeps_up") is False]
    return (max(good) if good else None), (min(bad) if bad else None)


def figures(data, folder):
    ms = sorted(ok(data), key=lambda m: m["spec"]["rate"])
    if not ms:
        return plot.nothing(folder / "R1_delay_vs_rate.png", "Delay vs rate", "not measured")
    rates = [m["spec"]["rate"] for m in ms]
    good, bad = limit(ms)
    fig, ax = plot.new("Delay of every change as one supplier streams faster",
                       "Supplier S0, 80% price / 20% hotel changes, 16 workers. Each step "
                       f"{ms[0]['spec']['release_s']:g} s. Delay: made at the supplier to saved in TBO.")
    ends = []
    for key, lab, col in (("median_s", "median", plot.BLUE), ("p95_s", "95%", plot.ORANGE), ("worst_s", "worst", plot.AQUA)):
        ys = [max(m["delay"].get(key, 0), 1e-3) for m in ms]
        ax.plot(rates, ys, marker="o", color=col)
        ends.append((ys[-1], lab))
    if good:
        ax.axvline(good, color=plot.REF, ls="--", lw=1.5)
        ax.text(good, 0.97, f"keeps up to {good:,}/s " + (f"\nfalls behind at {bad:,}/s " if bad else ""), transform=ax.get_xaxis_transform(),
                va="top", ha="right", fontsize=10, color=plot.INK2)
    plot.log_x(ax, rates)
    plot.delay_axis(ax, [m["delay"].get(k) for m in ms for k in ("median_s", "worst_s")])
    ax.set_xlabel("changes per second from the supplier")
    ax.set_ylabel("delay")
    ax.set_xlim(right=max(rates) * 1.9)
    plot.end_labels(ax, rates[-1], [e[0] for e in ends], [e[1] for e in ends])
    plot.footer(fig, data)
    plot.save(fig, folder / "R1_delay_vs_rate.png")

    fig, ax = plot.new("The ingestor sends bigger groups as the rate rises",
                       "Changes the ingestor puts into Kafka at a time (what has arrived since the last group, at most 1,000)")
    gs = [m.get("group_size") or 0 for m in ms]
    ax.plot(rates, gs, marker="o", color=plot.BLUE)
    for r, g in zip(rates, gs):
        plot.label(ax, r, g, f"{g:,.1f}", dx=0, dy=12, ha="center")
    ax.axhline(1000, color=plot.REF, ls="--", lw=1.5)
    ax.text(rates[0], 1000, " most per group: 1,000", va="bottom", fontsize=10, color=plot.INK2)
    plot.log_x(ax, rates)
    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(plot.FuncFormatter(lambda v, _: f"{v:g}"))
    ax.set_xlabel("changes per second from the supplier")
    ax.set_ylabel("changes per group")
    plot.footer(fig, data)
    plot.save(fig, folder / "R2_group_size_vs_rate.png")

    fig, (ax, bx) = plot.plt.subplots(2, 1, figsize=(8.5, 6.6), sharex=True, gridspec_kw=dict(height_ratios=[2, 1]))
    fig.suptitle("What TBO saved against what the supplier sent", x=0.01, ha="left", fontweight="bold", fontsize=15, y=0.985)
    fig.text(0.01, 0.94, "Top: changes saved per second while the supplier was sending (on the dashed line TBO keeps exactly up). "
             "Bottom: the ingestor's CPU (one Python process: one core at most).", color=plot.INK2, fontsize=11, va="top", wrap=True)
    fig.head = 0.12
    saved = [m["saved_per_s_during_release"] for m in ms]
    ax.plot(rates, rates, color=plot.REF, ls="--", lw=1.5)
    ax.plot(rates, saved, marker="o", color=plot.BLUE)
    ax.set_yscale("log")
    plot.count_axis(ax, log=True)
    ax.set_ylabel("saved per second")
    cpu = [m["usage"]["ingestor"]["cpu_pct"] for m in ms]
    bx.plot(rates, cpu, marker="o", color=plot.ORANGE)
    bx.axhline(100, color=plot.CRITICAL, ls="--", lw=1.2)
    bx.text(rates[0], 100, " one core", va="bottom", fontsize=9.5, color=plot.INK2)
    bx.set_ylim(0, max(115, max(cpu) * 1.15))
    bx.set_ylabel("ingestor, % of a core")
    plot.log_x(bx, rates)
    bx.set_xlabel("changes per second from the supplier")
    plot.footer(fig, data)
    plot.save(fig, folder / "R3_saved_vs_sent.png")


def summary(data):
    ms = sorted(ok(data), key=lambda m: m["spec"]["rate"])
    if not ms:
        return ["- not measured"]
    good, bad = limit(ms)
    out = [f"- Keeps up with **{good:,} changes/s** from one supplier" + (f"; falls behind at {bad:,}/s." if bad else " (the highest rate tried).") if good
           else "- Did not keep up even at the lowest rate."]
    out.append("")
    out.append("| changes/s | median | 95% | worst | keeps up | group size | ingestor CPU |")
    out.append("|---:|---:|---:|---:|:---:|---:|---:|")
    for m in ms:
        d = m["delay"]
        out.append(f"| {m['spec']['rate']:,} | {plot.seconds(d.get('median_s', 0))} | {plot.seconds(d.get('p95_s', 0))} | {plot.seconds(d.get('worst_s', 0))} | "
                   f"{'yes' if m.get('keeps_up') else 'no'} | {m.get('group_size') or 0:,.1f} | {m['usage']['ingestor']['cpu_pct']:.0f}% |")
    return out


if __name__ == "__main__":
    runner.main(sys.modules[__name__])
