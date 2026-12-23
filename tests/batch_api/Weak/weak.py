"""
Test 3, weak scaling: the same work per worker.

LA makes 300 changes per second for every worker (1 worker: 300/s ... 16 workers: 4,800/s), 80% prices / 20% hotel changes, for a
fixed time. How far behind TBO is meanwhile, in seconds (now minus when the oldest change not yet saved was made) and in changes.
The first 15 s are left out of the summary (the feed's first poll). Up to about 5 s is normal: a caught-up batch feed waits 5 s
before it asks again, so the delay saws between 0 and about 5 s. If the system scales, the delay stays about the same for every
worker count.

Figures: W1 delay over time, one line per worker count; W2 delay vs workers.

    python3 tests/batch_api/Weak/weak.py [--quick]
"""
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from common import plot as P   # noqa: E402
from common import results as R   # noqa: E402
from common import suite   # noqa: E402
from common import system as S   # noqa: E402
from common.delay import BATCH_EVERY, growing   # noqa: E402
from common.session import steady   # noqa: E402

NAME = "weak"
FULL = dict(per_worker=300, workers=[1, 2, 4, 8, 16], seconds=120, warm=15, mix="normal")
QUICK = dict(per_worker=300, workers=[1, 2, 4, 8, 16], seconds=20, warm=5, mix="normal")
FIRST_WORKERS = lambda plan: plan["workers"][0]


def run(sess, plan, quick):
    data = R.new(NAME, quick, plan)
    data["session"] = sess.info()
    check = suite("Correct/correct.py")
    data["correct"] = []
    for w in plan["workers"]:
        t = time.time()
        S.scale(w)
        S.settled(sess.world.seq)
        prep = round(time.time() - t, 2)
        rate = plan["per_worker"] * w
        S.log(f"  weak: {w} workers, {rate:,} changes/s for {plan['seconds']} s")
        r = sess.segment(rate * plan["seconds"], plan["mix"], rate=rate, timeout=600, label=f"{w} workers")
        ts, bs = [x["t"] for x in r["series"]], [x["behind_s"] for x in r["series"]]
        r.update(workers=w, prep_s=prep, steady=steady(r["series"], plan["warm"], plan["seconds"]))
        r["growing"], r["growth_s_per_s"] = growing(ts, bs, plan["warm"], plan["seconds"])
        r["catch_up_s"] = None if r.get("saved_s") is None else round(r["saved_s"] - plan["seconds"], 2)
        data["points"].append(r)
        data["correct"].append(dict(check.verify(sess.world, f"weak {w} workers"), test=NAME))
        S.log(f"    behind: median {r['steady'].get('median_s')} s, 95% {r['steady'].get('p95_s')} s, worst {r['steady'].get('worst_s')} s"
              f"{' — GROWING' if r['growing'] else ''}")
        R.save(data)
        if S.DEADLINE["at"] and time.time() > S.DEADLINE["at"]:
            data["stopped"] = "time budget used up"
            break
    R.save(data)
    return data


def plot(data, out):
    pts = sorted([p for p in (data or {}).get("points", []) if p.get("steady")], key=lambda p: p["workers"])
    if not pts:
        for n in ("W1_delay_over_time", "W2_delay_vs_workers"):
            P.nothing(out / f"{n}.png", "Weak scaling", "not measured")
        return
    st = data["settings"]
    note = f"{st['per_worker']} changes/s per worker for {st['seconds']} s, 80% prices / 20% hotel changes"

    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(len(pts), 1, figsize=(9.5, 1.55 * len(pts) + 2.2), sharex=True, sharey=True, squeeze=False)
    axes = [a[0] for a in axes]
    fig._head = [fig.text(0.01, 0.99, "How far behind TBO is while changes keep coming", fontweight="bold", fontsize=15, va="top", ha="left")]
    fig.canvas.draw()
    y = fig._head[0].get_window_extent().y0 / fig.bbox.height - 0.01
    fig._head.append(fig.text(0.01, y, "How old the oldest change not yet saved in TBO is, one panel per worker count. Dashed: the batch feed asks "
                              "every 5 s, so up to about 5 s is normal. Shaded: the first poll, not counted.", color=P.INK2, fontsize=11, va="top", ha="left", wrap=True))
    top = max([x["behind_s"] for p in pts for x in p["series"] if 0 <= x["t"] <= st["seconds"]] + [BATCH_EVERY]) * 1.15
    for ax, p in zip(axes, pts):
        xs = [x["t"] for x in p["series"] if 0 <= x["t"] <= st["seconds"]]
        ys = [x["behind_s"] for x in p["series"] if 0 <= x["t"] <= st["seconds"]]
        ax.plot(xs, ys, color=P.BAD if p.get("growing") else P.BLUE, lw=1.4)
        ax.axhline(BATCH_EVERY, color=P.REF, ls="--", lw=1.2)
        ax.axvspan(0, st["warm"], color=P.BAND, lw=0, zorder=0)
        ax.text(0.995, 0.93, f"{p['workers']} worker{'s' if p['workers'] > 1 else ''}, {p['rate']:,}/s" + ("  (still growing)" if p.get("growing") else ""),
                transform=ax.transAxes, ha="right", va="top", fontsize=10, color=P.INK, bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.85))
        ax.set_ylim(0, top)
        ax.set_xlim(0, st["seconds"])
    axes[len(axes) // 2].set_ylabel("seconds behind")
    axes[-1].set_xlabel("seconds since the changes started")
    import textwrap
    fig._head[1].set_text(textwrap.fill(fig._head[1].get_text(), 105))
    P.footer(fig, data, note)
    P.save(fig, out / "W1_delay_over_time.png")

    ws = [p["workers"] for p in pts]
    fig, ax = P.new("Delay by number of workers, same work per worker",
                    "Flat lines mean the system scales: twice the workers keep up with twice the changes just as well. "
                    "Along the bottom: cores busy (workers, ingestor, PostgreSQL, Kafka; 16 hardware threads).")
    med = [p["steady"]["median_s"] for p in pts]
    p95 = [p["steady"]["p95_s"] for p in pts]
    ax.plot(ws, med, color=P.BLUE, marker="o")
    ax.plot(ws, p95, color=P.ORANGE, marker="o")
    P.label(ax, ws[-1], med[-1], "median", dy=-2)
    P.label(ax, ws[-1], p95[-1], "95% under", dy=2)
    ax.axhline(med[0], color=P.REF, ls="--", lw=1.2)
    ax.annotate("flat = 1 worker's median", (ws[0], med[0]), xytext=(8, 6), textcoords="offset points", va="bottom", ha="left", color=P.INK2, fontsize=9)
    for p in pts:
        if p.get("growing"):
            ax.annotate("still growing", (p["workers"], p["steady"]["p95_s"]), xytext=(-10, 8), textcoords="offset points", ha="right", va="bottom", fontsize=9, color=P.INK)
    for p in pts:
        cores = (p.get("usage") or {}).get("busy_cores")
        if cores is not None:
            ax.annotate(f"{cores:.1f} cores", (p["workers"], 0), xytext=(0, 4), textcoords="offset points", ha="center", va="bottom", fontsize=9, color=P.INK2)
    P.workers_axis(ax, ws)
    ax.set_ylim(0, max(p95 + [BATCH_EVERY]) * 1.3)
    ax.set_ylabel("seconds behind")
    P.footer(fig, data, note)
    P.save(fig, out / "W2_delay_vs_workers.png")


if __name__ == "__main__":
    from common.cli import standalone
    standalone(sys.modules[__name__], __doc__)
