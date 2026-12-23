"""
Test 4, the most it keeps up with.

16 workers. LA makes changes at 500 per second, then 1,000, 2,000, 4,000 ... (80% prices / 20% hotel changes), each rate for a fixed
step. A rate is kept up with if the delay does not keep rising: the lowest delay of every 5 s window (the delay saws up and down with
the 5 s poll) rises by no more than 0.05 s per second, or stays under 2 s. The test stops at the first rate that is not kept up with; the answer is the rate before it.
Rates above 1.5x the ceilings measured by test 1, or above a third of what the load supplier can serve, are not tried.

Figures: M1 delay by rate with the limit marked; M2 the delay over the whole test, step by step.

    python3 tests/batch_api/MaxRate/maxrate.py [--quick]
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

NAME = "maxrate"
FULL = dict(workers=16, rates=[500, 1000, 2000, 4000, 8000, 16000, 32000], seconds=45, mix="normal", cap=None)
QUICK = dict(workers=16, rates=[500, 1000, 2000], seconds=15, mix="normal", cap=None)
FIRST_WORKERS = lambda plan: plan["workers"]


def cap_from(ceiling):
    """The highest rate worth trying: 1.5x the lower ceiling, and at most a third of what the load supplier serves."""
    if not ceiling or not ceiling.get("workers"):
        return None
    c = [x for x in (ceiling["ingestor"].get("ingestor_per_s"), ceiling["workers"].get("workers_per_s")) if x]
    lim = [1.5 * min(c)] if c else []
    if ceiling.get("supplier", {}).get("per_s"):
        lim.append(ceiling["supplier"]["per_s"] / 3)
    return min(lim) if lim else None


def run(sess, plan, quick):
    data = R.new(NAME, quick, plan)
    data["session"] = sess.info()
    check = suite("Correct/correct.py")
    data["correct"] = []
    if not plan.get("cap"):
        plan["cap"] = cap_from(R.load("ceiling", quick))           # from test 1 of this run, when there is one
        data["settings"]["cap"] = plan["cap"]
    S.scale(plan["workers"])
    t_run = time.time()
    rates = [r for r in plan["rates"] if not plan.get("cap") or r <= plan["cap"]] or plan["rates"][:1]
    for rate in rates:
        S.settled(sess.world.seq)
        S.log(f"  max rate: {rate:,} changes/s for {plan['seconds']} s, {plan['workers']} workers")
        r = sess.segment(rate * plan["seconds"], plan["mix"], rate=rate, timeout=900, label=f"{rate}/s")
        ts, bs = [x["t"] for x in r["series"]], [x["behind_s"] for x in r["series"]]
        r["growing"], r["growth_s_per_s"] = growing(ts, bs, min(5.0, plan["seconds"] / 3), plan["seconds"])
        r["steady"] = steady(r["series"], plan["seconds"] / 2, plan["seconds"])
        r["end_behind_s"] = next((x["behind_s"] for x in reversed(r["series"]) if x["t"] <= plan["seconds"]), None)
        r["started_s"] = round(time.time() - t_run - r["wall_s"], 2)
        data["points"].append(r)
        S.log(f"    end of step {r['end_behind_s']} s behind, rising {r['growth_s_per_s']:.2f} s/s -> {'FELL BEHIND' if r['growing'] else 'kept up'}")
        R.save(data)
        if r["growing"] or (S.DEADLINE["at"] and time.time() > S.DEADLINE["at"]):
            break
    ok = [p["rate"] for p in data["points"] if not p["growing"]]
    data["keeps_up_to"] = max(ok) if ok else None
    data["first_not_kept"] = next((p["rate"] for p in data["points"] if p["growing"]), None)
    if data["first_not_kept"] is None:
        data["note"] = "kept up with every rate tried" + (f" (rates above {plan['cap']:,.0f}/s not tried)" if plan.get("cap") else "")
    data["correct"].append(dict(check.verify(sess.world, "max rate"), test=NAME))
    R.save(data)
    return data


def plot(data, out):
    pts = (data or {}).get("points", [])
    if not pts:
        for n in ("M1_delay_vs_rate", "M2_delay_over_time"):
            P.nothing(out / f"{n}.png", "Most it keeps up with", "not measured")
        return
    st = data["settings"]
    lim = data.get("keeps_up_to")
    note = f"{st['workers']} workers, {st['seconds']} s per rate, 80% prices / 20% hotel changes"
    title = f"It keeps up with {lim:,} changes per second" if lim else "It did not keep up with the lowest rate"
    if lim and not data.get("first_not_kept"):
        title = f"It kept up with every rate tried, up to {lim:,} per second"

    fig, ax = P.new(title, "Delay in the second half of each step (95% of the time under it). A rate is kept up with when the delay does not keep rising.")
    rs = [p["rate"] for p in pts]
    ys = [max(p["steady"].get("p95_s") or 0, 0.05) for p in pts]
    ax.plot(rs, ys, color=P.REF, lw=1.2, zorder=1)
    for p, y in zip(pts, ys):
        ax.scatter([p["rate"]], [y], s=110 if p["growing"] else 70, color=P.BAD if p["growing"] else P.GOOD, zorder=3, edgecolor="white", linewidth=2,
                   marker="X" if p["growing"] else "o")
        P.label(ax, p["rate"], y, "fell behind" if p["growing"] else "kept up", dy=12, dx=0, ha="center")
    ax.axhline(BATCH_EVERY, color=P.REF, ls="--", lw=1.2)
    ax.annotate("batch poll every 5 s", (1.0, BATCH_EVERY), xycoords=("axes fraction", "data"), xytext=(-4, -4), textcoords="offset points",
                va="top", ha="right", color=P.INK2, fontsize=9)
    if lim:
        ax.axvline(lim, color=P.INK2, ls=":", lw=1.5)
        ax.text(lim, 0.97, f" limit {lim:,}/s", transform=ax.get_xaxis_transform(), color=P.INK, fontsize=10, ha="left", va="top")
    ax.set_xscale("log", base=2)
    ax.set_xticks(rs)
    ax.set_xticklabels([f"{r:,}" for r in rs])
    ax.minorticks_off()
    P.plain_log(ax)
    ax.set_xlabel("changes per second made by LA")
    ax.set_ylabel("seconds behind (log scale)")
    P.footer(fig, data, note)
    P.save(fig, out / "M1_delay_vs_rate.png")

    fig, ax = P.new("The delay through the whole test, rate by rate", "Each shaded band is one rate; the line is how far behind TBO was.", w=10)
    t_off = 0.0
    for i, p in enumerate(pts):
        xs = [t_off + x["t"] for x in p["series"] if x["t"] >= 0]
        ys = [x["behind_s"] for x in p["series"] if x["t"] >= 0]
        if i % 2 == 0:
            ax.axvspan(t_off, t_off + st["seconds"], color=P.BAND, lw=0, zorder=0)
        ax.plot(xs, ys, color=P.BAD if p["growing"] else P.BLUE, lw=1.6)
        ax.text(t_off + st["seconds"] / 2, 0.98, f"{p['rate']:,}/s", transform=ax.get_xaxis_transform(), ha="center", va="top", fontsize=9, color=P.INK2)
        t_off = max(xs + [t_off + st["seconds"]]) + 2
    ax.axhline(BATCH_EVERY, color=P.REF, ls="--", lw=1.2)
    ax.set_xlabel("seconds (steps placed one after another, waits between them left out)")
    ax.set_ylabel("seconds behind")
    ax.set_ylim(bottom=0)
    ax.set_xlim(0, t_off)
    P.footer(fig, data, note + " · red: the rate it fell behind at")
    P.save(fig, out / "M2_delay_over_time.png")


if __name__ == "__main__":
    from common.cli import standalone
    standalone(sys.modules[__name__], __doc__)
