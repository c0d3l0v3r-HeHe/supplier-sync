"""
Test 5, the mix of changes.

50,000 changes waiting at LA, cleared by 16 workers, three times: all price changes; the normal 80% prices / 20% hotel changes;
half and half. A price change is applied as it is; a hotel change makes the worker block, score and decide the hotel again against
LB's hotels in the same city (and 15% of hotel changes take a room away, with its offers). So: how much a hotel change costs.

Figure: X1 changes per second for each mix (and what one hotel change costs, worked out from the three).

    python3 tests/batch_api/Mix/mix.py [--quick]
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
from common.delay import slope   # noqa: E402
from common.gen import MIX   # noqa: E402

NAME = "mix"
FULL = dict(n=50_000, workers=16, mixes=["prices", "normal", "half"])
QUICK = dict(n=5_000, workers=16, mixes=["prices", "normal", "half"])
FIRST_WORKERS = lambda plan: plan["workers"]
LABEL = {"prices": "all prices", "normal": "80% prices / 20% hotels", "half": "50% / 50%"}


def run(sess, plan, quick):
    data = R.new(NAME, quick, plan)
    data["session"] = sess.info()
    check = suite("Correct/correct.py")
    data["correct"] = []
    S.scale(plan["workers"])
    for m in plan["mixes"]:
        S.settled(sess.world.seq)
        S.log(f"  mix: {plan['n']:,} changes, {LABEL[m]}")
        r = sess.segment(plan["n"], m, label=LABEL[m])
        r.update(hotel_share=MIX[m])
        data["points"].append(r)
        data["correct"].append(dict(check.verify(sess.world, f"mix {m}"), test=NAME))
        S.log(f"    cleared in {r.get('clear_s')} s ({r.get('per_s')}/s)")
        R.save(data)
        if S.DEADLINE["at"] and time.time() > S.DEADLINE["at"]:
            data["stopped"] = "time budget used up"
            break
    data["cost"] = cost(data["points"])
    R.save(data)
    return data


def cost(points):
    """Seconds per change against the share of hotel changes is a straight line: its ends are a price change and a hotel change."""
    pts = [(p.get("hotel_share_actual", p["hotel_share"]), p["clear_s"] / p["n"]) for p in points if p.get("clear_s")]
    if len(pts) < 2:
        return None
    k = slope([x for x, _ in pts], [y for _, y in pts]) if len(pts) > 2 else (pts[1][1] - pts[0][1]) / max(pts[1][0] - pts[0][0], 1e-9)
    mx, my = sum(x for x, _ in pts) / len(pts), sum(y for _, y in pts) / len(pts)
    price = my - k * mx
    hotel = price + k
    return dict(price_ms=round(price * 1000, 4), hotel_ms=round(hotel * 1000, 4), hotel_vs_price=round(hotel / price, 2) if price > 0 else None)


def plot(data, out):
    pts = [p for p in (data or {}).get("points", []) if p.get("per_s")]
    if not pts:
        return P.nothing(out / "X1_changes_per_s.png", "The mix of changes", "not measured")
    c = data.get("cost") or {}
    sub = "Same number of changes, 16 workers. Hotel changes are matched again, prices are not."
    if c.get("hotel_vs_price"):
        sub += f" Worked out from the three: a hotel change costs about {c['hotel_vs_price']:.1f}x a price change."
    fig, ax = P.new("Changes per second, by mix", sub, h=5.0)
    x = list(range(len(pts)))
    ax.bar(x, [p["per_s"] for p in pts], color=P.BLUE, width=0.55, edgecolor="white", linewidth=2)
    for i, p in enumerate(pts):
        ax.annotate(f"{p['per_s']:,.0f}/s\n({p['clear_s']:.1f} s)", (i, p["per_s"]), xytext=(0, 4), textcoords="offset points", ha="center", va="bottom", fontsize=10)
    ax.set_xticks(x)
    ax.set_xticklabels([p["label"] for p in pts])
    ax.set_ylabel("changes per second")
    ax.set_ylim(0, max(p["per_s"] for p in pts) * 1.25)
    ax.grid(axis="x", visible=False)
    P.thousands(ax)
    P.footer(fig, data, f"{data['settings']['n']:,} changes waiting each time, from the ingestor's first read to the last save")
    P.save(fig, out / "X1_changes_per_s.png")


if __name__ == "__main__":
    from common.cli import standalone
    standalone(sys.modules[__name__], __doc__)
