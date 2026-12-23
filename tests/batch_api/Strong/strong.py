"""
Test 2, strong scaling: the same amount of work, more workers.

100,000 changes (80% prices, 20% hotel changes) waiting at LA's batch API, cleared by 1, 2, 4, 8 and 16 workers. Each time the
workers are scaled first and everything is caught up; then the changes are made at once. Time to clear = from the ingestor's first
read of them to the moment the workers saved the last one (the up-to-5 s wait for the feed's next poll is left out; it is recorded).
The time is split into: the ingestor reading them into Kafka, and the workers' tail after the ingestor finished.

Figures: S1 time vs workers (with ideal), S2 speed-up and efficiency, S3 where the time went.

    python3 tests/batch_api/Strong/strong.py [--quick]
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

NAME = "strong"
FULL = dict(n=100_000, workers=[1, 2, 4, 8, 16], mix="normal")
QUICK = dict(n=5_000, workers=[1, 2, 4, 8, 16], mix="normal")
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
        S.log(f"  strong: {w} workers, {plan['n']:,} changes")
        r = sess.segment(plan["n"], plan["mix"], label=f"{w} workers")
        r.update(workers=w, prep_s=prep)
        data["points"].append(r)
        data["correct"].append(dict(check.verify(sess.world, f"strong {w} workers"), test=NAME))
        S.log(f"    cleared in {r.get('clear_s')} s ({r.get('per_s')}/s); ingestor done after {r.get('ingest_s')} s")
        R.save(data)
        if S.DEADLINE["at"] and time.time() > S.DEADLINE["at"]:
            data["stopped"] = "time budget used up"
            break
    R.save(data)
    return data


def figures(data):
    pts = sorted([p for p in data["points"] if p.get("clear_s")], key=lambda p: p["workers"])
    if not pts:
        return None
    ws = [p["workers"] for p in pts]
    base = pts[0]
    for p in pts:
        p["speedup"] = round(base["clear_s"] * base["workers"] / p["clear_s"], 3)
        p["efficiency"] = round(p["speedup"] / p["workers"], 3)
    return pts, ws


def plot(data, out):
    f = figures(data) if data else None
    if not f:
        for n in ("S1_time_vs_workers", "S2_speedup_efficiency", "S3_time_split"):
            P.nothing(out / f"{n}.png", "Strong scaling", "not measured")
        return
    pts, ws = f
    n = data["settings"]["n"]
    note = f"{n:,} changes, 80% prices / 20% hotel changes, each worker 4 threads, 16 hardware threads in all"

    fig, ax = P.new("Time to clear the same backlog, by number of workers",
                    "From the ingestor's first read to the last change saved. Dashed: ideal (twice the workers, half the time). "
                    "Busy cores: CPU used by workers, ingestor, PostgreSQL and Kafka together (16 hardware threads).")
    ax.plot(ws, [p["clear_s"] for p in pts], color=P.BLUE, marker="o")
    ax.plot(ws, [pts[0]["clear_s"] * pts[0]["workers"] / w for w in ws], color=P.REF, ls="--", lw=1.5)
    for p in pts:
        cores = (p.get("usage") or {}).get("busy_cores")
        P.label(ax, p["workers"], p["clear_s"], f"{p['clear_s']:.1f} s" + (f"\n{cores:.1f} cores busy" if cores is not None else ""), dy=16)
    P.label(ax, ws[-1], pts[0]["clear_s"] * pts[0]["workers"] / ws[-1], "ideal", dy=-10)
    P.workers_axis(ax, ws)
    P.plain_log(ax)
    ax.set_ylabel("seconds (log scale)")
    ax.set_ylim(top=max(p["clear_s"] for p in pts) * 1.8)
    P.footer(fig, data, note)
    P.save(fig, out / "S1_time_vs_workers.png")

    fig, (a1, a2) = P.new("Speed-up and efficiency", "Speed-up: how many times faster than with one worker. Efficiency: speed-up per worker (1 = ideal).",
                          w=11, h=5.0, ncols=2)
    a1.plot(ws, [p["speedup"] for p in pts], color=P.BLUE, marker="o")
    a1.plot(ws, ws, color=P.REF, ls="--", lw=1.5)
    P.label(a1, ws[-1], pts[-1]["speedup"], f"{pts[-1]['speedup']:.1f}x")
    P.label(a1, ws[-1], ws[-1], "ideal", dy=-8)
    P.workers_axis(a1, ws)
    a1.set_ylabel("speed-up")
    a1.set_title("Speed-up", loc="left", fontsize=12)
    a2.plot(ws, [p["efficiency"] for p in pts], color=P.BLUE, marker="o")
    a2.axhline(1, color=P.REF, ls="--", lw=1.5)
    for p in pts:
        P.label(a2, p["workers"], p["efficiency"], f"{p['efficiency']:.2f}", dy=10)
    P.workers_axis(a2, ws)
    a2.set_ylim(0, 1.25)
    a2.set_ylabel("efficiency")
    a2.set_title("Efficiency", loc="left", fontsize=12)
    P.footer(fig, data, note)
    P.save(fig, out / "S2_speedup_efficiency.png")

    fig, ax = P.new("Where the time went", "Ingestor: reading the changes and putting them into Kafka. Workers after: what the workers still had to save "
                    "once the ingestor was done. If the ingestor part stops shrinking, more workers cannot help.")
    x = list(range(len(pts)))
    ing = [p.get("ingest_s") or 0 for p in pts]
    tail = [max(0, p["clear_s"] - (p.get("ingest_s") or 0)) for p in pts]
    ax.bar(x, ing, color=P.BLUE, width=0.6, edgecolor="white", linewidth=2, label="ingestor reading into Kafka")
    ax.bar(x, tail, bottom=ing, color=P.ORANGE, width=0.6, edgecolor="white", linewidth=2, label="workers, after the ingestor finished")
    for i, p in enumerate(pts):
        ax.annotate(f"{p['clear_s']:.1f} s", (i, p["clear_s"]), xytext=(0, 4), textcoords="offset points", ha="center", va="bottom", fontsize=10)
    ax.set_xticks(x)
    ax.set_xticklabels([str(w) for w in ws])
    ax.set_xlabel("workers")
    ax.set_ylabel("seconds")
    ax.set_ylim(0, max(p["clear_s"] for p in pts) * 1.15)
    ax.grid(axis="x", visible=False)
    ax.legend(loc="upper right")
    P.footer(fig, data, note)
    P.save(fig, out / "S3_time_split.png")


if __name__ == "__main__":
    from common.cli import standalone
    standalone(sys.modules[__name__], __doc__)
