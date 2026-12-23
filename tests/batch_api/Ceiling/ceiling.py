"""
Tests 0 and 1: the supplier check and the ceilings.

0  Supplier check. The load suppliers' server alone: a client in the ingestor container reads 100,000 changes from a separate log,
   page by page, decoding each page like the ingestor does. It must serve at least 3x the highest rate the other tests use, and
   3x the ingestor's ceiling, or those tests would measure the supplier.
1a Ingestor ceiling. Workers stopped; 100,000 changes waiting at LA. How fast the one ingestor reads them and puts them into Kafka
   (feed position saved after Kafka has them), between 10% and 90% done, and how much of one core its process used meanwhile.
1b Worker ceiling. Then 16 workers start on that full Kafka: how fast they save it, between 10% and 90% done.
   Verdict: the ingestor is the bottleneck if its ceiling is below 90% of the workers'; then CPU-bound if its process used at least
   85% of one core, else waiting-bound (HTTP, Kafka confirmations, PostgreSQL).

    python3 tests/batch_api/Ceiling/ceiling.py [--quick]
"""
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from common import plot as P   # noqa: E402
from common import results as R   # noqa: E402
from common import suite   # noqa: E402
from common import system as S   # noqa: E402
from common.delay import says, verdict, window_rate   # noqa: E402
from common.sampler import Sampler   # noqa: E402
from common.session import usage_summary   # noqa: E402

NAME = "ceiling"
FULL = dict(check_n=100_000, n=100_000, workers=16)
QUICK = dict(check_n=20_000, n=10_000, workers=16)
FIRST_WORKERS = lambda plan: plan["workers"]


def supplier_check(n):
    S.control("/control/check", {"n": n, "mix": "normal"})
    out = json.loads(S.inside("python", f"{S.IN}/server.py", "client", f"{S.SERVER}/check/batch", str(n), timeout=600).strip().splitlines()[-1])
    S.log(f"  supplier check: {out['per_s']:,.0f} changes/s served ({out['events']} in {out['seconds']} s)")
    return out


def run(sess, plan, quick):
    data = R.new(NAME, quick, plan)
    data["session"] = sess.info()
    check = suite("Correct/correct.py")
    data["supplier"] = supplier_check(plan["check_n"])
    R.save(data)

    S.log("  ingestor ceiling: workers stopped, backlog waiting")
    S.scale(plan["workers"])
    S.settled(sess.world.seq)
    S.stop_workers()
    with Sampler(every=0.1, usage_every=0.2) as smp:              # fast: the ingestor may need only seconds for the whole backlog
        seg = sess.segment(plan["n"], "normal", until_ingested=True, sampler=smp, timeout=900, label="ingestor alone", keep=2000)
        t0, fr = sess.last["t0"], seg["first_read_s"] or 0
        # exact: from its first read to the moment the last change was in Kafka (feed position saved after Kafka confirmed it)
        seg["ingestor_per_s"] = round(plan["n"] / seg["ingest_s"], 1) if seg.get("ingest_s") else None
        seg["ingestor_per_s_10_90"] = window_rate([x["t"] for x in seg["series"]], [x["ingested"] for x in seg["series"]], plan["n"])
        a, b = t0 + fr, t0 + (seg["ingested_s"] or seg["wall_s"])
        if b - a < 0.6:                                           # too short for the CPU files: widen the window a little
            a, b = a - 0.3, b + 0.3
        seg["usage"] = usage_summary(smp, a, b)
        seg["cpu_series"] = [dict(t=round(u["t"] - t0, 2), ingestor=u.get("ingestor_pct"), supplier=u.get("supplier_pct"))
                             for u in smp.usage if t0 - 1 <= u["t"] <= b + 1]
        data["ingestor"] = seg
        R.save(data)

        S.log("  worker ceiling: 16 workers start on the full Kafka")
        t_scale = time.time()
        S.scale(plan["workers"])                                   # they start saving while they join: measured from here
        smp.refresh()
        drain, _ = sess.wait_saved(smp, timeout=900, since=t_scale)
        ser = drain["series"]
        first = next((x["t"] for x in ser if x["saved"] > 0), None)
        drain["start_s"] = first
        drain["workers_per_s"] = window_rate([x["t"] for x in ser], [x["saved"] for x in ser], plan["n"])
        if drain["workers_per_s"] is None and first is not None and drain.get("saved_s") and drain["saved_s"] > first:
            drain["workers_per_s"] = round(plan["n"] / (drain["saved_s"] - first), 1)
        drain["usage"] = usage_summary(smp, t_scale + (first or 0), t_scale + (drain.get("saved_s") or drain["wall_s"]))
        data["workers"] = drain
    data["sampler_cpu_s"] = smp.cpu_s
    ing = data["ingestor"]
    data["verdict"] = verdict(ing["ingestor_per_s"], drain["workers_per_s"], (ing["usage"] or {}).get("ingestor_cpu_mean_pct"))
    sup = data["supplier"]["per_s"]
    data["supplier"]["vs_ingestor"] = round(sup / ing["ingestor_per_s"], 2) if ing["ingestor_per_s"] else None
    data["supplier"]["ok_vs_ingestor"] = bool(ing["ingestor_per_s"] and sup >= 3 * ing["ingestor_per_s"])
    S.log(f"  ingestor {ing['ingestor_per_s'] or 0:,.0f}/s at {(ing['usage'] or {}).get('ingestor_cpu_mean_pct')}% of one core; "
          f"16 workers {drain['workers_per_s'] or 0:,.0f}/s -> {data['verdict']['verdict']}")
    data["correct"] = [dict(check.verify(sess.world, "ceiling"), test=NAME)]
    R.save(data)
    return data


# ------------------------------------------------------------------ figures
def plot(data, out):
    if not data or not data.get("workers"):
        return P.nothing(out / "K1_ceilings.png", "Ceilings", "not measured")
    ing, wk, sup = data["ingestor"], data["workers"], data["supplier"]
    bars = [("Load supplier serves", sup["per_s"], P.REF), ("Ingestor moves to Kafka", ing.get("ingestor_per_s") or 0, P.BLUE),
            ("16 workers save to TBO", wk.get("workers_per_s") or 0, P.ORANGE)]
    fig, ax = P.new("How many changes per second each part can handle", says(data["verdict"]), h=4.6)
    ys = list(range(len(bars)))[::-1]
    ax.barh(ys, [b[1] for b in bars], color=[b[2] for b in bars], height=0.55, edgecolor="white", linewidth=2)
    for y, (name, v, _) in zip(ys, bars):
        P.label(ax, v, y, f"{v:,.0f}/s")
    ax.set_yticks(ys)
    ax.set_yticklabels([b[0] for b in bars])
    ax.set_xlabel("changes per second (10% to 90% of the backlog)")
    ax.grid(axis="y", visible=False)
    ax.set_xlim(0, max(b[1] for b in bars) * 1.22)
    P.thousands(ax, "x")
    P.footer(fig, data, f"backlog {data['settings']['n']:,} changes, 80% prices / 20% hotel changes")
    P.save(fig, out / "K1_ceilings.png")

    # K2: the ingestor's CPU while it read the backlog alone
    cs = [x for x in ing.get("cpu_series", []) if x.get("ingestor") is not None]
    if not cs:
        return P.nothing(out / "K2_ingestor_cpu.png", "The ingestor's CPU", "not measured")
    mean = (ing.get("usage") or {}).get("ingestor_cpu_mean_pct") or 0
    fig, ax = P.new("The ingestor's CPU while it read the backlog alone",
                    f"Its own process, in % of one core (mean {mean:.0f}% while reading). At 85% or more it counts as CPU-bound.", h=4.8)
    ax.plot([x["t"] for x in cs], [x["ingestor"] for x in cs], color=P.BLUE, marker="o", ms=4)
    P.label(ax, cs[-1]["t"], cs[-1]["ingestor"], "ingestor")
    sp = [x for x in cs if x.get("supplier") is not None]
    if sp:
        ax.plot([x["t"] for x in sp], [x["supplier"] for x in sp], color=P.ORANGE, marker="o", ms=4)
        P.label(ax, sp[-1]["t"], sp[-1]["supplier"], "load supplier")
    ax.axhline(100, color=P.REF, ls="--", lw=1.5)
    ax.axhline(85, color=P.REF, ls=":", lw=1.5)
    ax.text(0.0, 100, "one core ", transform=ax.get_yaxis_transform(), va="bottom", ha="left", color=P.INK2, fontsize=9.5)
    ax.text(0.0, 85, "CPU-bound from here ", transform=ax.get_yaxis_transform(), va="bottom", ha="left", color=P.INK2, fontsize=9.5)
    top = max([x["ingestor"] for x in cs] + [x["supplier"] for x in sp] + [100])
    ax.set_ylim(0, top * 1.18)
    ax.set_xlim(right=max(x["t"] for x in cs) * 1.18 + 1)
    ax.set_xlabel("seconds after the backlog was made")
    ax.set_ylabel("% of one core")
    other = ing.get("usage") or {}
    note = ", ".join(f"{lab} {other.get(k):.0f}%" for k, lab in (("tbo_db_cpu_mean_pct", "PostgreSQL"), ("kafka_cpu_mean_pct", "Kafka"))
                     if other.get(k) is not None)
    P.footer(fig, data, f"meanwhile, mean % of one core: {note}" if note else "")
    P.save(fig, out / "K2_ingestor_cpu.png")


if __name__ == "__main__":
    from common.cli import standalone
    standalone(sys.modules[__name__], __doc__)
