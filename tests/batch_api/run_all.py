"""
All batch API tests in one go, fitted into a time budget.

    python3 tests/batch_api/run_all.py                 quick run, then the full run fitted into 45 minutes, then Results.md
    python3 tests/batch_api/run_all.py --budget 35     the same with another budget (minutes, for the full run and the restore)
    python3 tests/batch_api/run_all.py --quick-only    only the quick run and its estimate of the full run

1. The system is reset once (TBO's database, Kafka, stage; the suppliers' databases and the models volume are kept), the load
   suppliers LA and LB are merged.
2. Quick run: every test with small sizes and short steps (results in tests/results/batch_api/quick/). It measures how long each
   part takes on this machine.
3. From that, the full plan is estimated; if it does not fit the budget it is cut, in this order, until it does: shorter weak and
   max-rate steps, fewer worker counts (2 and 8 go), smaller backlogs, and last of all 16 workers. The chosen plan is printed.
4. Full run: test 0 and 1 (supplier check, ceilings) first, then the others, the shortest first, so that if time runs out what is
   missing is the longest test. Results are written after every measurement; nothing waits past the deadline.
5. Figures in each test's folder, Results.md, then the system is restored as fresh.sh leaves it (without rebuilding).
"""
import argparse
import copy
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from common import results as R   # noqa: E402
from common import suite   # noqa: E402
from common import system as S   # noqa: E402
from common.session import Session   # noqa: E402

TESTS = {"ceiling": "Ceiling/ceiling.py", "strong": "Strong/strong.py", "weak": "Weak/weak.py", "maxrate": "MaxRate/maxrate.py", "mix": "Mix/mix.py"}
RESTORE_S = 300                 # reset + A, B, C merged again + tours; refined by the session's own setup time


def modules():
    return {k: suite(v) for k, v in TESTS.items()}


def full_plans(m):
    return {k: copy.deepcopy(x.FULL) for k, x in m.items()}


# ------------------------------------------------------------------ the estimate, from the quick run
def rates(q):
    """What the quick run measured, per unit of work. Missing parts (a quick test that failed) get cautious defaults."""
    c = q.get("ceiling") or {}
    ing, wk, sup = (c.get("ingestor") or {}), (c.get("workers") or {}), (c.get("supplier") or {})
    r = dict(supplier=sup.get("per_s") or 20000, ingestor=ing.get("ingestor_per_s") or 1000, workers=wk.get("workers_per_s") or 1000)
    st = c.get("settings") or dict(check_n=0, n=0)
    accounted = st["check_n"] / r["supplier"] + st["n"] / r["ingestor"] + st["n"] / r["workers"]
    r["ceiling_fixed"] = max(30.0, q["_wall"].get("ceiling", 120) - accounted)
    pts = lambda t: (q.get(t) or {}).get("points") or []
    r["strong"] = {p["workers"]: dict(per_s=p.get("per_s") or 500, prep=p.get("prep_s") or 20, wait=p.get("first_read_s") or 5) for p in pts("strong")} \
        or {1: dict(per_s=500, prep=20, wait=5)}
    r["weak"] = {p["workers"]: dict(prep=p.get("prep_s") or 20, catch=max(0, p.get("catch_up_s") or 10)) for p in pts("weak")} or {1: dict(prep=20, catch=10)}
    r["mix"] = {p["mix"]: p.get("per_s") or 500 for p in pts("mix")}
    r["verify"] = max([x["seconds"] for t in ("strong", "weak", "mix") for x in (q.get(t) or {}).get("correct", [])] + [2])
    r["gen_per_s"] = max(20000, min([p["n"] / max(p.get("gen_s") or 0.01, 0.01) for p in pts("strong")] + [200000]))
    return r


def nearest(d, w):
    return d.get(w) or d[min(d, key=lambda k: abs(k - w))]


def estimate(plans, r):
    """Seconds per test for these plans."""
    e = {}
    c = plans["ceiling"]
    e["ceiling"] = r["ceiling_fixed"] + c["check_n"] / r["supplier"] + c["n"] / r["ingestor"] + c["n"] / r["workers"] + c["n"] / r["gen_per_s"]
    s = plans["strong"]
    e["strong"] = 0.0
    for w in s["workers"]:
        x = nearest(r["strong"], w)
        e["strong"] += x["prep"] + x["wait"] + s["n"] / x["per_s"] + s["n"] / r["gen_per_s"] + r["verify"]
    wk = plans["weak"]
    e["weak"] = sum(nearest(r["weak"], w)["prep"] + wk["seconds"] + nearest(r["weak"], w)["catch"] + 5 + wk["per_worker"] * w * wk["seconds"] / r["gen_per_s"]
                    + r["verify"] for w in wk["workers"])
    mr = plans["maxrate"]
    cap = min(r["ingestor"], r["workers"])
    steps = [x for x in mr["rates"] if x <= min(1.5 * cap, r["supplier"] / 3)] or mr["rates"][:1]
    e["maxrate"] = 0.0
    for x in steps:
        e["maxrate"] += mr["seconds"] + 10 + x * mr["seconds"] / r["gen_per_s"]
        if x > cap:                                             # the step it falls behind at: drain what piled up
            e["maxrate"] += (x - cap) * mr["seconds"] / cap
            break
    e["maxrate"] += r["verify"] + 20
    mx = plans["mix"]
    e["mix"] = sum(mx["n"] / r["mix"].get(m, 500) + 10 + mx["n"] / r["gen_per_s"] + r["verify"] for m in mx["mixes"])
    return {k: round(v, 1) for k, v in e.items()}


def ladder(base):
    """The full plan, then ever smaller ones (the order the cuts are made in)."""
    out = [("full plan", copy.deepcopy(base))]

    def step(name, f):
        p = copy.deepcopy(out[-1][1])
        f(p)
        out.append((name, p))
    step("weak 90 s, max-rate steps 35 s", lambda p: (p["weak"].update(seconds=90), p["maxrate"].update(seconds=35)))
    step("weak 60 s, max-rate steps 25 s", lambda p: (p["weak"].update(seconds=60), p["maxrate"].update(seconds=25)))
    step("2 and 8 workers left out of strong and weak", lambda p: (p["strong"].update(workers=[1, 4, 16]), p["weak"].update(workers=[1, 4, 16])))
    step("strong backlog 50,000, mix 25,000", lambda p: (p["strong"].update(n=50_000), p["mix"].update(n=25_000)))
    step("strong 25,000, mix 15,000, weak 45 s, ceiling 50,000", lambda p: (p["strong"].update(n=25_000), p["mix"].update(n=15_000), p["weak"].update(seconds=45),
                                                                          p["ceiling"].update(n=50_000, check_n=50_000)))
    step("16 workers left out (8 at most)", lambda p: (p["strong"].update(workers=[1, 4, 8]), p["weak"].update(workers=[1, 4, 8]),
                                                       p["maxrate"].update(workers=8), p["mix"].update(workers=8), p["ceiling"].update(workers=8)))
    return out


def choose(base, r, budget_s, restore_s):
    tried = []
    for name, p in ladder(base):
        e = estimate(p, r)
        total = sum(e.values()) + restore_s
        tried.append(dict(name=name, minutes=round(total / 60, 1), per_test_min={k: round(v / 60, 1) for k, v in e.items()}))
        if total <= budget_s:
            return name, p, e, tried
    return name, p, e, tried


# ------------------------------------------------------------------ the run
def run_tests(m, sess, plans, quick, order):
    out, wall = {}, {}
    for k in order:
        t = time.time()
        S.log(f"=== {k}{' (quick)' if quick else ''}: {json.dumps(plans[k])}")
        try:
            out[k] = m[k].run(sess, plans[k], quick)
        except (TimeoutError, RuntimeError) as e:
            S.log(f"  {k} stopped: {e}")
            out[k] = R.load(k, quick) or dict(test=k, quick=quick, points=[])
            out[k]["error"] = str(e)
            R.save(out[k], quick)
        wall[k] = round(time.time() - t, 1)
        if k == "ceiling" and "maxrate" in plans:
            plans["maxrate"]["cap"] = m["maxrate"].cap_from(out[k])
    out["_wall"] = wall
    return out


def main():
    a = argparse.ArgumentParser(description="All batch API tests, fitted into a time budget.")
    a.add_argument("--budget", type=float, default=45, help="minutes for the full run and the restore (default 45)")
    a.add_argument("--quick-only", action="store_true")
    a.add_argument("--force", action="store_true", help="reset even if reviews have been decided in TBO's database")
    a.add_argument("--keep", action="store_true", help="do not restore the system at the end")
    a.add_argument("--reuse-quick", action="store_true", help="take the quick run's results from tests/results/batch_api/quick/ instead of running it again")
    args = a.parse_args()
    m = modules()
    t_all = time.time()
    S.log(f"##### batch API tests: budget {args.budget:.0f} min")
    sess = Session(force=args.force).setup(16)
    restore_s = max(RESTORE_S, (sess.setup_s or 0) + 120)
    summary = dict(started=time.strftime("%Y-%m-%dT%H:%M:%S"), budget_min=args.budget, setup_s=sess.setup_s)
    try:
        qp = {k: copy.deepcopy(x.QUICK) for k, x in m.items()}
        t = time.time()
        old = json.loads((S.RESULTS / "run_all.json").read_text()) if (S.RESULTS / "run_all.json").exists() else {}
        if args.reuse_quick and old.get("quick_wall_s") and all(R.load(k, True) for k in TESTS):
            q = {k: R.load(k, True) for k in TESTS}
            q["_wall"] = old["quick_wall_s"]
            summary["quick_min"] = old.get("quick_min")
            S.log("  quick run: results of the earlier one reused")
        else:
            q = run_tests(m, sess, qp, True, ["ceiling", "strong", "weak", "maxrate", "mix"])
            summary["quick_min"] = round((time.time() - t) / 60, 1)
        summary["quick_wall_s"] = q["_wall"]
        name, plans, est, tried = choose(full_plans(m), rates(q), args.budget * 60, restore_s)
        summary.update(plan=name, plans=plans, estimate_s=est, tried=tried, restore_estimate_s=restore_s)
        S.log(f"  quick run took {summary['quick_min']} min; plans tried: " + "; ".join(f"{x['name']}: {x['minutes']} min" for x in tried))
        S.log(f"  chosen: {name} ({round((sum(est.values()) + restore_s) / 60, 1)} min estimated)")
        (S.RESULTS).mkdir(parents=True, exist_ok=True)
        (S.RESULTS / "run_all.json").write_text(json.dumps(summary, indent=1))
        if args.quick_only:
            for k in TESTS:
                m[k].plot(q.get(k), S.RESULTS / "quick" / "figures" / TESTS[k].split("/")[0])
            return
        t_full = time.time()
        S.DEADLINE["at"] = t_full + args.budget * 60 - restore_s
        rest = sorted([k for k in TESTS if k != "ceiling"], key=lambda k: est[k])
        f = run_tests(m, sess, plans, False, ["ceiling"] + rest)
        summary.update(full_min=round((time.time() - t_full) / 60, 1), wall_s=f["_wall"], order=["ceiling"] + rest)
        correct = [dict(c, test=k) for k in TESTS for c in (f.get(k) or {}).get("correct", [])]
        cd = R.new("correct", False, dict(checks=len(correct)))
        cd["points"] = correct
        R.save(cd)
        for k in TESTS:
            m[k].plot(f.get(k), HERE / TESTS[k].split("/")[0])
    finally:
        S.DEADLINE["at"] = None
        if not args.keep:
            t = time.time()
            S.restore()
            summary["restore_min"] = round((time.time() - t) / 60, 1)
        summary["total_min"] = round((time.time() - t_all) / 60, 1)
        (S.RESULTS / "run_all.json").write_text(json.dumps(summary, indent=1))
        if not args.quick_only:
            suite("summarize.py").main([])
        S.log(f"##### batch API tests done in {summary['total_min']} min")


if __name__ == "__main__":
    main()
