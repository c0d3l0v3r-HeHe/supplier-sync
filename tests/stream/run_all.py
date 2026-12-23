"""
Every stream test, small ones first, within a time budget.     python3 tests/stream/run_all.py [--quick] [--budget 45]

  --quick        short steps and few points of every test: checks everything works and times each part; saves the timings
                 (tests/results/stream/calibration.json) and prints the estimate of the full run and the plan that fits the budget
  (no option)    the full run. Estimates every measurement from the quick run's timings (runs the quick run first if there are none);
                 if the full plan needs more than --budget minutes it is made smaller, in this order, until it fits:
                 30 s steps -> 20 s, the big catalogue 1,000 -> 500 hotels per city, 20 s steps -> 15 s, no 2-worker points,
                 no 2-supplier point, 15 s steps -> 10 s. Then runs the tests in the order below; a measurement that would not finish
                 before the deadline is skipped, so a cut-short run still has its smaller points.
  --plan-only    print the estimate and the plan, run nothing
  --tests a,b    only these

Order (smallest first; the rate test before strong scaling, whose rate it sets; the reconnect test last, because it restarts the
ingestor): overhead, batch_and_stream, skew, mix, burst, catalogue, suppliers, rate, weak, strong, reconnect. Correct (test 11) is
checked inside every measurement and gathered at the end.

The run empties TBO's database and Kafka once at the start (the suppliers are paused meanwhile; the models volume is kept) and
leaves the system at the end with A, B, C and the tours merged and the default number of workers (or as it is, with --no-restore).
Results: tests/results/stream/<test>.json after every measurement, the log tests/results/stream.log, the figures in each test's
folder, and summarize.py writes Results.md.
"""
import argparse
import copy
import importlib.util
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from common import runner, system   # noqa: E402
from common.system import RESULTS, log   # noqa: E402

FILES = {"overhead": "Overhead/overhead.py", "rate": "Rate/rate.py", "suppliers": "Suppliers/suppliers.py", "strong": "Strong/strong.py",
         "weak": "Weak/weak.py", "mix": "Mix/mix.py", "skew": "Skew/skew.py", "burst": "Burst/burst.py", "catalogue": "Catalogue/catalogue.py",
         "reconnect": "Reconnect/reconnect.py", "batch_and_stream": "BatchAndStream/batch_and_stream.py"}
ORDER = ["overhead", "batch_and_stream", "skew", "mix", "burst", "catalogue", "suppliers", "rate", "weak", "strong", "reconnect"]
STEP_TESTS = ("rate", "suppliers", "strong", "weak", "mix", "skew", "catalogue", "overhead", "batch_and_stream")
SESSION_S = dict(reset=90.0, restore=240.0)


def module(name):
    spec = importlib.util.spec_from_file_location(f"stream_{name}", HERE / FILES[name])
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def specs(mod, plan, cal):
    """The measurements a plan makes, for the estimate. The rate test stops at the first rate TBO does not keep up with: estimated
    from the quick run's highest saved rate with 16 workers."""
    out = list(mod.measurements(plan))
    if mod.NAME == "rate":
        cap = cal.get("cap16") or 3000
        keep = []
        for s in out:
            keep.append(s)
            if s["rate"] > cap:
                break
        out = keep
    return out


def estimate(plans, cal, names):
    per = {}
    for n in names:
        mod = module(n)
        prev = None
        total = 0.0
        for s in specs(mod, plans[n], cal):
            s = dict(s, scales=s.get("workers", 16) != prev)
            total += runner.estimate(s, cal)
            prev = s.get("workers", 16)
        per[n] = round(total)
    H = plans[names[0]]["H"]
    main_setup = 2 * 16 * H / max(50.0, cal["merge_hotels_per_s"]) + 15
    return per, round(sum(per.values()) + SESSION_S["reset"] + main_setup + SESSION_S["restore"])


def scale_steps(plans, frm, to):
    for n in STEP_TESTS:
        p = plans.get(n)
        if p and p.get("step_s", 0) >= frm:
            p["step_s"] = to
    if "reconnect" in plans and plans["reconnect"]["step_s"] > 2 * to:
        r = plans["reconnect"]
        f = (2 * to) / r["step_s"]
        r["step_s"], r["drops"], r["restart_at"] = round(r["step_s"] * f), [round(d * f) for d in r["drops"]], round(r["restart_at"] * f)
    if "burst" in plans and frm >= 30:
        plans["burst"]["before_s"], plans["burst"]["after_s"] = min(plans["burst"]["before_s"], 15), min(plans["burst"]["after_s"], 25)


SHRINK = [
    ("30 s steps -> 20 s", lambda P: scale_steps(P, 30, 20)),
    ("big catalogue 1,000 -> 500 hotels per city", lambda P: P.get("catalogue", {}).update(H_big=min(500, P.get("catalogue", {}).get("H_big", 500)))),
    ("20 s steps -> 15 s", lambda P: scale_steps(P, 20, 15)),
    ("no 2-worker points", lambda P: [P[n].update(workers=[w for w in P[n]["workers"] if w != 2]) for n in ("strong", "weak") if n in P]),
    ("no 2-supplier point", lambda P: P.get("suppliers", {}).update(levels=[n for n in P.get("suppliers", {}).get("levels", []) if n != 2])),
    ("15 s steps -> 10 s", lambda P: scale_steps(P, 15, 10)),
]


def fit(names, cal, budget_min):
    plans = {n: module(n).plan(False) for n in names}
    per, total = estimate(plans, cal, names)
    steps = []
    for what, f in SHRINK:
        if total <= budget_min * 60:
            break
        f(plans)
        per, total = estimate(plans, cal, names)
        steps.append(dict(step=what, estimate_min=round(total / 60, 1)))
    return plans, per, total, steps


def run_quick(names, force, restore=True):
    log("== stream tests, QUICK run")
    t0 = time.time()
    system.begin(force)
    datas = []
    try:
        for n in names:
            datas.append(runner.run(module(n), quick=True))
    finally:
        if restore:
            system.restore()
    cal = runner.make_calibration(datas)
    cal["quick_total_s"] = round(time.time() - t0)
    runner.CAL_FILE.write_text(json.dumps(cal, indent=1))
    module_correct().main(True)
    import summarize
    summarize.write(quick=True)
    return cal


def module_correct():
    spec = importlib.util.spec_from_file_location("stream_correct", HERE / "Correct/correct.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--quick", action="store_true")
    a.add_argument("--budget", type=float, default=45.0, help="minutes for the whole full run, reset and restore included")
    a.add_argument("--plan-only", action="store_true")
    a.add_argument("--tests", default=",".join(ORDER))
    a.add_argument("--force", action="store_true", help="go on even if reviews have been decided (the reset loses them)")
    a.add_argument("--no-restore", action="store_true")
    o = a.parse_args()
    names = [n for n in ORDER if n in o.tests.split(",")]
    if o.quick:
        cal = run_quick(names, o.force, not o.no_restore)
        plans, per, total, steps = fit(names, cal, o.budget)
        print(json.dumps(dict(quick_run_min=round(cal["quick_total_s"] / 60, 1), full_estimate_min=round(total / 60, 1), per_test_s=per,
                              made_smaller=steps), indent=1))
        return
    cal = runner.calibration()
    if not runner.CAL_FILE.exists() and not o.plan_only:
        cal = run_quick(names, o.force)
    plans, per, total, steps = fit(names, cal, o.budget)
    info = dict(budget_min=o.budget, estimate_min=round(total / 60, 1), per_test_s=per, made_smaller=steps, plans=plans, calibration=cal)
    log("full run plan: " + json.dumps({k: v for k, v in info.items() if k != "calibration"}))
    if o.plan_only:
        print(json.dumps(info, indent=1))
        return
    RESULTS.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    deadline = t0 + o.budget * 60 - SESSION_S["restore"]
    system.begin(o.force)
    done = []
    try:
        for n in names:
            if time.time() > deadline:
                log(f"   {n}: skipped, the budget is used up")
                continue
            runner.run(module(n), quick=False, plan=plans[n], deadline=deadline, cal=cal)
            done.append(n)
    finally:
        info.update(started=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t0)), tests_run=done)
        if not o.no_restore:
            system.restore()
        info["total_min"] = round((time.time() - t0) / 60, 1)
        (RESULTS / "run.json").write_text(json.dumps(info, indent=1))
        module_correct().main(False)
        import summarize
        summarize.write(quick=False)
        log(f"== stream tests done in {info['total_min']} min (estimate {info['estimate_min']} min)")


if __name__ == "__main__":
    main()
