"""
Every whole-database merge test, cheapest first, within a time budget.     python3 tests/whole_db_merge/run_all.py [--quick] [--budget 45]

  --quick        small sizes and one run of every suite: checks everything works and measures how long each step takes;
                 prints the estimate for the full run and the plan that fits the budget
  (no option)    the full run. Uses the quick run's timings (runs the quick run first if there are none) to estimate every measurement;
                 if the full plan needs more than --budget minutes it is made smaller, in this order, until it fits --target:
                 3 -> 2 strong-scaling runs, no 100k dump, no 16 workers, no 10k city, 1 strong-scaling run, no 8/8 weak point, ...
                 Then runs the suites cheapest first (and within a suite smallest first); a measurement that would not finish
                 before the deadline is skipped, so a cut-short run still has its smaller points. Results are saved after every
                 measurement (tests/results/whole_db_merge/), the log goes to tests/results/whole_db_merge.log, the figures into each
                 suite's folder, and summarize.py writes Results.md.
  --plan-only    print the estimate and plan, run nothing
  --suites a,b   only these (strong, weak, dump, skew, accuracy)

The run empties TBO's database many times (see common/system.py); the suppliers are paused meanwhile. At the end the system is left
with A, B, C and the tours merged and the default number of workers (or as it is, with --no-restore).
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
from common import results, runner, system   # noqa: E402
from common.system import RESULTS, log   # noqa: E402

FILES = {"accuracy": "Accuracy/accuracy.py", "strong": "Strong/strong.py", "weak": "Weak/weak.py", "dump": "Dump/dump.py", "skew": "Skew/skew.py"}
OVERHEAD_S = 240           # full reset at the start, restore at the end


def module(name):
    spec = importlib.util.spec_from_file_location(name, HERE / FILES[name])
    m = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str((HERE / FILES[name]).parent))
    spec.loader.exec_module(m)
    return m


def drop(p, suite, key, value):
    if suite in p and value in p[suite][key] and len(p[suite][key]) > 1:
        p[suite][key] = [x for x in p[suite][key] if x != value]
        return True
    return False


def fewer_runs(p, n):
    if "strong" in p and p["strong"]["runs"] > n:
        p["strong"]["runs"] = n
        return True
    return False


SHRINK = [   # least important first
    ("strong scaling: 2 runs per point instead of 3", lambda p: fewer_runs(p, 2)),
    ("dump size: without 100k hotels per supplier", lambda p: drop(p, "dump", "sizes", 100000)),
    ("strong scaling: without 16 workers", lambda p: drop(p, "strong", "workers", 16)),
    ("large city: without 10k hotels", lambda p: drop(p, "skew", "sizes", 10000)),
    ("strong scaling: 1 run per point", lambda p: fewer_runs(p, 1)),
    ("weak scaling: without 8 workers", lambda p: drop(p, "weak", "n", 8)),
    ("strong scaling: only 3 suppliers", lambda p: drop(p, "strong", "sets", "6 suppliers")),
    ("dump size: without 10k hotels per supplier", lambda p: drop(p, "dump", "sizes", 10000)),
]


def estimates(mods, plans, cal):
    out = {}
    for n, m in mods.items():
        c = cal.get(n)
        out[n] = [(s, (m.estimate(s, c) if c else None) or 60.0) for s in m.measurements(plans[n])]
    return out


def total(est):
    return OVERHEAD_S + sum(t for v in est.values() for _, t in v)


def choose(mods, cal, budget, target):
    plans = {n: m.plan(False) for n, m in mods.items()}
    full = total(estimates(mods, plans, cal))
    cuts = []
    if full > budget * 60:
        for why, f in SHRINK:
            if total(estimates(mods, plans, cal)) <= target * 60:
                break
            p = copy.deepcopy(plans)
            if f(p):
                plans = p
                cuts.append(why)
    return plans, full, cuts, estimates(mods, plans, cal)


def show(full, cuts, est):
    log(f"estimate for the full plan: {full / 60:.0f} min")
    for c in cuts:
        log(f"  cut: {c}")
    for n, v in sorted(est.items(), key=lambda x: sum(t for _, t in x[1])):
        log(f"  {n:9s} {sum(t for _, t in v) / 60:5.1f} min  {len(v)} measurements")
    log(f"  chosen plan: {total(est) / 60:.0f} min with start and restore")


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--quick", action="store_true")
    a.add_argument("--budget", type=float, default=45, help="minutes the full run may take (default 45)")
    a.add_argument("--target", type=float, default=38, help="if the full plan is over budget, shrink it to this many minutes (default 38)")
    a.add_argument("--plan-only", action="store_true")
    a.add_argument("--suites", default=",".join(FILES))
    a.add_argument("--force", action="store_true", help="go on even if reviews have been decided (the resets lose them)")
    a.add_argument("--no-restore", action="store_true")
    o = a.parse_args()
    mods = {n: module(n) for n in o.suites.split(",")}
    cal = {n: results.load(n, quick=True) for n in mods}
    if o.plan_only:
        return show(*choose(mods, {k: v for k, v in cal.items() if v}, o.budget, o.target)[1:])

    t0 = time.time()
    system.begin(o.force)
    model = system.DB.query("SELECT coalesce((SELECT version FROM model_activation ORDER BY id DESC LIMIT 1), 1)")[0][0]
    meta = dict(started=time.strftime("%Y-%m-%d %H:%M:%S"), quick=o.quick, model_version=int(model), budget_min=o.budget, suites=list(mods))
    try:
        if o.quick or not all(cal.values()):
            log("== quick run of every suite (small sizes, 1 run)")
            for n, m in mods.items():
                cal[n] = runner.run(m, quick=True)
            meta["quick_minutes"] = round((time.time() - t0) / 60, 1)
            if o.quick:
                plans, full, cuts, est = choose(mods, cal, o.budget, o.target)
                show(full, cuts, est)
                meta.update(full_estimate_min=round(full / 60, 1), cuts=cuts, plans=plans, chosen_estimate_min=round(total(est) / 60, 1))
        if not o.quick:
            run_full(o, mods, cal, meta)
    finally:
        if not o.no_restore:
            try:
                system.restore()
            except Exception as e:
                log("restore failed:", e, "- run sh tests/fresh.sh")
        meta["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
        meta["total_minutes"] = round((time.time() - t0) / 60, 1)
        RESULTS.mkdir(parents=True, exist_ok=True)
        (RESULTS / ("run_quick.json" if o.quick else "run.json")).write_text(json.dumps(meta, indent=1))
        log(f"finished in {meta['total_minutes']} min")
    import summarize
    summarize.main(o.quick)


def run_full(o, mods, cal, meta):
    plans, full, cuts, est = choose(mods, cal, o.budget, o.target)
    show(full, cuts, est)
    meta.update(full_estimate_min=round(full / 60, 1), cuts=cuts, plans=plans, chosen_estimate_min=round(total(est) / 60, 1))
    start = time.time()
    deadline = start + o.budget * 60 - 150
    for n in sorted(mods, key=lambda n: sum(t for _, t in est[n])):
        runner.run(mods[n], plan=plans[n], deadline=deadline, cal=cal[n])
    meta["minutes"] = round((time.time() - start) / 60, 1)


if __name__ == "__main__":
    main()
