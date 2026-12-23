"""Runs one suite's measurements in order, saving after each, within a deadline; and the command line every suite script shares.

A suite module has: NAME, FOLDER, plan(quick), measurements(plan), measure(spec), estimate(spec, quick_data) and figures(data, folder);
optionally prepare(plan) (made once per session, before the first measurement)."""
import argparse
import time
import traceback

from . import results, system
from .system import RESULTS, log


def figure_folder(mod, quick):
    return RESULTS / "quick" / mod.FOLDER.name if quick else mod.FOLDER


def run(mod, quick=False, plan=None, deadline=None, cal=None):
    """deadline: time.time() by which the suite must end; a measurement that would not finish in time is skipped (and saved as skipped)."""
    plan = plan or mod.plan(quick)
    store = results.Store(mod.NAME, quick, plan)
    log(f"== {mod.NAME}{' (quick)' if quick else ''}: {plan}")
    system.DEADLINE["at"] = deadline
    if hasattr(mod, "prepare"):
        mod.prepare(plan)
    for spec in mod.measurements(plan):
        # the quick run's timings, and this run's own so far (a curve seen at bigger sizes predicts better)
        est = mod.estimate(spec, dict(cal, measurements=cal["measurements"] + store.data["measurements"])) if cal else None
        if deadline and est and time.time() + est > deadline:
            log(f"   skipped {spec}: needs about {est:.0f} s, {max(0, deadline - time.time()):.0f} s left")
            store.add(dict(spec=spec, skipped=f"not enough time left (estimate {est:.0f} s)"))
            continue
        t = time.time()
        try:
            m = mod.measure(spec)
            m["wall_s"] = round(time.time() - t, 1)
            if est:
                m["estimated_s"] = round(est, 1)
            store.add(dict(spec=spec, **m))
            log(f"   {spec} -> {m.get('seconds')} s merge, {m['wall_s']} s in all" + (f" (estimate was {est:.0f} s)" if est else ""))
        except Exception as e:
            log(f"   {spec} FAILED: {type(e).__name__}: {e}")
            store.add(dict(spec=spec, error=f"{type(e).__name__}: {e}", trace=traceback.format_exc()[-2000:], wall_s=round(time.time() - t, 1)))
            try:
                system.full_reset()                  # start the next one from a known state
            except Exception as e2:
                log("   full reset after the failure failed too:", e2)
                raise
    try:
        mod.figures(store.data, figure_folder(mod, quick))
    except Exception as e:
        log(f"   figures for {mod.NAME} failed: {type(e).__name__}: {e}\n{traceback.format_exc()[-1500:]}")
    return store.data


def main(mod):
    a = argparse.ArgumentParser(description=mod.__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--quick", action="store_true", help="small sizes, one run: checks the test and measures how long the full one takes")
    a.add_argument("--plot-only", action="store_true", help="only draw the figures again from the saved results")
    a.add_argument("--force", action="store_true", help="go on even if reviews have been decided (the resets lose them)")
    a.add_argument("--no-restore", action="store_true", help="leave the system as the last measurement left it")
    o = a.parse_args()
    if o.plot_only:
        data = results.load(mod.NAME, o.quick)
        if not data:
            raise SystemExit(f"no results for {mod.NAME} yet")
        return mod.figures(data, figure_folder(mod, o.quick))
    system.begin(o.force)
    try:
        run(mod, o.quick)
    finally:
        if not o.no_restore:
            system.restore()
