"""
Runs one test's measurements in order, saving after each, within a deadline; the command line every test script shares; and the time
estimate of a measurement from a quick run's timings.

A test module has: NAME, FOLDER, plan(quick), prepare(plan), measurements(plan) -> [spec], measure(spec) -> dict, figures(data, folder),
summary(data) -> markdown lines. A spec carries what the estimate needs: release_s, rate, workers, and setup_hotels / restart if any.
"""
import argparse
import json
import statistics
import time
import traceback

from . import results, system
from .session import SESSION
from .system import RESULTS, log

CAL_FILE = RESULTS / "calibration.json"
DEFAULTS = dict(overhead_s=14.0, scale_s=25.0, merge_hotels_per_s=600.0, restart_s=30.0, cap={}, cap16=3000.0)


def figure_folder(mod, quick):
    return RESULTS / "quick" / mod.FOLDER.name if quick else mod.FOLDER


def calibration():
    if CAL_FILE.exists():
        return dict(DEFAULTS, **json.loads(CAL_FILE.read_text()))
    return dict(DEFAULTS)


def make_calibration(datas):
    """From the quick run: the fixed time around every measurement, worker scaling, merging, and how many changes per second each
    worker count saved at most (a lower bound of what it can do: used to estimate how long a backlog takes to drain)."""
    over, scale, cap, merge = [], [], {}, []
    for d in datas:
        for m in d.get("measurements", []):
            if "error" in m or "skipped" in m:
                continue
            busy = m.get("measured_s", 0) + (m.get("drained_after_s") or 0) + (m.get("scale_s") or 0) + (m.get("setup_s") or 0)
            over.append(max(0.0, m.get("wall_s", 0) - busy))
            if m.get("scale_s"):
                scale.append(m["scale_s"])
            w = str(m.get("workers"))
            if m.get("saved_per_s_during_release"):
                cap[w] = max(cap.get(w, 0), m["saved_per_s_during_release"])
            if m.get("setup_s") and m.get("setup_hotels"):
                merge.append(m["setup_hotels"] / m["setup_s"])
    cal = dict(overhead_s=round(statistics.median(over), 1) if over else DEFAULTS["overhead_s"],
               scale_s=round(statistics.median(scale), 1) if scale else DEFAULTS["scale_s"],
               merge_hotels_per_s=round(statistics.median(merge), 1) if merge else DEFAULTS["merge_hotels_per_s"],
               restart_s=DEFAULTS["restart_s"], cap=cap, cap16=max([cap.get("16", 0), cap.get("20", 0), DEFAULTS["cap16"] / 3]))
    CAL_FILE.parent.mkdir(parents=True, exist_ok=True)
    CAL_FILE.write_text(json.dumps(cal, indent=1))
    return cal


def estimate(spec, cal):
    """Seconds one measurement takes: release + catching up (or the cap, then draining with 16 workers) + fixed time + scaling + setup."""
    rel, rate, w = spec.get("release_s", 30), spec.get("rate", 1000), spec.get("workers", 16)
    caps = {int(k): v for k, v in cal.get("cap", {}).items()}
    cap = caps.get(w) or (max(caps.values()) * min(1, w / 16) if caps else cal["cap16"] * min(1, w / 16))
    cap = max(cap, 50.0)
    s = rel + 2.0 + cal["overhead_s"]
    if rate > cap:
        backlog = (rate - cap) * rel
        wait = max(20.0, 0.5 * rel)
        s += min(wait, backlog / cap) + max(0.0, backlog - wait * cap) / max(cal["cap16"], 50.0)
    if spec.get("scales"):
        s += cal["scale_s"]
    if spec.get("setup_hotels"):
        s += spec["setup_hotels"] / max(50.0, cal["merge_hotels_per_s"]) + 10
    if spec.get("restart"):
        s += cal["restart_s"]
    return s


def run(mod, quick=False, plan=None, deadline=None, cal=None):
    plan = plan or mod.plan(quick)
    store = results.Store(mod.NAME, quick, plan)
    log(f"== {mod.NAME}{' (quick)' if quick else ''}: {json.dumps(plan)}")
    t = time.time()
    try:
        mod.prepare(plan)
    except Exception as e:
        log(f"   setup of {mod.NAME} FAILED: {type(e).__name__}: {e}")
        store.add(dict(spec="setup", error=f"{type(e).__name__}: {e}", trace=traceback.format_exc()[-2000:]))
        return store.data
    setup_s = round(time.time() - t, 1)
    first = True
    prev_w = system.STATE["workers"]
    for spec in mod.measurements(plan):
        spec = dict(spec, scales=spec.get("workers", 16) != prev_w)
        est = estimate(spec, cal) if cal else None
        if deadline and est and time.time() + est > deadline:
            log(f"   skipped {spec['label']}: needs about {est:.0f} s, {max(0, deadline - time.time()):.0f} s left")
            store.add(dict(spec=_plain(spec), skipped=f"not enough time left (estimate {est:.0f} s)"))
            continue
        t = time.time()
        try:
            m = mod.measure(spec)
            m["wall_s"] = round(time.time() - t, 1)
            if first:
                m["setup_s"], m["setup_hotels"] = setup_s, spec.get("setup_hotels")
                first = False
            if est:
                m["estimated_s"] = round(est, 1)
            store.add(dict(spec=_plain(spec), **m))
            prev_w = system.STATE["workers"]
            d = m.get("delay", {})
            log(f"   {spec['label']}: {m.get('changes')} changes, median {d.get('median_s')} s, 95% {d.get('p95_s')} s, worst {d.get('worst_s')} s, "
                f"keeps up {m.get('keeps_up')}, correct {m.get('correct', {}).get('ok')}, {m['wall_s']} s in all" + (f" (estimate {est:.0f} s)" if est else ""))
        except Exception as e:
            log(f"   {spec['label']} FAILED: {type(e).__name__}: {e}")
            store.add(dict(spec=_plain(spec), error=f"{type(e).__name__}: {e}", trace=traceback.format_exc()[-2000:], wall_s=round(time.time() - t, 1)))
            try:
                from . import point
                point.settle(300)
            except Exception as e2:
                log("   the system did not settle after the failure:", e2)
    try:
        mod.figures(store.data, figure_folder(mod, quick))
    except Exception as e:
        log(f"   figures for {mod.NAME} failed: {type(e).__name__}: {e}\n{traceback.format_exc()[-1500:]}")
    return store.data


def _plain(spec):
    return {k: v for k, v in spec.items() if k not in ("at", "parts")}


def main(mod):
    a = argparse.ArgumentParser(description=mod.__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--quick", action="store_true", help="short steps and few points: checks the test and times it")
    a.add_argument("--plot-only", action="store_true", help="only draw the figures again from the saved results")
    a.add_argument("--force", action="store_true", help="go on even if reviews have been decided (the reset loses them)")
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


__all__ = ["SESSION", "run", "main", "estimate", "calibration", "make_calibration"]
