"""
Figures and Results.md from the result files, without touching the system.

    python3 tests/batch_api/summarize.py                     tests/results/batch_api/*.json -> figures + Results.md
    python3 tests/batch_api/summarize.py --quick             the quick run's results (Results.md is not written)
    python3 tests/batch_api/summarize.py --results DIR --out DIR --md FILE     somewhere else (used for the offline layout check)
"""
import argparse
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from common import results as R   # noqa: E402
from common import suite   # noqa: E402
from common.delay import says   # noqa: E402

TESTS = {"ceiling": "Ceiling/ceiling.py", "strong": "Strong/strong.py", "weak": "Weak/weak.py", "maxrate": "MaxRate/maxrate.py", "mix": "Mix/mix.py"}


def f(x, d=1, unit=""):
    return "–" if x is None else (f"{x:,.{d}f}{unit}" if isinstance(x, (int, float)) else str(x))


def table(head, rows):
    return "\n".join(["| " + " | ".join(head) + " |", "|" + "|".join("---" for _ in head) + "|"] + ["| " + " | ".join(map(str, r)) + " |" for r in rows])


def markdown(d, run):
    out = ["# Batch API tests: results", ""]
    any_data = next((x for x in d.values() if x), None)
    if not any_data:
        return "\n".join(out + ["Not run yet. How to run them and what they measure: [README.md](README.md).", ""])
    m = any_data.get("machine", {})
    out += [f"Measured on {m.get('cpu', '?')}, {m.get('threads')} threads, {m.get('ram_gb')} GB RAM, Docker {m.get('docker', '?')}, "
            f"{any_data.get('started', '')[:10]}. One laptop: the numbers belong to it. Each worker runs 4 threads, so a few workers "
            "can already fill the 16 hardware threads: \"cores busy\" is the CPU used by workers, ingestor, PostgreSQL and Kafka together.", ""]
    if any(x.get("synthetic") for x in d.values() if x):
        out += ["**SIMULATED NUMBERS: this file was made from made-up results to check the layout. Nothing here was measured.**", ""]
    if run:
        out += [f"Plan: **{run.get('plan', '?')}** (estimated {f(sum((run.get('estimate_s') or {}).values()) / 60)} min). "
                f"Full run {f(run.get('full_min'))} min, quick run {f(run.get('quick_min'))} min, restore {f(run.get('restore_min'))} min, "
                f"total {f(run.get('total_min'))} min.", ""]

    c = d.get("ceiling")
    out += ["## 0–1  Supplier check and ceilings", ""]
    if c and c.get("workers"):
        ing, wk, sup = c["ingestor"], c["workers"], c["supplier"]
        u = ing.get("usage") or {}
        out += [table(["Part", "Changes per second", "Note"], [
            ["Load supplier (alone)", f(sup["per_s"], 0), f"{f(sup.get('vs_ingestor'), 1)}x the ingestor's ceiling ({'enough' if sup.get('ok_vs_ingestor') else 'NOT 3x: tests may measure the supplier'})"],
            ["Ingestor (workers stopped)", f(ing.get("ingestor_per_s"), 0), f"its process {f(u.get('ingestor_cpu_mean_pct'), 0)}% of one core (peak {f(u.get('ingestor_cpu_peak_pct'), 0)}%)"],
            [f"{c['settings']['workers']} workers (Kafka full)", f(wk.get("workers_per_s"), 0), f"started saving {f(wk.get('start_s'))} s after the scale command"]]), "",
            f"**Verdict:** {says(c['verdict'])}", "",
            "![](Ceiling/K1_ceilings.png)", "", "![](Ceiling/K2_ingestor_cpu.png)", ""]
    else:
        out += ["Not measured.", ""]

    s = d.get("strong")
    out += ["## 2  Strong scaling: the same backlog, more workers", ""]
    fig = suite("Strong/strong.py").figures(s) if s else None
    if fig:
        pts, _ = fig
        out += [f"{s['settings']['n']:,} changes, 80% prices / 20% hotel changes.", "",
                table(["Workers", "Time to clear", "Changes/s", "Speed-up", "Efficiency", "Ingestor part", "Cores busy", "Waited for the poll"],
                      [[p["workers"], f(p["clear_s"], 1, " s"), f(p["per_s"], 0), f(p["speedup"], 2, "x"), f(p["efficiency"], 2), f(p.get("ingest_s"), 1, " s"),
                        f((p.get("usage") or {}).get("busy_cores"), 1), f(p.get("first_read_s"), 1, " s")] for p in pts]), "",
                "![](Strong/S1_time_vs_workers.png)", "", "![](Strong/S2_speedup_efficiency.png)", "", "![](Strong/S3_time_split.png)", ""]
    else:
        out += ["Not measured.", ""]

    w = d.get("weak")
    out += ["## 3  Weak scaling: the same work per worker", ""]
    if w and w.get("points"):
        out += [f"{w['settings']['per_worker']} changes per second per worker for {w['settings']['seconds']} s (first {w['settings']['warm']} s not counted).", "",
                table(["Workers", "Changes/s", "Cores busy", "Behind: median", "95%", "Worst", "Changes behind (median)", "Still growing?", "Caught up after the end"],
                      [[p["workers"], f(p["rate"], 0), f((p.get("usage") or {}).get("busy_cores"), 1), f(p["steady"].get("median_s"), 1, " s"), f(p["steady"].get("p95_s"), 1, " s"), f(p["steady"].get("worst_s"), 1, " s"),
                        f(p["steady"].get("median_changes"), 0), "yes" if p.get("growing") else "no", f(p.get("catch_up_s"), 1, " s")] for p in w["points"] if p.get("steady")]), "",
                "Up to about 5 s behind is the batch feed's poll interval, not a delay of the system.", "",
                "![](Weak/W1_delay_over_time.png)", "", "![](Weak/W2_delay_vs_workers.png)", ""]
    else:
        out += ["Not measured.", ""]

    x = d.get("maxrate")
    out += ["## 4  The most it keeps up with", ""]
    if x and x.get("points"):
        head = (f"**{x['settings']['workers']} workers keep up with {x['keeps_up_to']:,} changes per second**" if x.get("keeps_up_to") else "**It did not keep up with the lowest rate.**")
        if x.get("first_not_kept"):
            head += f"; at {x['first_not_kept']:,}/s the delay kept growing."
        elif x.get("note"):
            head += f" ({x['note']})."
        out += [head, "", table(["Rate", "Behind at the end of the step", "95% in the second half", "Rising (s per s)", "Result"],
                                [[f(p["rate"], 0), f(p.get("end_behind_s"), 1, " s"), f(p["steady"].get("p95_s"), 1, " s"), f(p.get("growth_s_per_s"), 2),
                                  "fell behind" if p["growing"] else "kept up"] for p in x["points"]]), "",
                "![](MaxRate/M1_delay_vs_rate.png)", "", "![](MaxRate/M2_delay_over_time.png)", ""]
    else:
        out += ["Not measured.", ""]

    mx = d.get("mix")
    out += ["## 5  The mix of changes", ""]
    if mx and mx.get("points"):
        cst = mx.get("cost") or {}
        out += [table(["Mix", "Time to clear", "Changes/s"], [[p["label"], f(p.get("clear_s"), 1, " s"), f(p.get("per_s"), 0)] for p in mx["points"]]), ""]
        if cst.get("hotel_vs_price"):
            out += [f"Worked out from the three: a price change costs about {f(cst['price_ms'], 3)} ms of the whole system's time, a hotel change about "
                    f"{f(cst['hotel_ms'], 3)} ms, **{cst['hotel_vs_price']:.1f}x** as much. (If the ingestor is the bottleneck, this is the ingestor's cost, not the workers'.)", ""]
        out += ["![](Mix/X1_changes_per_s.png)", ""]
    else:
        out += ["Not measured.", ""]

    out += ["## 6  Correct", ""]
    corr = [dict(p, test=t) for t in TESTS for p in ((d.get(t) or {}).get("correct") or [])]
    if corr:
        rows = suite("Correct/correct.py").rows(corr)
        bad = [r for r in rows if not r["ok"]]
        out += [f"**{len(rows) - len(bad)} of {len(rows)} checks passed.** After every measurement, once caught up: TBO's offers and hotels against the "
                "load suppliers' current data, value by value, and evaluate.py's damage checks.", "",
                table(["After", "Result", "Offers in TBO", "Missing", "Extra", "Wrong values", "Damage"],
                      [[r["label"], "PASS" if r["ok"] else "FAIL", f(r["offers"], 0), r["missing"], r["extra"], r["wrong"], r["damage"]] for r in rows]), ""]
    else:
        out += ["Not measured.", ""]

    cpu = [(t, (d.get(t) or {}).get("sampler_cpu_s")) for t in TESTS]
    seg_cpu = sum(p.get("sampler_cpu_s") or 0 for t in TESTS for p in ((d.get(t) or {}).get("points") or []))
    out += ["## What measuring cost", "", f"The sampler (one small query every 0.5 s through one open connection, CPU files every 0.5 s) used "
            f"{f(seg_cpu + sum(v or 0 for _, v in cpu), 1)} s of CPU over the whole run.", ""]
    return "\n".join(out)


def main(argv=None):
    a = argparse.ArgumentParser()
    a.add_argument("--quick", action="store_true")
    a.add_argument("--results", type=Path)
    a.add_argument("--out", type=Path, help="figures go to OUT/<Test>/ instead of the test folders")
    a.add_argument("--md", type=Path)
    args = a.parse_args(argv)
    base = args.results or R.folder(args.quick)
    d = {k: R.load(k, base=base) for k in TESTS}
    for k, path in TESTS.items():
        folder = path.split("/")[0]
        suite(path).plot(d[k], (args.out / folder) if args.out else (HERE / folder if not args.quick else base / "figures" / folder))
    if args.quick and not args.md:
        return
    run = json.loads((base / "run_all.json").read_text()) if (base / "run_all.json").exists() else None
    md = args.md or HERE / "Results.md"
    md.write_text(markdown(d, run) + "\n")
    print(f"wrote {md}")


if __name__ == "__main__":
    main()
