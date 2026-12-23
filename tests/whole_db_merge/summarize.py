"""
Writes the results summaries from the saved results:             python3 tests/whole_db_merge/summarize.py [--quick]
  tests/whole_db_merge/Results.md            every suite, short
  tests/whole_db_merge/Accuracy/Results.md   the accuracy tests in detail
With --quick: the quick run's results, into tests/results/whole_db_merge/quick/ instead.
Every number comes from tests/results/whole_db_merge/*.json.
"""
import importlib.util
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from common import results   # noqa: E402
from common.system import RESULTS   # noqa: E402

FILES = {"strong": "Strong/strong.py", "weak": "Weak/weak.py", "dump": "Dump/dump.py", "skew": "Skew/skew.py", "accuracy": "Accuracy/accuracy.py",
         "baseline": "Baseline/baseline.py"}
TITLES = {"strong": "Strong scaling: the same work, more workers", "weak": "Weak scaling: more work and more workers together",
          "dump": "Dump size: bigger whole-database dumps", "skew": "One very large city: the skew", "accuracy": "Accuracy", "baseline": "Baseline: one program instead of the pipeline"}
FIGURES = {"strong": ["S1_time_vs_workers", "S2_speedup", "S3_efficiency", "S4_fast_threads"], "weak": ["W1_time_vs_workers", "W2_efficiency", "W3_throughput"],
           "dump": ["D1_time_vs_size", "D2_throughput", "D3_stages"], "skew": ["C1_work_per_worker", "C2_one_city_vs_16", "C3_time_vs_city_size", "C4_memory_vs_city_size"],
           "accuracy": ["A1_simple_matchers", "A2_error_causes"], "baseline": ["B1_time", "B2_f1"]}


def module(name):
    spec = importlib.util.spec_from_file_location(name, HERE / FILES[name])
    m = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str((HERE / FILES[name]).parent))
    spec.loader.exec_module(m)
    return m


def machine_line(data):
    m = next((d["machine"] for d in data.values() if d), None)
    if not m:
        return "Not run yet."
    return (f"{m['cpu']} ({m['threads']} threads), {m['ram_gb']} GB RAM, {m['os']}, Linux {m['kernel']}, Docker {m['docker']}, "
            f"power: {m['power'] or 'unknown'}{', profile ' + m['power_profile'] if m.get('power_profile') else ''}; code at {m['commit']}"
            f"{' with uncommitted changes' if m.get('uncommitted_changes') else ''}.")


def main(quick=False):
    # the skew test's current results are after the large-city fix; the ones from before it (skew.json) are drawn next to them
    data = {n: results.load(n, quick) for n in FILES}
    data["skew"] = results.load("skew_after_fix", quick) or data["skew"]
    run = RESULTS / ("run_quick.json" if quick else "run.json")
    meta = json.loads(run.read_text()) if run.exists() else {}
    out_dir = RESULTS / "quick" if quick else HERE
    lines = ["# Whole-database merge: results", "",
             "What the tests in this folder measured. How each test works is in [README.md](README.md). Every number below is read from "
             "`tests/results/whole_db_merge/*.json`, written by `summarize.py`.", "",
             "All suppliers are simulated, and every time belongs to the machine it ran on:", "", f"- **Machine:** {machine_line(data)}"]
    if meta:
        lines.append(f"- **Run:** {meta.get('started', '?')} to {meta.get('finished', '?')} ({meta.get('total_minutes', '?')} min in all); "
                     f"matcher model version {meta.get('model_version', '?')} active.")
        if meta.get("cuts"):
            lines.append(f"- **Plan made smaller to fit {meta.get('budget_min')} minutes** (full plan estimated at {meta.get('full_estimate_min')} min): "
                         + "; ".join(meta["cuts"]) + ".")
    if meta.get("note"):
        lines.append(f"- **Note:** {meta['note']}")
    if quick:
        lines.append("- **QUICK RUN:** small sizes and one run each; for checking the tests and the time budget, not for quoting.")
    lines.append("")
    for n in FILES:
        lines += [f"## {TITLES[n]}", ""]
        d = data[n]
        if not d:
            lines += ["Not run yet.", ""]
            continue
        m = module(n)
        figs = [f for f in FIGURES[n] if (out_fig(n, quick) / f"{f}.png").exists()]
        if figs and n != "accuracy":
            lines.append("Figures: " + " · ".join(f"[{f.split('_')[0]}]({module_folder(n)}/{f}.png)" for f in figs))
            lines.append("")
        lines += [m.summary(d), ""]
        if n != "strong":                          # strong lists its own
            bad = [x for x in d["measurements"] if "error" in x or "skipped" in x]
            for x in bad:
                lines.append(f"- Not measured: {x['spec']}: {x.get('error') or x.get('skipped')}")
            if bad:
                lines.append("")
    (out_dir / "Results.md").parent.mkdir(parents=True, exist_ok=True)
    (out_dir / "Results.md").write_text("\n".join(lines).rstrip() + "\n")
    acc = data["accuracy"]
    acc_dir = out_dir / "Accuracy"
    acc_dir.mkdir(parents=True, exist_ok=True)
    text = ["# Accuracy of the whole-database merge: results", "",
            "How the tests work: [../README.md](../README.md#accuracy). Every number is read from `tests/results/whole_db_merge/accuracy.json`.", "",
            f"- **Machine:** {machine_line(data)}", ""]
    text.append(module("accuracy").detail(acc) if acc else "Not run yet.")
    (acc_dir / "Results.md").write_text("\n".join(text).rstrip() + "\n")
    print(f"wrote {out_dir / 'Results.md'} and {acc_dir / 'Results.md'}")


def module_folder(n):
    return Path(FILES[n]).parent.name


def out_fig(n, quick):
    return (RESULTS / "quick" / module_folder(n)) if quick else HERE / module_folder(n)


if __name__ == "__main__":
    main("--quick" in sys.argv)
