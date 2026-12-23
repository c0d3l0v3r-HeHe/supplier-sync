"""
Writes tests/stream/Results.md from the result files (tests/results/stream/*.json).     python3 tests/stream/summarize.py [--quick]
With --quick it summarises the quick run into tests/results/stream/quick/Results.md (the folder's Results.md is for the full run).
"""
import importlib.util
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from common import results   # noqa: E402
from common.system import RESULTS   # noqa: E402

TESTS = [("overhead", "Overhead/overhead.py", "0. Checking overhead and the test supplier"), ("rate", "Rate/rate.py", "1. Rate of one supplier"),
         ("suppliers", "Suppliers/suppliers.py", "2. Number of suppliers"), ("strong", "Strong/strong.py", "3. Strong scaling"),
         ("weak", "Weak/weak.py", "4. Weak scaling"), ("mix", "Mix/mix.py", "5. Mix of changes"), ("skew", "Skew/skew.py", "6. One city vs 16 cities"),
         ("burst", "Burst/burst.py", "7. Burst"), ("catalogue", "Catalogue/catalogue.py", "8. Catalogue size"),
         ("reconnect", "Reconnect/reconnect.py", "9. Connection drops and an ingestor restart"),
         ("batch_and_stream", "BatchAndStream/batch_and_stream.py", "10. Batch and stream together")]


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, HERE / path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def write(quick=False):
    out_file = (RESULTS / "quick" / "Results.md") if quick else HERE / "Results.md"
    run = json.loads((RESULTS / "run.json").read_text()) if (RESULTS / "run.json").exists() and not quick else {}
    first = next((d for n, _, _ in TESTS if (d := results.load(n, quick))), None)
    lines = ["# Stream tests: results" + (" (QUICK run: short steps, not the real numbers)" if quick else ""), ""]
    if not first:
        lines += ["Not run yet. `python3 tests/stream/run_all.py --quick`, then `python3 tests/stream/run_all.py`.", ""]
    else:
        m = first["machine"]
        lines += [f"Measured {first['started'][:16]} on {m.get('cpu')}, {m.get('threads')} threads, {m.get('ram_gb')} GB RAM, {m.get('os')}, "
                  f"Docker {m.get('docker')}, power: {m.get('power')} ({m.get('power_profile')}). Every number belongs to this machine.", ""]
        if run:
            lines += [f"Full run: {run.get('total_min')} min (estimate {run.get('estimate_min')} min, budget {run.get('budget_min')} min)"
                      + (". Made smaller to fit: " + "; ".join(s["step"] for s in run["made_smaller"]) if run.get("made_smaller") else "") + ".", ""]
            if run.get("parts"):
                lines += [f"The run went in {len(run['parts'])} parts:", ""]
                lines += [f"- {p.get('started', '')[11:16]}: {', '.join(p.get('tests') or ['nothing kept'])}" + (f". {p['note']}" if p.get("note") else "")
                          for p in run["parts"]]
                lines += [""]
        lines += ["How each test works, and what it assumes: [README.md](README.md).", ""]
    for name, path, title in TESTS:
        lines += [f"## {title}", ""]
        d = results.load(name, quick)
        if not d:
            lines += ["Not measured yet.", ""]
            continue
        mod = load(path, f"sum_{name}")
        try:
            lines += mod.summary(d)
        except Exception as e:
            lines += [f"(summary failed: {type(e).__name__}: {e})"]
        failed = [m for m in d.get("measurements", []) if "error" in m]
        skipped = [m for m in d.get("measurements", []) if "skipped" in m]
        if failed:
            lines += ["", "Failed: " + "; ".join(f"{m['spec'].get('label')}: {m['error']}" for m in failed)]
        if skipped:
            lines += ["", "Skipped (no time left): " + ", ".join(str(m["spec"].get("label")) for m in skipped)]
        folder = Path(path).parent
        pngs = sorted((HERE / folder).glob("*.png")) if not quick else sorted((RESULTS / "quick" / folder.name).glob("*.png"))
        if pngs:
            lines += ["", " ".join(f"![{p.stem}]({(str(folder) + '/' + p.name) if not quick else (folder.name + '/' + p.name)})" for p in pngs)]
        lines.append("")
    lines += ["## 11. Correct after every measurement", ""]
    c = load("Correct/correct.py", "sum_correct")
    lines += c.summary(quick)
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text("\n".join(lines) + "\n")
    return out_file


if __name__ == "__main__":
    print(write("--quick" in sys.argv))
