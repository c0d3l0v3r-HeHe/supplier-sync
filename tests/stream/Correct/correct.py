"""
Test 11. After every measurement, does TBO equal the supplier?     python3 tests/stream/Correct/correct.py [--quick]

The check itself runs at the end of every measurement of tests 0-10, once TBO has caught up (common/check.py): every listing's version,
removal, phone and star rating, every offer's version, price, availability and rooms left, nothing missing, nothing extra, and
evaluate.py's consistency checks. This script gathers those results from tests/results/stream/*.json into one table (correct_table.md
and C_correct_table.png). It changes nothing in the system.
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from common import plot, results   # noqa: E402

NAME, FOLDER = "correct", HERE
SUITES = ["overhead", "rate", "suppliers", "strong", "weak", "mix", "skew", "burst", "catalogue", "reconnect", "batch_and_stream"]


def rows(quick=False):
    out = []
    for s in SUITES:
        d = results.load(s, quick)
        for m in (d or {}).get("measurements", []):
            c = m.get("correct")
            if not c:
                continue
            out.append(dict(test=s, label=m["spec"].get("label"), ok=c["ok"], hotels=c["hotels"], offers=c["offers"],
                            missing=c["hotels_missing"] + c["offers_missing"], extra=c["hotels_extra"] + c["offers_extra"],
                            different=c["hotels_different"] + c["offers_different"], damaged=c["damaged"],
                            resent=sum((m.get("resent") or {}).values())))
    return out


def table(rs):
    t = ["| test | measurement | equal | hotels | offers | missing | extra | different | checks | sent twice (ignored) |",
         "|---|---|:---:|---:|---:|---:|---:|---:|---|---:|"]
    for r in rs:
        t.append(f"| {r['test']} | {r['label']} | {'yes' if r['ok'] else '**NO**'} | {r['hotels']:,} | {r['offers']:,} | {r['missing']} | {r['extra']} | "
                 f"{r['different']} | {', '.join(f'{k}: {v}' for k, v in r['damaged'].items()) or 'nothing found'} | {r['resent']:,} |")
    return t


def figure(rs, path, quick=False):
    if not rs:
        return plot.nothing(path, "TBO equals the suppliers", "no measurements yet")
    good = sum(r["ok"] for r in rs)
    fig, ax = plot.new(f"TBO equal to the supplier after {good} of {len(rs)} measurements",
                       "Checked value by value once TBO had caught up: hotels, removals, offers, prices, availability; plus evaluate.py's checks",
                       w=10, h=1.6 + 0.3 * (len(rs) + 1))
    ax.axis("off")
    cells = [[r["test"], r["label"] or "", "yes" if r["ok"] else "NO", f"{r['missing']}", f"{r['extra']}", f"{r['different']}", f"{r['resent']:,}"] for r in rs]
    tb = ax.table(cellText=cells, colLabels=["test", "measurement", "equal", "missing", "extra", "different", "sent twice"],
                  cellLoc="left", colLoc="left", bbox=[0, 0, 1, 1], colWidths=[0.17, 0.33, 0.08, 0.1, 0.1, 0.1, 0.12])
    tb.auto_set_font_size(False)
    tb.set_fontsize(9.5)
    for (i, j), c in tb.get_celld().items():
        c.set_edgecolor(plot.GRID)
        if i == 0:
            c.set_text_props(color=plot.INK2, fontweight="bold")
        elif j == 2 and cells[i - 1][2] == "NO":
            c.set_text_props(color=plot.CRITICAL, fontweight="bold")
    src = next((d for s in SUITES if (d := results.load(s, quick))), {})
    plot.footer(fig, dict(machine=src.get("machine", {}), started=src.get("started", ""), quick=quick, synthetic=src.get("synthetic")))
    plot.save(fig, path)


def main(quick=False):
    rs = rows(quick)
    folder = FOLDER if not quick else results.RESULTS / "quick" / FOLDER.name
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "correct_table.md").write_text("\n".join(table(rs)) + "\n")
    figure(rs, folder / "C_correct_table.png", quick)
    return rs


def summary(quick=False):
    rs = rows(quick)
    if not rs:
        return ["- not measured"]
    bad = [r for r in rs if not r["ok"]]
    return [f"- TBO equal to the supplier after **{len(rs) - len(bad)} of {len(rs)}** measurements" + (": " + ", ".join(f"{r['test']} / {r['label']}" for r in bad) + " differed" if bad else "."),
            ""] + table(rs)


if __name__ == "__main__":
    for r in main("--quick" in sys.argv):
        print(("ok   " if r["ok"] else "FAIL ") + f"{r['test']} / {r['label']}")
