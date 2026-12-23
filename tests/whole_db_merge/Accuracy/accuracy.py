"""
The accuracy tests, in the order that needs fewest resets:      python3 tests/whole_db_merge/Accuracy/accuracy.py [--quick]

  order A,B,C  ->  simple_matchers, error_causes (on that merged state)  ->  order C,B,A  ->  order B,A,C  ->  order together
  ->  merge_twice  ->  hundred_changed (on that state)
Each test is also a script of its own (order.py, merge_twice.py, ...). Results: tests/results/whole_db_merge/accuracy.json;
figures A1 (simple matchers) and A2 (errors by cause) in this folder; the summary in Results.md.
"""
import argparse
import sys
import time
from pathlib import Path

FOLDER = HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))
from common import plot, results, runner, system   # noqa: E402
import error_causes   # noqa: E402
import hundred_changed   # noqa: E402
import merge_twice   # noqa: E402
import order   # noqa: E402
import simple_matchers   # noqa: E402

NAME = "accuracy"
FULL = ["order:A,B,C", "simple_matchers", "error_causes", "order:C,B,A", "order:B,A,C", "order:together", "merge_twice", "hundred_changed"]
QUICK = ["order:A,B,C", "simple_matchers", "error_causes", "merge_twice", "hundred_changed"]
_first = {}


def plan(quick=False):
    return dict(steps=QUICK if quick else FULL, workers=4)


def measurements(p):
    return [dict(step=s) for s in p["steps"]]


def measure(spec):
    s = spec["step"]
    if s.startswith("order:"):
        r = order.measure(s.split(":", 1)[1], _first.get("ref"))
        _first.setdefault("ref", r)
        return r
    t = time.time()
    r = {"simple_matchers": simple_matchers.measure, "error_causes": error_causes.measure, "merge_twice": merge_twice.measure,
         "hundred_changed": hundred_changed.measure}[s]()
    r.setdefault("seconds", round(time.time() - t, 1))
    return r


def estimate(spec, cal):
    by = {m["spec"]["step"]: m for m in cal["measurements"] if "wall_s" in m and "error" not in m}
    m = by.get(spec["step"]) or (by.get("order:A,B,C") if spec["step"].startswith("order:") else None)
    return m["wall_s"] * 1.1 + 3 if m else None


def latest(d):
    out = {}
    for m in d["measurements"]:
        if "error" not in m and "skipped" not in m:
            out[m["spec"]["step"]] = m
    return out


# ------------------------------------------------------------------ figures
def figures(d, folder):
    got = latest(d)
    sm, ec = got.get("simple_matchers"), got.get("error_causes")
    if sm:
        import numpy as np
        names = list(sm["methods"])
        fig, ax = plot.new("A1  The trained matcher against simpler rules", "Same supplier hotels and catalogue; pairwise scores as tests/evaluate.py",
                           w=9, h=5.2)
        x, wd = np.arange(len(names)), 0.26
        for i, (k, label) in enumerate((("precision", "precision"), ("recall", "recall"), ("f1", "F1"))):
            vals = [sm["methods"][n][k] for n in names]
            bars = ax.bar(x + (i - 1) * wd, vals, wd, color=plot.SERIES[i], label=label, edgecolor="white", linewidth=2)
            for b, v in zip(bars, vals):
                ax.annotate(f"{v:.3f}", (b.get_x() + b.get_width() / 2, v), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8.5)
        th = sm["methods"].get("fuzzy name, best threshold", {}).get("threshold")
        ax.set_xticks(x)
        ax.set_xticklabels([n.replace("best threshold", f"best threshold ({th})") .replace(", ", ",\n") if th else n for n in names])
        ax.set_ylim(0, 1.12)
        ax.set_ylabel("score (1 = perfect)")
        ax.grid(axis="x", visible=False)
        ax.legend(loc="upper center", ncol=3, bbox_to_anchor=(0.5, -0.2))
        plot.footer(fig, d, "fuzzy threshold chosen with the answer key")
        plot.save(fig, folder / "A1_simple_matchers.png")
    if ec:
        causes = error_causes.CAUSES
        fig, ax = plot.new("A2  What the matcher gets wrong, by cause", f"{ec['errors']} errors among {ec['listings']:,} supplier hotels "
                           f"({ec['held']} more left for a person)")
        left = [0] * len(causes)
        for i, k in enumerate(("wrong link", "missed")):
            vals = [ec["table"][k][c] for c in causes]
            ax.barh(causes, vals, left=left, color=plot.SERIES[i], label=k, height=0.55, edgecolor="white", linewidth=2)
            left = [a + b for a, b in zip(left, vals)]
        for i, v in enumerate(left):
            ax.text(v + max(left + [1]) * 0.01, i, str(v), va="center", fontsize=10)
        ax.invert_yaxis()
        ax.set_xlim(0, max(left + [1]) * 1.12)
        ax.set_xlabel("supplier hotels")
        from matplotlib.ticker import MaxNLocator
        ax.xaxis.set_major_locator(MaxNLocator(integer=True))
        ax.grid(axis="y", visible=False)
        ax.legend(loc="lower right")
        plot.footer(fig, d, "first cause that fits, in the order listed")
        plot.save(fig, folder / "A2_error_causes.png")


# ------------------------------------------------------------------ summaries
def orders_table(got):
    rows = [m for k, m in got.items() if k.startswith("order:")]
    if not rows:
        return []
    out = ["| order | hotel F1 | precision | recall | left for a person | groups different from A,B,C | time |", "|---|---:|---:|---:|---:|---:|---:|"]
    for m in rows:
        s = m["score"]
        out.append(f"| {m['order']} | {s['f1']:.4f} | {s['precision']:.4f} | {s['recall']:.4f} | {s['held']} | {m.get('groups_differing', 0)} | {m['seconds']:.1f} s |")
    return out


def summary(d):
    """Short, for whole_db_merge/Results.md."""
    got = latest(d)
    if not got:
        return "Not run yet."
    out = orders_table(got)
    mt, hc, sm, ec = got.get("merge_twice"), got.get("hundred_changed"), got.get("simple_matchers"), got.get("error_causes")
    out.append("")
    if mt:
        out.append(f"- **Merge twice:** {'PASS' if mt['ok'] else 'FAIL'}: {mt['hotels_added']} hotels added; rows with changed data: "
                   f"{sum(v['changed'] + v['added'] + v['removed'] for v in mt['tables'].values())} of {mt['rows']:,}.")
    if hc:
        out.append(f"- **100 changed hotels:** {'PASS' if hc['ok'] else 'FAIL'}: {hc['listings_changed']} listings changed "
                   f"({'exactly the 100' if hc['exactly_those'] else 'not exactly the 100'}), {sum(hc['unrelated'].values())} unrelated rows changed.")
    if sm:
        f = {n: m["f1"] for n, m in sm["methods"].items()}
        out.append("- **Simpler matchers (hotel F1):** " + ", ".join(f"{n} {v:.4f}" for n, v in f.items()) + ".")
    if ec:
        top = sorted(((sum(ec["table"][k][c] for k in ec["table"]), c) for c in error_causes.CAUSES), reverse=True)
        out.append(f"- **Errors by cause:** {ec['errors']} errors in {ec['listings']:,} hotels; " + ", ".join(f"{c} {n}" for n, c in top if n) + ".")
    out.append("\nDetails: [Accuracy/Results.md](Accuracy/Results.md).")
    return "\n".join(out)


def detail(d):
    """Long, for Accuracy/Results.md."""
    got = latest(d)
    if not got:
        return "Not run yet."
    out = []
    if any(k.startswith("order:") for k in got):
        out += ["### Merge order", "", *orders_table(got), ""]
    mt = got.get("merge_twice")
    if mt:
        out += ["### Merge twice", "", f"**{'PASS' if mt['ok'] else 'FAIL'}.** The second merge took {mt['seconds']:.1f} s.", "",
                "| table | added | removed | data changed | only bookkeeping changed |", "|---|---:|---:|---:|---:|"]
        out += [f"| {t} | {v['added']} | {v['removed']} | {v['changed']} | {v['bookkeeping_only']} |" for t, v in mt["tables"].items()]
        out += ["", f"Bookkeeping columns, not compared: {', '.join(mt['bookkeeping_columns'])}."]
        if mt["examples"]:
            out += ["", "Examples of changed rows: " + "; ".join(f"{t}: {', '.join(map(str, v))}" for t, v in mt["examples"].items())]
        out.append("")
    hc = got.get("hundred_changed")
    if hc:
        out += ["### 100 changed hotels", "", f"**{'PASS' if hc['ok'] else 'FAIL'}.** {hc['chosen']} hotels of A changed (version + 1, phone, stars); "
                f"{hc['listings_changed']} listings changed in TBO" + ("" if hc["exactly_those"] else f" (missing {hc['missing']}, extra {hc['extra']})") +
                f"; {hc['relinked']} of the 100 were linked differently afterwards; {hc.get('rescored_others', 0)} other suppliers' listings of the same hotels "
                "got a new match score (their own data unchanged).", "",
                "| table | rows changed that belong to the 100 or their hotels | rows changed that do not |", "|---|---:|---:|"]
        out += [f"| {t} | {hc['related'][t] - hc['unrelated'][t]} | {hc['unrelated'][t]} |" for t in hc["related"]]
        out.append("")
    sm = got.get("simple_matchers")
    if sm:
        out += ["### Simpler matchers", "", f"{sm['listings']:,} supplier hotels against TBO's {sm['catalogue']:,}. ![A1](A1_simple_matchers.png)", "",
                "| method | precision | recall | F1 | TBO's hotels linked right | left for a person |", "|---|---:|---:|---:|---:|---:|"]
        for n, m in sm["methods"].items():
            th = f" (threshold {m['threshold']})" if m.get("threshold") else ""
            out.append(f"| {n}{th} | {m['precision']:.4f} | {m['recall']:.4f} | {m['f1']:.4f} | {m['linked_right']} of {m['tbo_had']} | {m['held']} |")
        out += ["", "The fuzzy threshold was picked with the answer key: the best that rule can do on this data.", ""]
    ec = got.get("error_causes")
    if ec:
        out += ["### Errors by cause", "", f"{ec['errors']} errors among {ec['listings']:,} supplier hotels; {ec['held']} more left for a person. "
                "![A2](A2_error_causes.png)", "", "| cause | wrong link | missed | examples |", "|---|---:|---:|---|"]
        for c in error_causes.CAUSES:
            ex = "; ".join(ec["examples"][c][:2]).replace("|", "/")
            out.append(f"| {c} | {ec['table']['wrong link'][c]} | {ec['table']['missed'][c]} | {ex} |")
        out.append("")
    return "\n".join(out)


# ------------------------------------------------------------------ one test on its own
def standalone(steps):
    a = argparse.ArgumentParser()
    a.add_argument("--force", action="store_true")
    a.add_argument("--no-restore", action="store_true")
    a.add_argument("--quick", action="store_true", help="the same (these tests have no smaller size)")
    o = a.parse_args()
    system.begin(o.force)
    store = results.Store(NAME, resume=True, plan=dict(steps=steps))
    try:
        for s in steps:
            t = time.time()
            m = measure(dict(step=s))
            store.add(dict(spec=dict(step=s), wall_s=round(time.time() - t, 1), **m))
            system.log(f"   {s}: done in {time.time() - t:.0f} s")
        figures(store.data, FOLDER)
    finally:
        if not o.no_restore:
            system.restore()


if __name__ == "__main__":
    if "--plot-only" in sys.argv:
        figures(results.load(NAME), FOLDER)
    else:
        runner.main(sys.modules[__name__])
