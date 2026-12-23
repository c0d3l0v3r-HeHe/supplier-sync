"""
Baseline: the same whole-database merge as ONE program, without Kafka and the ingestor.
                                                                  python3 tests/whole_db_merge/Baseline/baseline.py [--quick]

"The script" is `worker bulk-merge` (worker/src/bulk.rs), built on the host: it reads every supplier's dump (A, B, C from their /db
endpoints, the test suppliers from the same files the test server serves), finds each hotel's city the way the ingestor does, and
applies the rows partition by partition with the workers' own code (same model, blocking, matching, merge rules and saving), the
16 partitions shared out over 1 thread or over all 16. While it runs the ingestor, the workers and the enricher are stopped, so
nothing else writes TBO's database. Each measurement starts from the same fresh database as the pipeline's.

"The pipeline" is the normal system (ingestor -> Kafka -> workers), merging the same data with 1 and with 4 workers (each worker
runs 4 threads). For the two suppliers in one city, the pipeline's times are the Skew test's (4 workers), not measured again.

Data, as in the other tests: suppliers A, B, C; all 6 (A-F); two load suppliers with 1,000 and with 2,500 hotels each in ONE city.
Matching must come out identical to the pipeline's (same fingerprint of which listings ended up together), and is scored the same.

Figures: B1 time per data set, script vs pipeline; B2 hotel F1, script vs pipeline.
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

FOLDER = Path(__file__).resolve().parent
sys.path.insert(0, str(FOLDER.parent))
sys.path.insert(0, str(FOLDER.parent / "Strong"))
from common import data, fit, load, plot, results, runner, score, system   # noqa: E402
import strong   # noqa: E402

NAME = "baseline"
BIN = system.ROOT / "worker" / "target" / "release" / "worker"
MODEL = system.ROOT / "worker" / "model" / "hotel_model.json"
GEN = system.RESULTS / "data" / "gen"
DB_URL = (f"postgresql://tbo:{system.setting('TBO_DB_PASSWORD', 'tbo-local')}@127.0.0.1:{system.setting('TBO_DB_PORT', 5434)}/tbo"
          "?options=-csearch_path%3Dtbo")
SETS = {"3 suppliers": "ABC", "6 suppliers": "ABCDEF", "one city, 1,000": 1000, "one city, 2,500": 2500}
WAYS = [("script", 1), ("script", "all"), ("pipeline", 1), ("pipeline", 4)]
LABEL = {("script", 1): "script, 1 thread", ("script", "all"): "script, all 16 threads", ("pipeline", 1): "pipeline, 1 worker",
         ("pipeline", 4): "pipeline, 4 workers"}
COLOR = {("script", 1): plot.BLUE, ("script", "all"): plot.ORANGE, ("pipeline", 1): plot.AQUA, ("pipeline", 4): "#f2a600"}   # slots 1-4
CITY_GROWTH = 9.7            # 1,000 -> 2,500 hotels in one city took 9.7x longer in the Skew test (40 s -> 389 s)


def plan(quick=False):
    if quick:
        return dict(sets=["3 suppliers"], ways=[["script", "all"], ["pipeline", 4]])
    return dict(sets=list(SETS), ways=[list(w) for w in WAYS])


def measurements(p):
    out, last = [], []
    for s in p["sets"]:
        for way, n in map(tuple, p["ways"]):
            spec = dict(set=s, way=way, n=n)
            if way == "pipeline" and isinstance(SETS[s], int):
                continue                                   # from the Skew test
            (last if (isinstance(SETS[s], int) and SETS[s] > 1000 and n == 1) else out).append(spec)
    return out + last                                      # the slowest one last: it is the first to go if time runs out


def specs(s):
    """The load suppliers of a one-city set."""
    return load.pair(SETS[s], [1])


def prepare(p):
    if any(len(SETS[s]) > 3 for s in p["sets"] if isinstance(SETS[s], str)):
        strong.prepare(dict(sets=["6 suppliers"]))
    for s in p["sets"]:
        if isinstance(SETS[s], int):
            for x in specs(s):
                f = GEN / Path(load.file_name(x)).name
                if not f.exists():
                    f.parent.mkdir(parents=True, exist_ok=True)
                    system.log(f"   making {f.name}:", data.write_dump(x, str(f)))
    if not BIN.exists():
        raise SystemExit(f"{BIN} is missing: cargo build --release in worker/")


def sources(s):
    v = SETS[s]
    if isinstance(v, int):
        return {x["code"]: str(GEN / Path(load.file_name(x)).name) for x in specs(s)}
    out = {c: f"http://127.0.0.1:{system.SUPPLIERS[c]}/db" for c in v if c in system.SUPPLIERS}
    out.update({c: str(system.RESULTS / "data" / f"{c}.ndjson") for c in v if c not in system.SUPPLIERS})
    return out


def key(s):
    v = SETS[s]
    if isinstance(v, int):
        k = {}
        for x in specs(s):
            k.update(data.key(x))
        return k, {}
    return score.abc_key() | (score.copies_key() if len(v) > 3 else {}), score.catalogue_key()


def script_reset(s):
    """TBO's database back to the template, with nothing running that writes it; the test suppliers registered."""
    t = time.time()
    system.DB.close()
    system.compose("kill", "worker", "enricher", "ingestor", check=False)
    system.psql(f"DROP DATABASE IF EXISTS tbo WITH (FORCE);\nCREATE DATABASE tbo TEMPLATE {system.TEMPLATE};\n", db="postgres", search=False)
    # what the ingestor does at its start on an empty supplier table (ingestor/suppliers.json)
    for x in json.loads((system.ROOT / "ingestor" / "suppliers.json").read_text()):
        feeds = json.dumps([{"kind": k, "url": f"{x['base_url']}/{k}"} for k in x["feeds"]])
        system.psql(f"INSERT INTO supplier (code, name, base_url, feeds) VALUES ('{x['code']}', '{x['name']}', '{x['base_url']}', '{feeds}') ON CONFLICT DO NOTHING;")
    for c in sources(s):
        if c not in system.SUPPLIERS:
            system.register(c, f"{system.TEST}/f/{c}", f"test supplier {c} (baseline)")
    return round(time.time() - t, 2)


def run_script(s, threads):
    """Runs bulk-merge; its output goes to files (no pipe can fill up), and wait4 gives the process's own CPU time and peak memory."""
    db = system.container_ids("tbo-db")
    db0 = sum(system.cpu_s(c) or 0 for c in db)
    args = [str(BIN), "bulk-merge", "--threads", str(threads), "--model", str(MODEL)] + [f"{c}={u}" for c, u in sources(s).items()]
    GEN.mkdir(parents=True, exist_ok=True)
    with open(GEN.parent / "bulk.out", "w+") as out, open(GEN.parent / "bulk.err", "w+") as err:
        t = time.time()
        p = subprocess.Popen(args, env=dict(os.environ, DATABASE_URL=DB_URL), stdout=out, stderr=err)
        _, status, use = os.wait4(p.pid, 0)
        p.returncode = os.waitstatus_to_exitcode(status)
        wall = time.time() - t
        out.seek(0)
        err.seek(0)
        text, problems = out.read(), err.read()
    if p.returncode:
        raise RuntimeError(f"bulk-merge failed ({p.returncode}): {problems.strip()[-800:]}")
    r = json.loads(text.strip().splitlines()[-1])
    db_cpu = sum(system.cpu_s(c) or 0 for c in db) - db0
    return r, wall, db_cpu, use, problems.count("\n")


def measure(spec):
    s, way, n = spec["set"], spec["way"], spec["n"]
    if way == "pipeline":
        m = strong.measure(dict(set=s, workers=n))
        cpu = sum(w["cpu_s"] or 0 for w in m["workers"]) + m["ingestor_cpu_s"] + m["tbo_db_cpu_s"] + m["kafka_cpu_s"]
        return dict(m, cores_busy=round(cpu / m["seconds"], 2), mem_peak_mb=round(sum(w["mem_peak_mb"] for w in m["workers"]), 1),
                    memory_note="sum of the worker containers' peaks (cgroup, page cache included)")
    reset = script_reset(s)
    r, wall, db_cpu, use, warnings = run_script(s, n)
    rows = score.links()
    k, cat = key(s)
    return dict(seconds=round(r["seconds"], 3), process_s=round(wall, 3), reset_s=reset, script=r, tbo_db_cpu_s=round(db_cpu, 2),
                stderr_lines=warnings, score=score.scores(rows, k, cat), fingerprint=score.fingerprint(rows),
                script_cpu_s=round(use.ru_utime + use.ru_stime, 2), mem_peak_mb=round(use.ru_maxrss / 1024, 1),
                cores_busy=round((use.ru_utime + use.ru_stime + db_cpu) / r["seconds"], 2), memory_note="the script process's peak RSS")


def estimate(spec, cal):
    """Only the one-city sets take long: 2,500 from 1,000 by the growth the Skew test measured."""
    if not isinstance(SETS[spec["set"]], int) or SETS[spec["set"]] <= 1000:
        return None
    small = [m for m in cal["measurements"] if "seconds" in m and m["spec"]["set"] == "one city, 1,000" and m["spec"]["way"] == "script"]
    if not small:
        return 400.0
    return max(m["seconds"] for m in small) * CITY_GROWTH + 20


# ------------------------------------------------------------------ what was measured, and from the Skew test
def skew_pipeline():
    d = results.load("skew") or {"measurements": []}
    out = {}
    for m in d["measurements"]:
        if "seconds" in m and m["spec"]["cities"] == 1:
            for s, v in SETS.items():
                if v == m["spec"]["size"]:
                    cpu = sum(w["cpu_s"] or 0 for w in m["workers"]) + m["ingestor_cpu_s"] + m["tbo_db_cpu_s"] + m["kafka_cpu_s"]
                    out[(s, "pipeline", 4)] = dict(m, cores_busy=round(cpu / m["seconds"], 2), from_skew=True,
                                                   mem_peak_mb=round(sum(w["mem_peak_mb"] for w in m["workers"]), 1))
    return out


def table(d):
    t = {(m["spec"]["set"], m["spec"]["way"], m["spec"]["n"]): m for m in d["measurements"] if "seconds" in m}
    for k, v in skew_pipeline().items():
        t.setdefault(k, v)
    return t


def figures(d, folder):
    t = table(d)
    sets = [s for s in SETS if any(k[0] == s for k in t)]
    ways = [w for w in WAYS if any(k[1:] == w for k in t)]
    if not sets:
        return plot.nothing(folder / "B1_time.png", "Time per data set", "no measurements")
    # B1: time, grouped bars, log scale
    fig, ax = plot.new("Time to merge: one program vs the pipeline",
                       "Same data, same matching code, from the same fresh database. Log scale. Lower is better.", w=10, h=5.6)
    width = 0.8 / len(ways)
    raised = {}                                      # a label next to one at about the same height goes higher, so they do not touch
    for j, w in enumerate(ways):
        xs = [i + (j - (len(ways) - 1) / 2) * width for i in range(len(sets))]
        for x, s in zip(xs, sets):
            m = t.get((s, *w))
            if not m:
                ax.text(x, 1, "not\nmeasured", ha="center", va="bottom", fontsize=8, color=plot.INK2)
                continue
            ax.bar(x, m["seconds"], width - 0.03, color=COLOR[w], label=LABEL[w] if s == next(q for q in sets if t.get((q, *w))) else None, zorder=2)
            prev = raised.get((s, j - 1))
            up = 1.08 * (1.45 if prev and not prev[1] and abs(prev[0] / m["seconds"] - 1) < 0.35 else 1.0)
            raised[(s, j)] = (m["seconds"], up > 1.1)
            ax.text(x, m["seconds"] * up, fit.human(m["seconds"]) + (" *" if m.get("from_skew") else ""), ha="center", va="bottom", fontsize=8.5)
    ax.set_xticks(range(len(sets)))
    ax.set_xticklabels(sets)
    plot.plain_log_y(ax)
    ax.set_ylim(0.8, max(m["seconds"] for m in t.values()) * 3)
    ax.set_ylabel("seconds (log)")
    ax.legend(loc="upper left", ncol=2)
    plot.footer(fig, d, "* from the Skew test (4 workers), not measured again")
    plot.save(fig, folder / "B1_time.png")
    # B2: F1 as dots (the axis is zoomed, so no bars)
    fig, ax = plot.new("Hotel matching: one program vs the pipeline", "Pairwise F1 against the answer key. Same fingerprint = identical matching.",
                       w=10, h=5.0)
    for j, w in enumerate(ways):
        for i, s in enumerate(sets):
            m = t.get((s, *w))
            if m:
                ax.plot(i + (j - (len(ways) - 1) / 2) * 0.16, m["score"]["f1"], "o", ms=9, color=COLOR[w], mec="white", mew=1.5,
                        label=LABEL[w] if i == next(q for q, ss in enumerate(sets) if t.get((ss, *w))) else None, zorder=3)
        pass
    for i, s in enumerate(sets):
        fps = {t[(s, *w)]["fingerprint"] for w in ways if (s, *w) in t}
        ax.text(i, 1.0005, "identical" if len(fps) == 1 else f"{len(fps)} different results", ha="center", va="bottom", fontsize=9.5, color=plot.INK2)
    f1s = [m["score"]["f1"] for m in t.values()]
    ax.set_ylim(min(f1s) - 0.01, 1.004)
    ax.set_xticks(range(len(sets)))
    ax.set_xticklabels(sets)
    ax.set_ylabel("hotel F1")
    ax.legend(loc="lower left", ncol=2)
    plot.footer(fig, d)
    plot.save(fig, folder / "B2_f1.png")


def summary(d):
    t = table(d)
    if not t:
        return "Not run yet."
    out = ["| data set | way | time | cores busy (all parts) | peak memory | hotel F1 | same matching as the pipeline |",
           "|---|---|---:|---:|---:|---:|:---:|"]
    for s in SETS:
        ref = t.get((s, "pipeline", 4)) or t.get((s, "pipeline", 1))
        for w in WAYS:
            m = t.get((s, *w))
            if not m:
                continue
            same = "—" if w[0] == "pipeline" or not ref else ("yes" if m["fingerprint"] == ref["fingerprint"] else "**no**")
            note = " (Skew test)" if m.get("from_skew") else ""
            out.append(f"| {s} | {LABEL[w]}{note} | {fit.human(m['seconds'])} | {m.get('cores_busy', '?')} | "
                       f"{fit.human_mb(m['mem_peak_mb']) if m.get('mem_peak_mb') else '?'} | {m['score']['f1']:.4f} | {same} |")
    lines = ["\n".join(out), ""]
    for s in SETS:
        a, b = t.get((s, "script", "all")), t.get((s, "pipeline", 4))
        if a and b:
            lines.append(f"- **{s}:** the pipeline with 4 workers took {fit.human(b['seconds'])}, the script on all threads {fit.human(a['seconds'])}: "
                         f"the pipeline is {abs(100 * (b['seconds'] / a['seconds'] - 1)):.0f}% {'slower' if b['seconds'] > a['seconds'] else 'faster'}"
                         + (" (its time is from the Skew test, an earlier session)." if b.get("from_skew") else "."))
    lines.append("\nEach pipeline worker runs 4 threads, so \"pipeline, 1 worker\" already uses up to 4 cores. In one city only one partition has "
                 "work, so the script's thread count makes no difference there.")
    lines.append("\nCores busy counts the script (or the workers, ingestor and Kafka) and PostgreSQL. Peak memory: the script's own process; "
                 "for the pipeline the sum of the worker containers' peaks, which includes page cache.")
    return "\n".join(lines)


def main():
    import argparse
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--quick", action="store_true")
    a.add_argument("--plot-only", action="store_true")
    a.add_argument("--budget", type=float, default=30, help="minutes for the measurements (the restore comes after)")
    a.add_argument("--no-restore", action="store_true")
    a.add_argument("--force", action="store_true")
    o = a.parse_args()
    mod = sys.modules[__name__]
    if o.plot_only:
        return figures(results.load(NAME, o.quick), runner.figure_folder(mod, o.quick))
    system.begin(o.force)
    try:
        runner.run(mod, o.quick, deadline=time.time() + o.budget * 60, cal={"measurements": []})
    finally:
        if not o.no_restore:
            system.restore()


if __name__ == "__main__":
    main()
