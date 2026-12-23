"""
Two computers, test 1: merging six suppliers' whole databases (A, B, C and their noisy copies D, E, F) with workers on this computer
only, and with workers on the other computer too.        python3 tests/two_computers/merge.py [--runs N]

Each measurement starts like tests/whole_db_merge: TBO's database from its template, Kafka's topics empty (common/system.fast_reset).
The other computer's workers are asked for through the console before the reset; they stay running and rejoin the group by
themselves. The match fingerprint must be the same in every configuration. CPU is what this computer's containers used.
"""
import argparse
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "whole_db_merge"))
from common import score, system as W   # noqa: E402
import remote as RM   # noqa: E402

OUT = HERE.parent / "results" / "two_computers"
CONFIGS = [(4, 0), (8, 0), (4, 4), (8, 4), (0, 4)]       # (workers here, workers there)
CODES = list("ABCDEF")


def scale(n):
    W.compose("up", "-d", "--no-recreate", "--scale", f"worker={n}", "worker")
    RM.wait_group(n, log=W.log)


W.scale = scale                                            # fast_reset and restore wait for both computers' workers


def copies_in():
    for c in "DEF":
        if not W.has_inside(f"copies/{c}.ndjson"):
            W.copy_in(W.RESULTS / "data" / f"{c}.ndjson", f"copies/{c}.ndjson")
        W.register(c, f"{W.TEST}/f/copies/{c}.ndjson", f"copy of {'ABC'['DEF'.index(c)]} (test)")


def where(t0):
    """Per partition: who holds it (here or there), how many listings it has, when it last saved (seconds after t0)."""
    here = {c[:12] for c in W.container_ids("worker")}
    work = {int(p): int(n) for p, n in W.DB.query(
        "SELECT c.city_id % 16, count(*) FROM supplier_listing l JOIN city c ON c.name = l.city GROUP BY 1")}
    out = []
    for p, w, at in W.DB.query("SELECT partition, worker, extract(epoch FROM updated_at) FROM partition_state ORDER BY partition"):
        out.append(dict(partition=int(p), worker=w, side="here" if w[:12] in here else "there", listings=work.get(int(p), 0),
                        last_save_s=round(float(at) - t0, 3)))
    return out


def measure(local, remote):
    rr = RM.set_remote(remote, log=W.log)
    reset = W.fast_reset(local, after_ingestor=copies_in)
    group = RM.split()
    use = W.Usage()
    t0 = time.time()
    m = W.merge(CODES, tick=use.tick)
    m.update(use.done())
    rows = score.links()
    key = score.abc_key() | score.copies_key()
    parts = where(t0)
    cpu = sum(w["cpu_s"] or 0 for w in m["workers"]) + m.get("ingestor_cpu_s", 0) + m.get("tbo_db_cpu_s", 0) + m.get("kafka_cpu_s", 0)
    return dict(m, reset=reset, remote=rr, group=group, partitions=parts, busy_cores_here=round(cpu / m["seconds"], 2),
                score=score.scores(rows, key, score.catalogue_key()), fingerprint=score.fingerprint(rows))


def save(data):
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "merge.json").write_text(json.dumps(data, indent=1, default=str))


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--runs", type=int, default=2)
    o = a.parse_args()
    data = dict(test="two computers: whole-database merge of 6 suppliers", started=time.strftime("%Y-%m-%d %H:%M:%S"),
                other_computer=RM.info(), configs=CONFIGS, runs=o.runs, measurements=[])
    W.begin()
    RM.set_remote(0, log=W.log)
    for run in range(1, o.runs + 1):
        for local, remote in CONFIGS:
            if (local, remote) == (0, 4) and run > 1:
                continue
            spec = dict(local=local, remote=remote, run=run)
            t = time.time()
            try:
                m = measure(local, remote)
                W.log(f"   {spec} -> {m['seconds']} s merge, F1 {m['score']['f1']}, fingerprint {m['fingerprint']}, "
                      f"{m['group']['remote']} workers there, {m['busy_cores_here']} cores busy here")
                data["measurements"].append(dict(spec=spec, wall_s=round(time.time() - t, 1), **m))
            except Exception as e:
                W.log(f"   {spec} FAILED: {type(e).__name__}: {e}")
                data["measurements"].append(dict(spec=spec, error=f"{type(e).__name__}: {e}"))
            data["rejoin"] = RM.REJOIN
            save(data)
    data["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
    save(data)
    W.psql(f"DROP DATABASE IF EXISTS {W.TEMPLATE};", db="postgres", search=False)


if __name__ == "__main__":
    main()
