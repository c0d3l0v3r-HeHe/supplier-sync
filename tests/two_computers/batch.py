"""
Two computers, test 2: a backlog of 100,000 changes (80% prices, 20% hotel changes) at the batch API, cleared with workers on this
computer only, and with workers on the other computer too.        python3 tests/two_computers/batch.py [--runs N] [--restore]

The load suppliers, the backlog and the correctness check are tests/batch_api's (common/session.py, Correct/correct.py). On one
laptop the workers took CPU from the single ingestor; here part of the work runs on the other computer. CPU is this computer's.
With --restore it ends as fresh.sh would, with the other computer's workers back at 4.
"""
import argparse
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "batch_api"))
from common import suite, system as S   # noqa: E402
from common.session import Session   # noqa: E402
import remote as RM   # noqa: E402

OUT = HERE.parent / "results" / "two_computers"
CONFIGS = [(4, 0), (8, 0), (4, 4), (8, 4), (0, 4)]       # (workers here, workers there)
N = 100_000


def scale(n):
    S.compose("up", "-d", "--no-deps", "--no-recreate", "--scale", f"worker={n}", "worker")
    RM.wait_group(n, log=S.log)


S.scale = scale                                            # full_reset and restore wait for both computers' workers


def per_partition(sess, t0, first_read_s):
    """Per partition: who saved it (here or there), how many of the changes it had, and its save rate."""
    here = {c[:12] for c in S.container_ids("worker")}
    n = {}
    for p in sess.last["parts"]:
        n[p] = n.get(p, 0) + 1
    out = []
    for p, w, at in S.DB.query("SELECT partition, worker, extract(epoch FROM updated_at) FROM partition_state ORDER BY partition"):
        p = int(p)
        if p not in n:
            continue
        done = float(at) - t0 - (first_read_s or 0)
        out.append(dict(partition=p, worker=w, side="here" if w[:12] in here else "there", changes=n[p], done_s=round(done, 3),
                        per_s=round(n[p] / max(done, 1e-3), 1)))
    return out


def save(data):
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "batch.json").write_text(json.dumps(data, indent=1, default=str))


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--runs", type=int, default=2)
    a.add_argument("--restore", action="store_true")
    o = a.parse_args()
    data = dict(test="two computers: batch backlog of 100,000 changes", started=time.strftime("%Y-%m-%d %H:%M:%S"),
                other_computer=RM.info(), configs=CONFIGS, runs=o.runs, n=N, points=[], correct=[])
    check = suite("Correct/correct.py")
    RM.set_remote(0, log=S.log)
    sess = Session().setup(workers=4)
    data["session"] = sess.info()
    try:
        for run in range(1, o.runs + 1):
            for local, remote in CONFIGS:
                if (local, remote) == (0, 4) and run > 1:
                    continue
                spec = dict(local=local, remote=remote, run=run)
                try:
                    rr = RM.set_remote(remote, log=S.log)
                    S.scale(local)
                    S.settled(sess.world.seq)
                    group = RM.split()
                    label = f"{local} here + {RM.WANT['remote']} there, run {run}"
                    S.log(f"  two computers: {label}, {N:,} changes")
                    r = sess.segment(N, "normal", label=label)
                    r.update(spec=spec, remote=rr, group=group,
                             partitions=per_partition(sess, sess.last["t0"], r.get("first_read_s")))
                    data["points"].append(r)
                    data["correct"].append(dict(check.verify(sess.world, label), spec=spec))
                    S.log(f"    cleared in {r.get('clear_s')} s ({r.get('per_s')}/s); ingestor done after {r.get('ingest_s')} s; "
                          f"cores busy here {(r.get('usage') or {}).get('busy_cores')}")
                except Exception as e:
                    S.log(f"   {spec} FAILED: {type(e).__name__}: {e}")
                    data["points"].append(dict(spec=spec, error=f"{type(e).__name__}: {e}"))
                data["rejoin"] = RM.REJOIN
                save(data)
    finally:
        data["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
        save(data)
        if o.restore:
            RM.set_remote(4, log=S.log)
            S.restore()
            data["restored"] = dict(local=4, there=RM.split())
            save(data)


if __name__ == "__main__":
    main()
