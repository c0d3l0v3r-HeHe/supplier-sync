"""
Crashes in the middle of a sightseeing merge: nothing may be lost or applied twice.      python3 tests/sightseeing/crash.py

The hotel side's failures.py, for tours. Empties the sightseeing side first (tests/sightseeing/fresh.sh); hotels are not touched.

  1. Start empty, pause the suppliers P, Q and R at once, so both runs see exactly the same data.
  2. Baseline: merge P, Q and R. Keep which tours ended up together, which wait for a person, and every version.
  3. Crash run: empty TBO's sightseeing tables and topics (the suppliers keep running, paused), merge P, Q and R at once, and
       as soon as the first tours are saved,  docker kill  the ingestor and one of the two workers; restart both 2 s later;
       1.5 s after that kill the other worker, and restart it.
     The ingestor starts the unfinished merges again; the workers skip what is already saved.
  4. The result must equal the baseline: the same groups of tours, the same tours waiting, the same versions of every tour and
     rate plan, the integrity checks of evaluate.py, and TBO equal to each supplier.
"""
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from evaluate import CHECKS, compare, setting, sql  # noqa: E402

ING = f"http://127.0.0.1:{setting('SIGHTSEEING_INGESTOR_PORT', '8822')}"
SUP = {c: f"http://127.0.0.1:{setting(f'SIGHTSEEING_SUPPLIER_{c}_PORT', p)}" for c, p in (("P", "8211"), ("Q", "8212"), ("R", "8213"))}


def get(url, method="GET"):
    return json.load(urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=30))


def sh(*cmd):
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True).stdout


def compose(*a):
    return sh("docker", "compose", *a)


def wait_status():
    for _ in range(120):
        try:
            return get(ING + "/status")
        except OSError:
            time.sleep(1)
    raise SystemExit("the sightseeing ingestor does not answer")


def merge_all():
    jobs = {c: get(f"{ING}/merge/{c}", "POST")["job"] for c in "PQR"}
    return jobs


def wait_done(jobs, limit=300):
    t = time.time()
    while time.time() - t < limit:
        try:
            st = {j["id"]: j["state"] for j in get(ING + "/status")["jobs"]}
        except OSError:
            time.sleep(1)
            continue
        if all(st.get(j) == "done" for j in jobs.values()):
            return time.time() - t
        if any(st.get(j) in ("failed", "cancelled") for j in jobs.values()):
            raise SystemExit(f"a merge failed: {st}")
        time.sleep(0.5)
    raise SystemExit("the merges did not finish")


def snapshot():
    rows = sql("SELECT listing_id, product_id, version FROM supplier_listing WHERE NOT deleted")
    groups = {}
    for r in rows:
        if r["product_id"]:
            groups.setdefault(r["product_id"], set()).add(r["listing_id"])
    return dict(groups={frozenset(g) for g in groups.values()}, waiting={r["listing_id"] for r in rows if not r["product_id"]},
                versions={r["listing_id"]: r["version"] for r in rows},
                plans={r["plan_id"]: r["version"] for r in sql("SELECT plan_id, version FROM rate_plan")})


def empty_tbo_side():
    """Schema sightseeing, the tour topics and the consumer group; the suppliers keep running (and stay paused)."""
    services = [s for s in compose("config", "--services").split() if s.startswith("sightseeing-") and "supplier" not in s]
    compose("stop", *services)
    sql("DROP SCHEMA IF EXISTS sightseeing CASCADE")
    k = ["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/"]
    subprocess.run(k[:-1] + [k[-1] + "kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--delete", "--group", "sightseeing-workers"], cwd=ROOT, capture_output=True)
    for t in ("tour.db", "tour.batch", "tour.stream"):
        sh(*k[:-1], k[-1] + "kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--delete", "--if-exists", "--topic", t)
    while any(t.startswith("tour.") for t in sh(*k[:-1], k[-1] + "kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list").split()):
        time.sleep(1)
    compose("up", "-d", *services)
    wait_status()
    time.sleep(3)                                            # the workers join the group


def main():
    print("1. starting the sightseeing side empty and pausing P, Q and R")
    subprocess.run(["sh", "tests/sightseeing/fresh.sh"], cwd=ROOT, check=True, capture_output=True)
    for b in SUP.values():
        get(b + "/simulator?state=pause", "POST")
    time.sleep(6)                                            # what was sent before the pause arrives first
    print("2. baseline merge")
    took = wait_done(merge_all())
    time.sleep(2)
    base = snapshot()
    print(f"   {len(base['versions'])} tours, {len(base['groups'])} products, {len(base['waiting'])} waiting, {len(base['plans'])} rate plans ({took:.1f} s)")

    print("3. crash run")
    empty_tbo_side()
    workers = compose("ps", "-q", "sightseeing-worker").split()
    ingestor = compose("ps", "-q", "sightseeing-ingestor").split()
    jobs = merge_all()
    t = time.time()
    while time.time() - t < 20 and int(sql("SELECT count(*) n FROM supplier_listing")[0]["n"]) == 0:
        time.sleep(0.05)
    sh("docker", "kill", ingestor[0], workers[0])
    at_kill = int(sql("SELECT count(*) n FROM supplier_listing")[0]["n"])
    print(f"   killed the ingestor and worker 1 with {at_kill} of {len(base['versions'])} tours saved")
    time.sleep(2)
    sh("docker", "start", ingestor[0], workers[0])
    time.sleep(1.5)
    sh("docker", "kill", workers[1])
    print("   killed worker 2")
    sh("docker", "start", workers[1])
    wait_status()
    took = wait_done({c: j for c, j in jobs.items()}, 600)
    time.sleep(3)
    crash = snapshot()

    print("4. compared with the baseline")
    checks = [("the kill landed in the middle of the merge", 0 < at_kill < len(base["versions"])),
              ("the same tours, with the same versions", crash["versions"] == base["versions"]),
              ("the same groups of tours (products)", crash["groups"] == base["groups"]),
              ("the same tours waiting for a person", crash["waiting"] == base["waiting"]),
              ("the same rate plans, with the same versions", crash["plans"] == base["plans"])]
    checks += [(name, len(sql(q)) == 0) for name, q in CHECKS.items()]
    failed = 0
    for name, ok in checks:
        print(f"  {'ok  ' if ok else 'FAIL'} {name}")
        failed += not ok
    print("TBO against the suppliers")
    failed += compare() > 0
    print("all checks passed" if not failed else f"{failed} checks failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
