"""
Unsure matches, Retrain, Activate, Roll back: the tour model's loop.      python3 tests/sightseeing/retrain.py [--fresh]

  1. (--fresh: empty the sightseeing side, forget retrained versions, and merge P, Q and R.)
  2. A person decides every unsure match: here the answer key plays the person (Same tour when the tour and the product's tour
     it is shown with are the same real tour, else Different tours), through the ingestor's /reviews, as the console does.
     Decided tours are linked at once; a "Different" one is decided again and may come back with another candidate.
  3. Retrain (at least 25 decisions): a candidate version, scored on the simulated test cities and on the decisions kept aside.
  4. Activate it: both workers must switch to it between two batches (their log says so), and nothing may break.
  5. Roll back: both workers go back to version 1.
"""
import csv
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from evaluate import CHECKS, prf, setting, sql  # noqa: E402

ING = f"http://127.0.0.1:{setting('SIGHTSEEING_INGESTOR_PORT', '8822')}"
TRAINER = f"http://127.0.0.1:{setting('SIGHTSEEING_TRAINER_PORT', '8862')}"


def call(url, body=None, method=None):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=data, method=method or ("POST" if data is not None else "GET"), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(r, timeout=60) as f:
        return json.load(f)


def accuracy(truth):
    rows = sql("SELECT listing_id, product_id FROM supplier_listing WHERE NOT deleted")
    waiting = sum(1 for r in rows if not r["product_id"])
    return prf([(r["product_id"] or "held " + r["listing_id"], truth[r["listing_id"]]["product_id"]) for r in rows]), waiting


def switched(since, to, n):
    """Lines of the workers' logs saying they switched to version `to`, since a moment."""
    out = subprocess.run(["docker", "compose", "logs", "--since", since, "sightseeing-worker"], cwd=ROOT, capture_output=True, text=True).stdout
    return sum(1 for ln in out.splitlines() if f"to version {to};" in ln) >= n


def main():
    if "--fresh" in sys.argv:
        print("1. emptying the sightseeing side and merging P, Q and R")
        subprocess.run(["sh", "tests/sightseeing/fresh.sh", "--merge", "--models"], cwd=ROOT, check=True, capture_output=True)
        time.sleep(5)
    truth = {r["listing_id"]: r for r in csv.DictReader(open(ROOT / "tests/sightseeing/truth/listings_truth.csv"))}
    (p0, r0, f0), w0 = accuracy(truth)
    print(f"   before: precision {p0:.4f}, recall {r0:.4f}, F1 {f0:.4f}; {w0} tours waiting for a person")

    print("2. a person decides every unsure match")
    made, same, rounds = 0, 0, 0
    while rounds < 20:
        rounds += 1
        open_ = call(ING + "/reviews")
        if not open_:
            break
        first = {}
        for r in open_:                                      # the best candidate of each tour, as the console shows it first
            first.setdefault(r["listing_id"], r)
        for r in first.values():
            d = "same" if truth[r["listing_id"]]["product_id"] == truth[r["other_listing_id"]]["product_id"] else "different"
            try:
                call(ING + "/reviews", dict(listing_id=r["listing_id"], product_id=r["product_id"], decision=d))
                made += 1
                same += d == "same"
            except urllib.error.HTTPError:
                pass                                         # already decided by the worker meanwhile
        time.sleep(3)
    st = call(TRAINER + "/status")
    (p1, r1, f1), w1 = accuracy(truth)
    print(f"   {made} decisions in {rounds} rounds ({same} same, {made - same} different); the trainer counts {st['decisions']}")
    print(f"   after: precision {p1:.4f}, recall {r1:.4f}, F1 {f1:.4f}; {w1} tours waiting for a person")

    print("3. retrain")
    t = time.time()
    call(TRAINER + "/train", {})
    while (st := call(TRAINER + "/status"))["job"].get("state") == "running":
        time.sleep(1)
    if st["job"].get("state") != "done":
        raise SystemExit(f"the retrain failed: {st['job']}")
    v = st["job"]["version"]
    m = next(x for x in st["versions"] if x["version"] == v)["meta"]
    s1, s0, h = m["sim"], m["compared_with"]["sim"], m["held_out"]
    print(f"   candidate v{v} in {time.time() - t:.1f} s from {m['review_decisions_trained']} decisions ({m['review_decisions_held_out']} kept aside)")
    print(f"   test cities, pairs:  v{v} P {s1['precision']:.3f} R {s1['recall']:.3f} F1 {s1['f1']:.3f}   v{m['parent']} P {s0['precision']:.3f} R {s0['recall']:.3f} F1 {s0['f1']:.3f}")
    print(f"   test cities, merge:  v{v} P {s1['merge_precision']:.3f} R {s1['merge_recall']:.3f} F1 {s1['merge_f1']:.3f} ({s1['merge_to_person']} to a person)   "
          f"v{m['parent']} P {s0['merge_precision']:.3f} R {s0['merge_recall']:.3f} F1 {s0['merge_f1']:.3f} ({s0['merge_to_person']} to a person)")
    for k, x in (("v%d" % v, h["candidate"]), ("v%d" % m["parent"], h["active"])):
        print(f"   decisions kept aside, {k}: as the person on {x['agrees_with_person']} of {x['decisions']}, asks a person on {x['asks_a_person']}, "
              f"the other way round on {x['disagrees']}")
    print(f"   would change: {m['changes']}")

    print("4. activate")
    since = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 1))
    call(f"{TRAINER}/models/{v}/activate", {"by": "tests/sightseeing/retrain.py"})
    t = time.time()
    while not switched(since, v, 2) and time.time() - t < 60:
        time.sleep(1)
    ok_on = switched(since, v, 2)
    print(f"   {'ok  ' if ok_on else 'FAIL'} both workers switched to v{v} ({time.time() - t:.1f} s)")
    time.sleep(5)
    print("5. roll back")
    since = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 1))
    st = call(TRAINER + "/rollback", {})
    t = time.time()
    while not switched(since, 1, 2) and time.time() - t < 60:
        time.sleep(1)
    ok_back = switched(since, 1, 2) and st["active"] == 1
    print(f"   {'ok  ' if ok_back else 'FAIL'} both workers back on v1 ({time.time() - t:.1f} s)")
    time.sleep(5)
    checks = [("at least 25 decisions", st["decisions"] >= 25), ("the decisions raised recall without lowering precision", r1 > r0 and p1 >= p0 - 0.001),
              ("a candidate with scores", bool(s1.get("f1"))), ("workers switched to the candidate", ok_on), ("workers rolled back", ok_back)]
    checks += [(name, len(sql(q)) == 0) for name, q in CHECKS.items()]
    failed = 0
    for name, ok in checks:
        print(f"  {'ok  ' if ok else 'FAIL'} {name}")
        failed += not ok
    print("all checks passed" if not failed else f"{failed} checks failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
