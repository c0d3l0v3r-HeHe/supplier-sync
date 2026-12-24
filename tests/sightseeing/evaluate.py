"""
Checks the sightseeing side of TBO's database against the answer key, for damage, and against the suppliers themselves.

    python3 tests/sightseeing/evaluate.py            accuracy and 10 integrity checks
    python3 tests/sightseeing/evaluate.py --compare  also: pause P, Q and R, wait until everything has arrived, and compare every
                                                     tour and rate plan with each supplier's whole database, version by version

Needs only Python and a running system. The answer key (truth/listings_truth.csv) is never read by the system itself.
Accuracy is pairwise, as tests/evaluate.py does it: two listings are a pair when they are in the same product (predicted) or are
the same real tour (true). A listing waiting for a person counts as a product of its own: that lowers recall, never precision.
"""
import csv
import io
import json
import os
import subprocess
import sys
import time
import urllib.request
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def setting(name, default):
    """The same settings docker compose uses: the environment, then .env, then the default."""
    if name in os.environ:
        return os.environ[name]
    env = ROOT / ".env"
    for ln in env.read_text().splitlines() if env.exists() else []:
        k, _, v = ln.partition("=")
        if k.strip() == name and not ln.lstrip().startswith("#"):
            return v.strip().strip('"')
    return default


def sql(q):
    r = subprocess.run(["docker", "compose", "exec", "-T", "tbo-db", "psql", "-U", "tbo", "-d", "tbo", "--csv", "-c", "SET search_path=sightseeing", "-c", q],
                       cwd=ROOT, capture_output=True, text=True, check=True)
    return list(csv.DictReader(io.StringIO(r.stdout.split("\n", 1)[1])))


def pairs(groups):
    return sum(n * (n - 1) // 2 for n in groups.values())


def prf(items):
    """items: (predicted group, true group). Over all pairs of items."""
    tp, pred, true = pairs(Counter(items)), pairs(Counter(p for p, _ in items)), pairs(Counter(t for _, t in items))
    p, r = tp / max(pred, 1), tp / max(true, 1)
    return p, r, 2 * p * r / max(p + r, 1e-9)


CHECKS = {
    "one supplier twice in one product": "SELECT product_id FROM supplier_listing WHERE NOT deleted AND product_id IS NOT NULL GROUP BY product_id, supplier HAVING count(*) > 1",
    "deleted tours still linked": "SELECT 1 FROM supplier_listing WHERE deleted AND product_id IS NOT NULL",
    "tours linked to a switched-off product": "SELECT 1 FROM supplier_listing l JOIN product p USING (product_id) WHERE NOT l.deleted AND NOT p.active",
    "active products without a tour": "SELECT 1 FROM product p WHERE active AND NOT EXISTS (SELECT 1 FROM supplier_listing l WHERE l.product_id=p.product_id AND NOT l.deleted)",
    "tours neither linked nor in review": "SELECT 1 FROM supplier_listing l WHERE NOT deleted AND product_id IS NULL AND NOT EXISTS (SELECT 1 FROM review_queue r WHERE r.listing_id=l.listing_id AND decision IS NULL)",
    "tours in a product of another city": "SELECT 1 FROM supplier_listing l JOIN product p USING (product_id) WHERE NOT l.deleted AND l.city <> p.city",
    "a hard rule broken inside a product": "SELECT product_id FROM supplier_listing WHERE NOT deleted AND product_id IS NOT NULL GROUP BY product_id "
                                           "HAVING count(DISTINCT (parsed->'inclusions')::text || (parsed->>'private') || (parsed->>'access')) > 1",
    "rate plans of removed or unknown tours": "SELECT 1 FROM rate_plan r WHERE NOT EXISTS (SELECT 1 FROM supplier_listing l WHERE l.listing_id=r.listing_id AND NOT l.deleted)",
    "open reviews of a switched-off product": "SELECT 1 FROM review_queue r JOIN product p USING (product_id) WHERE r.decision IS NULL AND NOT p.active",
    "messages no worker could read": "SELECT 1 FROM dead_event",
}


def get(url, method="GET"):
    return urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=60)


def compare():
    """Pause the suppliers, wait until TBO has every change, then compare tour by tour and plan by plan."""
    ing = f"http://127.0.0.1:{setting('SIGHTSEEING_INGESTOR_PORT', '8822')}"
    bases = {c: f"http://127.0.0.1:{setting(f'SIGHTSEEING_SUPPLIER_{c}_PORT', p)}" for c, p in (("P", "8211"), ("Q", "8212"), ("R", "8213"))}
    was = {c: json.load(get(b + "/"))["simulator"] for c, b in bases.items()}
    bad = 0
    try:
        for b in bases.values():
            get(b + "/simulator?state=pause", "POST").read()
        want = {c: json.load(get(b + "/"))["position"] for c, b in bases.items()}
        t = time.time()
        while time.time() - t < 120:                         # every feed at the supplier's position, and the workers done with it
            st = json.load(get(ing + "/status"))
            feeds_ok = all(f["position"] is not None and f["position"] >= want[f["supplier"]] and not f["unsaved_groups"] for f in st["feeds"])
            if feeds_ok:
                lag = sql("SELECT (SELECT count(*) FROM held_event) held")[0]
                if lag["held"] == "0":
                    break
            time.sleep(1)
        time.sleep(3)                                        # the workers' last batch
        for c, b in bases.items():
            tours, plans = {}, {}
            for line in get(b + "/db"):
                m = json.loads(line)
                if m.get("kind") == "upsert":
                    tours[m["listing_id"]] = m["version"]
                elif m.get("kind") == "rateplan":
                    plans[m["plan_id"]] = (m["version"], m["from"], m["to"], m["plan"])
            have = {r["listing_id"]: int(r["version"]) for r in sql(f"SELECT listing_id, version FROM supplier_listing WHERE supplier='{c}' AND NOT deleted")}
            hp = {r["plan_id"]: (int(r["version"]), r["date_from"], r["date_to"], json.loads(r["plan"])) for r in sql(f"SELECT plan_id, version, date_from, date_to, plan FROM rate_plan WHERE supplier='{c}'")}
            dt = sum(1 for k in set(tours) | set(have) if tours.get(k) != have.get(k))
            dp = sum(1 for k in set(plans) | set(hp) if plans.get(k) != hp.get(k))
            print(f"  {'ok  ' if dt == 0 and dp == 0 else 'FAIL'} {c}: {len(tours)} tours and {len(plans)} rate plans at the supplier; different in TBO: {dt} tours, {dp} rate plans")
            bad += dt + dp
    finally:
        for c, b in bases.items():
            get(f"{b}/simulator?state={'resume' if was[c]['running'] else 'pause'}&rate={was[c]['events_per_sec']}", "POST").read()
    return bad


def main():
    truth = {r["listing_id"]: r for r in csv.DictReader(open(ROOT / "tests/sightseeing/truth/listings_truth.csv"))}
    rows = sql("SELECT l.listing_id, l.supplier, l.product_id, l.linked_by, (SELECT count(*) FROM review_queue r WHERE r.listing_id=l.listing_id AND r.decision IS NULL) reviews "
               "FROM supplier_listing l WHERE NOT l.deleted")
    products = sql("SELECT count(*) FILTER (WHERE active) active, count(*) every FROM product")[0]
    waiting = sum(1 for r in rows if not r["product_id"])
    print(f"{len(rows)} tours from {len({r['supplier'] for r in rows})} suppliers -> {products['active']} products; {waiting} waiting for a person")
    p, r, f = prf([(x["product_id"] or "held " + x["listing_id"], truth[x["listing_id"]]["product_id"]) for x in rows])
    print(f"tours        precision  recall   F1\n             {p:.4f}     {r:.4f}   {f:.4f}   (pairwise; a tour waiting for a person counts alone)")
    linked = [x for x in rows if x["product_id"]]
    by = Counter(x["linked_by"] for x in linked)
    print(f"  linked by the model: {by.get('model', 0)}, started a product: {by.get('new', 0)}, linked by a person: {by.get('person', 0)}")
    true_n = len({truth[x["listing_id"]]["product_id"] for x in rows})
    real, mine = {}, {}
    for x in linked:
        real.setdefault(truth[x["listing_id"]]["product_id"], set()).add(x["product_id"])
        mine.setdefault(x["product_id"], set()).add(truth[x["listing_id"]]["product_id"])
    print(f"  real tours: {true_n}; real tours split over more than one product: {sum(1 for g in real.values() if len(g) > 1)}; "
          f"products holding more than one real tour: {sum(1 for g in mine.values() if len(g) > 1)}")
    print()
    failed = 0
    for name, q in CHECKS.items():
        n = len(sql(q))
        failed += n > 0
        print(f"{'ok  ' if n == 0 else 'FAIL'} {name}: {n}")
    if "--compare" in sys.argv:
        print("\nTBO against the suppliers (simulators paused)")
        failed += compare() > 0
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
