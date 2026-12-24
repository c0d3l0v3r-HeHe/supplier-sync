"""
Parity of the sightseeing worker's tour reader (Rust, sightseeing/worker/src/tour.rs) with tours/matching.py (Python), on every tour
of P, Q and R: the same places, inclusions, private or shared, access and duration. The hard rules depend on these.

    python3 tests/sightseeing/parity.py

The Python side needs rapidfuzz; without it on this computer it runs inside the tours image. The Rust side runs the
sightseeing worker image (`tour-worker parse`), or the binary named by TOUR_WORKER.
"""
import csv
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIELDS = ("attractions", "inclusions", "private", "access", "minutes")


def tours():
    out = []
    for code in "PQR":
        for name in ("listings", "new_listings"):
            for ln in open(ROOT / f"databases/sightseeing_suppliers/data/{code}/{name}.jsonl"):
                m = json.loads(ln)
                out.append(m.get("listing", m))
    return out


def python_side(rows):
    """tours/matching.py read() of every tour, keyed by listing id."""
    code = ("import csv, json, sys; sys.path.insert(0, '/repo/tours' if len(sys.argv) < 2 else sys.argv[1]); import matching as M\n"
            "root = '/repo' if len(sys.argv) < 3 else sys.argv[2]\n"
            "rows = [dict(r, lat=float(r['lat']), lon=float(r['lon'])) for r in csv.DictReader(open(root + '/databases/tbo/catalogue/attractions.csv'))]\n"
            "places = M.Places(rows)\n"
            "for ln in sys.stdin:\n"
            "    t = json.loads(ln)\n"
            "    p = M.read(dict(t['tour'], price=t['tour']['from_price']), places)\n"
            "    print(json.dumps({'id': t['listing_id'], 'parsed': p}))\n")
    feed = "".join(json.dumps(r) + "\n" for r in rows)
    try:
        import rapidfuzz  # noqa: F401
        cmd = [sys.executable, "-c", code, str(ROOT / "tours"), str(ROOT)]
    except ImportError:
        cmd = ["docker", "compose", "run", "--rm", "--no-deps", "-T", "-v", f"{ROOT}:/repo:ro", "--entrypoint", "python", "tours", "-c", code]
    out = subprocess.run(cmd, input=feed, capture_output=True, text=True, check=True, cwd=ROOT).stdout
    return {x["id"]: x["parsed"] for x in map(json.loads, out.splitlines())}


def rust_side(rows):
    places = [{"place": a} for a in csv.DictReader(open(ROOT / "databases/tbo/catalogue/attractions.csv"))]
    feed = "".join(json.dumps(x) + "\n" for x in places + [dict(listing_id=r["listing_id"], supplier=r["supplier"], city=city_of(r), tour=r["tour"]) for r in rows])
    if os.environ.get("TOUR_WORKER"):
        cmd = [os.environ["TOUR_WORKER"], "parse"]
    else:
        cmd = ["docker", "compose", "run", "--rm", "--no-deps", "-T", "--entrypoint", "/app/tour-worker", "sightseeing-worker", "parse"]
    out = subprocess.run(cmd, input=feed, capture_output=True, text=True, check=True, cwd=ROOT).stdout
    return {x["id"]: x["parsed"] for x in map(json.loads, out.splitlines())}


CITIES = {}


def city_of(r):
    """TBO's city, as the ingestor routes it: the supplier's city name in TBO's spelling."""
    if not CITIES:
        for a in csv.DictReader(open(ROOT / "databases/tbo/catalogue/attractions.csv")):
            CITIES[a["city"].lower()] = a["city"]
    return CITIES.get(r["tour"]["city"].lower(), r["tour"]["city"])


def main():
    rows = tours()
    py, rs = python_side(rows), rust_side(rows)
    same = {f: 0 for f in FIELDS}
    diff = []
    for r in rows:
        i = r["listing_id"]
        a, b = py[i], rs[i]
        a_att = sorted(a.get("attractions") or [])
        for f in FIELDS:
            x, y = (a_att, sorted(b["attractions"] or [])) if f == "attractions" else (a.get(f), b.get(f))
            if x == y:
                same[f] += 1
            elif len(diff) < 10:
                diff.append((i, f, x, y, r["tour"]["title"]))
    n = len(rows)
    for f in FIELDS:
        print(f"  {'ok  ' if same[f] == n else 'FAIL'} {f}: {same[f]} of {n} read the same as tours/matching.py")
    for d in diff:
        print("   ", d)
    return 0 if all(v == n for v in same.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
