"""Checks tour matching against the answer key, without the running system.    python3 tests/tours.py
Without rapidfuzz on this computer it runs itself inside the tours image (built by docker compose up)."""
import csv
import json
import subprocess
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
try:
    import rapidfuzz  # noqa: F401
except ImportError:
    raise SystemExit(subprocess.run(["docker", "compose", "run", "--rm", "--no-deps", "-T", "-v", f"{ROOT}:/repo:ro", "--entrypoint", "python", "tours", "/repo/tests/tours.py"], cwd=ROOT).returncode)
sys.path[:0] = [str(ROOT / "tours"), str(ROOT / "tests")]
import matching as M  # noqa: E402
from evaluate import prf  # noqa: E402


def main():
    rows = [dict(r, lat=float(r["lat"]), lon=float(r["lon"])) for r in csv.DictReader(open(ROOT / "databases/tbo/catalogue/attractions.csv"))]
    places = M.Places(rows)
    L = [json.loads(x) for s in "XYZ" for x in open(ROOT / f"databases/tour_suppliers/data/{s}.jsonl")]
    T = {r["listing_id"]: r for r in csv.DictReader(open(ROOT / "tests/truth/tour_listings_truth.csv"))}
    parsed = {r["listing_id"]: M.read(r, places) for r in L}
    link, tours, notes = M.match(parsed)
    n = len(L)
    same = lambda f: sum(bool(f(parsed[i], T[i])) for i in parsed)
    print(f"{n} listings from 3 suppliers -> {len(tours)} products; {len(notes)} left for a person")
    print("tours         precision  recall   F1\n              %.4f     %.4f   %.4f" % prf([(link[i] or "held " + i, T[i]["product_id"]) for i in link]))
    for name, f in (("attractions", lambda p, t: set(p["attractions"] or ()) == set(t["attraction_qids"].split("|"))), ("inclusions", lambda p, t: p["inclusions"] == sorted(t["inclusions"].split("|"))),
                    ("private", lambda p, t: str(p["private"]) == t["private"]), ("access", lambda p, t: p["access"] == t["access"]),
                    ("duration, when sent", lambda p, t: not p["minutes"] or str(p["minutes"]) == t["minutes"])):
        print(f"  {name}: {same(f)} of {n} read correctly")
    by = {r["listing_id"]: r for r in L}
    ok = sum(abs(M.price(by[i]) - float(t["total_inr_2_adults"])) <= 0.02 * float(t["total_inr_2_adults"]) for i, t in T.items())
    can = sum(str(M.cancel_hours(by[i]["cancellation"]) or "") == t["free_cancel_hours"] for i, t in T.items())
    print(f"  price for 2 adults: {ok} of {n} within 2%\n  free cancellation: {can} of {n}")
    if "-v" in sys.argv:
        for i, t in T.items():
            p = parsed[i]
            if set(p["attractions"] or ()) != set(t["attraction_qids"].split("|")) or p["inclusions"] != sorted(t["inclusions"].split("|")) or i in notes:
                print(i, by[i]["title"], "|", M.names_part(by[i]["title"]), p, t["attraction_qids"], t["inclusions"])
        print(Counter(notes.values()).most_common(5))


if __name__ == "__main__":
    main()
