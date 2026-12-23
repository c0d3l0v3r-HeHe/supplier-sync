"""
Checks the merged database against the answer keys, and for damage.   python3 tests/evaluate.py
Needs only Python and a running system. The answer keys are never read by the system itself.
"""
import csv
import io
import os
import subprocess
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
T = ROOT / "tests" / "truth"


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


def url(name, default):
    return f"http://127.0.0.1:{setting(name, default)}"


def sql(q):
    r = subprocess.run(["docker", "compose", "exec", "-T", "tbo-db", "psql", "-U", "tbo", "-d", "tbo", "--csv", "-c", "SET search_path=tbo", "-c", q],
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
    "one supplier twice in one hotel": "SELECT tbo_hotel_id FROM supplier_listing WHERE NOT deleted AND tbo_hotel_id IS NOT NULL GROUP BY tbo_hotel_id, supplier HAVING count(*) > 1",
    "deleted hotels still linked": "SELECT 1 FROM supplier_listing WHERE deleted AND tbo_hotel_id IS NOT NULL",
    "listings linked to a switched-off hotel": "SELECT 1 FROM supplier_listing l JOIN hotel h USING (tbo_hotel_id) WHERE NOT h.active",
    "active merge hotels without a listing": "SELECT 1 FROM hotel h WHERE source='merge' AND active AND NOT EXISTS (SELECT 1 FROM supplier_listing l WHERE l.tbo_hotel_id=h.tbo_hotel_id)",
    "listings neither linked nor in review": "SELECT 1 FROM supplier_listing l WHERE NOT deleted AND tbo_hotel_id IS NULL AND NOT EXISTS (SELECT 1 FROM review_queue r WHERE r.listing_id=l.listing_id AND decision IS NULL)",
    "rooms mapped to another hotel's room type": "SELECT 1 FROM supplier_room r JOIN supplier_listing l USING (listing_id) JOIN room_type t USING (tbo_room_id) WHERE t.tbo_hotel_id IS DISTINCT FROM l.tbo_hotel_id",
    "linked hotels with unmapped rooms": "SELECT 1 FROM supplier_listing l JOIN supplier_room r USING (listing_id) WHERE l.tbo_hotel_id IS NOT NULL AND r.tbo_room_id IS NULL",
    "offers whose room is unknown": "SELECT 1 FROM offer o WHERE NOT EXISTS (SELECT 1 FROM supplier_room r WHERE r.room_listing_id=o.room_listing_id)",
    "offers not converted": "SELECT 1 FROM offer WHERE total_inr IS NULL OR board IS NULL",
    "messages no worker could read": "SELECT 1 FROM dead_event",
}


def filled():
    """What was taken out of TBO's catalogue (databases/tbo/make_gaps.py): did the merge bring it back, and is it right?"""
    full = {n: list(csv.DictReader(open(T / "tbo_catalogue_full" / f"{n}.csv"))) for n in ("hotels", "amenities", "photos")}
    now = {r["i"]: r for r in sql("SELECT tbo_hotel_id i, phone, stars, own->>'phone' own_phone, own->>'stars' own_stars, EXISTS (SELECT 1 FROM supplier_listing l WHERE l.tbo_hotel_id=hotel.tbo_hotel_id AND NOT deleted) sold FROM hotel WHERE source='catalogue'")}
    digits = lambda x: "".join(c for c in x if c.isdigit())[-8:]
    print("gaps in TBO's catalogue, for hotels a supplier sells")
    for k, same in (("phone", lambda a, b: digits(a) == digits(b)), ("stars", lambda a, b: float(a) == float(b))):
        gap = [h for h in full["hotels"] if h[k] and not now[h["tbo_hotel_id"]]["own_" + k] and now[h["tbo_hotel_id"]]["sold"] == "t"]
        got = [h for h in gap if now[h["tbo_hotel_id"]][k]]
        print(f"  {k}: {len(got)} of {len(gap)} filled, {sum(same(h[k], now[h['tbo_hotel_id']][k]) for h in got)} of those with the true value")
    A = sql("SELECT tbo_hotel_id i, amenity, source FROM amenity")
    own, added = {(r["i"], r["amenity"]) for r in A if r["source"] == "catalogue"}, {(r["i"], r["amenity"]) for r in A if r["source"] != "catalogue"}
    true = {(r["tbo_hotel_id"], r["amenity"]) for r in full["amenities"]}
    sold = {i for i, r in now.items() if r["sold"] == "t"}
    gap = {x for x in true - own if x[0] in sold}
    mine = {x for x in added if x[0] in now}
    print(f"  amenities: {len(gap & mine)} of {len(gap)} brought back; {len(mine & true)} of {len(mine)} added ones are true")
    none = {r["tbo_hotel_id"] for r in full["photos"]} & sold - {r["i"] for r in sql("SELECT DISTINCT tbo_hotel_id i FROM photo WHERE source='catalogue'")}
    print(f"  photos: {len(none & {r['i'] for r in sql('SELECT DISTINCT tbo_hotel_id i FROM photo')})} of {len(none)} hotels without any photo now have some")


def tours():
    true = {r["listing_id"]: r["product_id"] for r in csv.DictReader(open(T / "tour_listings_truth.csv"))}
    L = sql("SELECT listing_id, tour_id FROM tour_listing")
    if L:
        print("tours         %.4f     %.4f   %.4f" % prf([(r["tour_id"] or "held " + r["listing_id"], true[r["listing_id"]]) for r in L]), f"  ({len(L)} listings, {len({r['tour_id'] for r in L})} products)")


def main():
    prop = {r["listing_id"]: r["property_id"] for r in csv.DictReader(open(T / "supplier_listings_truth.csv"))}
    cat = {r["tbo_hotel_id"]: r["property_id"] for r in csv.DictReader(open(T / "tbo_catalogue_truth.csv"))}
    L = [r for r in sql("SELECT listing_id, supplier, tbo_hotel_id FROM supplier_listing WHERE NOT deleted") if r["listing_id"] in prop]
    items = [(h, p) for h, p in cat.items()] + [(r["tbo_hotel_id"] or "held " + r["listing_id"], prop[r["listing_id"]]) for r in L]
    print(f"{len(L)} supplier hotels against TBO's {len(cat)}; {sum(not r['tbo_hotel_id'] for r in L)} waiting for a person\n")
    print("              precision  recall   F1")
    print("hotels        %.4f     %.4f   %.4f" % prf(items))
    for s in sorted({r["supplier"] for r in L}):
        x = [r for r in L if r["supplier"] == s and prop[r["listing_id"]] in set(cat.values())]
        ok = sum(cat.get(r["tbo_hotel_id"]) == prop[r["listing_id"]] for r in x)
        print(f"  supplier {s}: {ok} of {len(x)} hotels TBO already had were linked to the right one ({100 * ok / max(len(x), 1):.1f}%)")
    hotels = defaultdict(set)
    for h, p in items:
        if not h.startswith("held"):
            hotels[p].add(h)
    print(f"  real hotels that appear more than once in TBO: {sum(len(h) > 1 for h in hotels.values())} of {len(hotels)}")
    rt = {r["room_listing_id"]: r["room_type_id"] for r in csv.DictReader(open(T / "room_listings_truth.csv"))}
    R = [r for r in sql("SELECT room_listing_id, tbo_room_id FROM supplier_room WHERE tbo_room_id IS NOT NULL") if r["room_listing_id"] in rt]
    print("room types    %.4f     %.4f   %.4f   (between suppliers, end to end)" % prf([(r["tbo_room_id"], rt[r["room_listing_id"]]) for r in R]))
    tours()
    print()
    filled()
    print()
    bad = 0
    for name, q in CHECKS.items():
        n = int(sql(f"SELECT count(*) n FROM ({q}) x")[0]["n"])
        bad += n > 0
        print(f"{'ok  ' if n == 0 else 'FAIL'} {name}: {n}")
    raise SystemExit(bad > 0)


if __name__ == "__main__":
    main()
