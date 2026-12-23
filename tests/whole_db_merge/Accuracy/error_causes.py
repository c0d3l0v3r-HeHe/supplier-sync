"""
Errors by cause: what the matcher gets wrong, and why.             python3 tests/whole_db_merge/Accuracy/error_causes.py

After A, B and C are merged, every supplier hotel is checked against the answer key:
  wrong link    linked to a TBO hotel that is another hotel (or put together with another supplier's different hotel)
  missed        TBO has the hotel, but the listing became a new hotel; or another supplier's copy of the same new hotel ended up apart
  for a person  left in the review queue (not an error, counted apart)
Each error gets the first cause that fits, in this order:
  no coordinates           the listing has no location
  same chain in one city   the hotels involved belong to a chain with more than one hotel in that city
  city in the name         the listing's name has the city in it and the other hotel's does not
  spelling                 the names are written differently (after lower case and punctuation)
  other
"""
import difflib
import re
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from common import score, system   # noqa: E402

CAUSES = ["no coordinates", "same chain in one city", "city in the name", "spelling", "other"]


def norm(s):
    return re.sub(r"[^a-z0-9]+", " ", str(s or "").lower()).strip()


def measure():
    L = system.sql("SELECT listing_id, supplier, tbo_hotel_id, data->'hotel'->>'name' AS name, data->'hotel'->>'lat' AS lat, coalesce(city, data->'hotel'->>'city') AS city "
                   "FROM supplier_listing WHERE NOT deleted AND supplier IN ('A','B','C')")
    H = {h["tbo_hotel_id"]: h for h in system.sql("SELECT tbo_hotel_id, name, chain, city, source FROM hotel")}
    cities = {c["name"]: [norm(c["name"])] + [norm(a) for a in c["aliases"].strip("{}").replace('"', "").split(",") if a]
              for c in system.sql("SELECT name, aliases::text AS aliases FROM city")}
    key, cat = score.abc_key(), score.catalogue_key()
    tbo_of = {p: h for h, p in cat.items()}
    L = [x for x in L if x["listing_id"] in key]
    by_hotel = {}
    for x in L:
        if x["tbo_hotel_id"]:
            by_hotel.setdefault(x["tbo_hotel_id"], []).append(x)
    chains = Counter((h["city"], h["chain"]) for h in H.values() if h["source"] == "catalogue" and h["chain"])

    def chain_of(name, city):
        n = norm(name)
        return next((c for (ct, c), k in chains.items() if ct == city and k > 1 and n.startswith(norm(c))), None)

    def cause(x, other_name, other_hotel):
        if not x["lat"]:
            return "no coordinates"
        for h in (other_hotel, H.get(tbo_of.get(key[x["listing_id"]]))):
            if h and h.get("chain") and chains[(h["city"], h["chain"])] > 1:
                return "same chain in one city"
        if chain_of(x["name"], x["city"]):
            return "same chain in one city"
        names = cities.get(x["city"], [norm(x["city"])])
        n, o = norm(x["name"]), norm(other_name)
        if any(f" {c} " in f" {n} " for c in names) and not any(f" {c} " in f" {o} " for c in names):
            return "city in the name"
        if n != o and difflib.SequenceMatcher(None, n, o).ratio() < 0.97:
            return "spelling"
        return "other"

    errors, held = [], 0
    first_new = {}
    for x in sorted(L, key=lambda r: r["listing_id"]):
        p, h = key[x["listing_id"]], x["tbo_hotel_id"]
        if not h:
            held += 1
            continue
        hotel = H.get(h, {})
        if hotel.get("source") == "catalogue":
            if cat.get(h) != p:
                errors.append(dict(kind="wrong link", listing=x["listing_id"], name=x["name"], other=hotel.get("name"), cause=cause(x, hotel.get("name"), hotel)))
            continue
        if p in tbo_of:                                          # TBO had it, but a new hotel was made
            true = H.get(tbo_of[p], {})
            errors.append(dict(kind="missed", listing=x["listing_id"], name=x["name"], other=true.get("name"), cause=cause(x, true.get("name"), true)))
            continue
        mates = [y for y in by_hotel.get(h, []) if y["listing_id"] != x["listing_id"] and key[y["listing_id"]] != p]
        if mates:
            errors.append(dict(kind="wrong link", listing=x["listing_id"], name=x["name"], other=mates[0]["name"], cause=cause(x, mates[0]["name"], None)))
            continue
        if p in first_new and first_new[p][1] != h:              # the same new hotel, from another supplier, made apart
            y = first_new[p][0]
            errors.append(dict(kind="missed", listing=x["listing_id"], name=x["name"], other=y["name"], cause=cause(x, y["name"], None)))
        first_new.setdefault(p, (x, h))
    table = {k: {c: sum(1 for e in errors if e["kind"] == k and e["cause"] == c) for c in CAUSES} for k in ("wrong link", "missed")}
    examples = {c: [f"{e['name']} ↔ {e['other']} ({e['kind']})" for e in errors if e["cause"] == c][:4] for c in CAUSES}
    return dict(test="error_causes", listings=len(L), held=held, errors=len(errors), table=table, examples=examples, all=errors)


if __name__ == "__main__":
    import accuracy
    accuracy.standalone(["order:A,B,C", "error_causes"])
