"""How right a merge is, against an answer key (the same pairwise precision / recall / F1 as tests/evaluate.py), and fingerprints of
the result so runs can be compared."""
import csv
import hashlib
import json

from .system import RESULTS, TESTS, prf, sql

T = TESTS / "truth"


def abc_key():
    return {r["listing_id"]: r["property_id"] for r in csv.DictReader(open(T / "supplier_listings_truth.csv"))}


def catalogue_key():
    return {r["tbo_hotel_id"]: r["property_id"] for r in csv.DictReader(open(T / "tbo_catalogue_truth.csv"))}


def copies_key():
    f = RESULTS / "data" / "keys.json"
    return json.loads(f.read_text())["listings"] if f.exists() else {}


def links():
    return sql("SELECT listing_id, supplier, tbo_hotel_id FROM supplier_listing WHERE NOT deleted")


def scores(rows, key, catalogue):
    """rows: supplier_listing rows; key: listing -> true hotel; catalogue: TBO hotel id -> true hotel (TBO's own hotels)."""
    L = [r for r in rows if r["listing_id"] in key]
    items = list(catalogue.items()) + [(r["tbo_hotel_id"] or "held " + r["listing_id"], key[r["listing_id"]]) for r in L]
    p, r, f = prf(items)
    inside = set(catalogue.values())
    known = [x for x in L if key[x["listing_id"]] in inside]
    right = sum(catalogue.get(x["tbo_hotel_id"]) == key[x["listing_id"]] for x in known)
    return dict(precision=round(p, 4), recall=round(r, 4), f1=round(f, 4), listings=len(L), held=sum(not x["tbo_hotel_id"] for x in L),
                linked_right=right, tbo_had=len(known), unscored=len(rows) - len(L))


def groups(rows):
    """Which listings ended up together, and with which of TBO's own hotels. Ids of hotels the merge made do not matter."""
    g = {}
    for r in rows:
        if r["tbo_hotel_id"]:
            g.setdefault(r["tbo_hotel_id"], set()).add(r["listing_id"])
    return {frozenset(v | ({k} if "-M" not in k else set())) for k, v in g.items()}


def fingerprint(rows):
    g = sorted("|".join(sorted(x)) for x in groups(rows))
    held = sorted(r["listing_id"] for r in rows if not r["tbo_hotel_id"])
    return hashlib.sha1(json.dumps([g, held]).encode()).hexdigest()[:12]


# rows of every table, as hashes, for "what changed": the bookkeeping columns are left out
TABLES = {
    "hotel": ("tbo_hotel_id", ["updated_at", "created_at"]),
    "supplier_listing": ("listing_id", ["received_at", "matched_at", "position", "last_job"]),
    "supplier_room": ("room_listing_id", []),
    "room_type": ("tbo_room_id", []),
    "offer": ("offer_id", ["updated_at"]),
    "amenity": ("tbo_hotel_id || '|' || amenity", []),
    "photo": ("tbo_hotel_id || '|' || file", []),
    "review_queue": ("listing_id || '|' || tbo_hotel_id", ["created_at", "decided_at"]),
}
BOOKKEEPING = sorted({c for _, cols in TABLES.values() for c in cols})


def state():
    """{table: {row key: (hash of the data, hash of every column)}}."""
    out = {}
    for t, (k, skip) in TABLES.items():
        minus = "".join(f" - '{c}'" for c in skip)
        out[t] = {r["k"]: (r["h"], r["a"]) for r in sql(f"SELECT {k} k, md5((to_jsonb(t){minus})::text) h, md5(to_jsonb(t)::text) a FROM {t} t")}
    return out


def diff(a, b):
    """Per table: rows added, removed, with changed data, and with only bookkeeping changed; and the changed keys."""
    out = {}
    for t in TABLES:
        x, y = a[t], b[t]
        changed = sorted(k for k in x.keys() & y.keys() if x[k][0] != y[k][0])
        out[t] = dict(added=sorted(y.keys() - x.keys()), removed=sorted(x.keys() - y.keys()), changed=changed,
                      bookkeeping_only=sum(1 for k in x.keys() & y.keys() if x[k][0] == y[k][0] and x[k][1] != y[k][1]))
    return out
