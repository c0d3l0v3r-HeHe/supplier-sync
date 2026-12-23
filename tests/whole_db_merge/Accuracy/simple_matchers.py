"""
Simpler matchers on the same data: is the trained matcher worth it?   python3 tests/whole_db_merge/Accuracy/simple_matchers.py

The same supplier hotels (A, B, C, as merged in TBO's database now) and the same TBO catalogue, put together by two simple rules:
  exact name   the same name (lower case, letters and digits only) in the same city
  fuzzy name   the most similar name in the same city (difflib ratio), if at least a threshold; the threshold is chosen with the answer
               key, so this is the best this rule can do (an advantage the trained matcher does not get)
Each listing is linked to TBO's hotel if one qualifies, else to another supplier's listing that qualifies, else it is a new hotel.
Scored as tests/evaluate.py scores the system (pairwise precision, recall, F1 over TBO's hotels and the listings).
"""
import difflib
import re
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from common import score, system   # noqa: E402

THRESHOLDS = [round(0.50 + 0.02 * i, 2) for i in range(25)]


def norm(s):
    return re.sub(r"[^a-z0-9]+", " ", str(s or "").lower()).strip()


def inputs():
    L = system.sql("SELECT listing_id, supplier, data->'hotel'->>'name' AS name, coalesce(city, data->'hotel'->>'city') AS city, tbo_hotel_id "
                   "FROM supplier_listing WHERE NOT deleted AND supplier IN ('A','B','C') ORDER BY supplier, listing_id")
    C = system.sql("SELECT tbo_hotel_id, name, city FROM hotel WHERE source = 'catalogue'")
    return L, C


class Groups:
    def __init__(self):
        self.up = {}

    def find(self, x):
        while self.up.get(x, x) != x:
            x = self.up[x]
        return x

    def join(self, a, b):
        self.up[self.find(a)] = self.find(b)


def assign(L, best, t):
    """best: listing -> (score, TBO hotel) and (score, earlier listing). Returns supplier_listing-like rows: which hotel each listing is in."""
    g = Groups()
    for x in L:
        (sc, h), (sl, other) = best[x["listing_id"]]
        if h and sc >= t:
            g.join(x["listing_id"], h)
        elif other and sl >= t:
            g.join(x["listing_id"], other)
    rows = []
    for x in L:
        root = g.find(x["listing_id"])
        rows.append(dict(listing_id=x["listing_id"], supplier=x["supplier"], tbo_hotel_id=root if root.startswith("TBO-") else "new-M " + root))
    return rows


def exact(L, C):
    cat = {(norm(c["name"]), c["city"]): c["tbo_hotel_id"] for c in C}
    first, best = {}, {}
    for x in L:
        k = (norm(x["name"]), x["city"])
        best[x["listing_id"]] = ((1.0, cat.get(k)), (1.0, first.get(k) if first.get(k, "").split("-")[0] != x["supplier"] else None))
        first.setdefault(k, x["listing_id"])
    return best


def fuzzy(L, C):
    by_city = {}
    for c in C:
        by_city.setdefault(c["city"], []).append((norm(c["name"]), c["tbo_hotel_id"]))
    seen, best = {}, {}
    for x in L:
        n, city = norm(x["name"]), x["city"]
        sm = difflib.SequenceMatcher(None, "", n, autojunk=False)        # b (cached) is this name; a is each candidate

        def top(cands):
            out = (0.0, None)
            for cn, cid in cands:
                sm.set_seq1(cn)
                if sm.real_quick_ratio() > out[0] and sm.quick_ratio() > out[0]:
                    r = sm.ratio()
                    if r > out[0]:
                        out = (r, cid)
            return out
        best[x["listing_id"]] = (top(by_city.get(city, [])), top([(cn, cid) for cn, cid, sup in seen.get(city, []) if sup != x["supplier"]]))
        seen.setdefault(city, []).append((n, x["listing_id"], x["supplier"]))
    return best


def measure():
    L, C = inputs()
    key, cat = score.abc_key(), score.catalogue_key()
    out = dict(test="simple_matchers", listings=len(L), catalogue=len(C), methods={})
    out["methods"]["trained matcher (the system)"] = dict(score.scores(L, key, cat), threshold=None, seconds=None)
    t = time.time()
    out["methods"]["exact name in the city"] = dict(score.scores(assign(L, exact(L, C), 1.0), key, cat), threshold=None, seconds=round(time.time() - t, 1))
    t = time.time()
    best = fuzzy(L, C)
    sweep = [(th, score.scores(assign(L, best, th), key, cat)) for th in THRESHOLDS]
    th, s = max(sweep, key=lambda x: x[1]["f1"])
    out["methods"]["fuzzy name, best threshold"] = dict(s, threshold=th, seconds=round(time.time() - t, 1))
    out["fuzzy_sweep"] = [dict(threshold=a, f1=b["f1"], precision=b["precision"], recall=b["recall"]) for a, b in sweep]
    return out


if __name__ == "__main__":
    import accuracy
    accuracy.standalone(["order:A,B,C", "simple_matchers"])
