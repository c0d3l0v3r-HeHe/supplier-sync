"""
Training and testing the tour matcher. A copy of trainer/matchlib.py, changed for tours. The numbers a model learns from are
made by the Rust worker itself (`tour-worker features`, `tour-worker merge`), so training, testing and the live matcher can never
disagree. Python only fits the trees and counts results.

  split()         the simulated tours of P, Q and R, by city: 70% of the cities to train on, 30% to test on (fixed seed)
  train()         the training cities' candidate pairs (some fields taken out at random, so "missing" is learnt as "unknown"),
                  plus the decisions people made under Unsure matches
  sim_scores()    the test cities: pairwise precision / recall / F1 of the pairs at the link threshold, and of the whole merge as
                  the workers do it (`tour-worker merge`; a tour waiting for a person counts as a product of its own)
  real_scores()   real attractions: OpenStreetMap as TBO's list, Wikidata as a new supplier, answer key = the wikidata= tags
                  OpenStreetMap volunteers added. Decided the way the worker decides (link / a person / new product)
"""
import csv
import glob
import json
import os
import re
import subprocess
import time
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import GroupKFold

WORKER = os.environ.get("WORKER_BIN", "tour-worker")
DATA = Path(os.environ.get("TRAIN_DATA", "/app/data"))           # suppliers/<code>/*.jsonl, listings_truth.csv, attractions.csv
REAL = Path(os.environ.get("REAL_DATA", "/app/real"))             # databases/real/osm_wikidata_attractions
FEATURES = ["att_jaccard", "att_equal", "names_tset", "title_jw", "title_tsort", "minutes_diff", "start_diff_h", "price_ratio",
            "operator_sim", "geo_km"]
TEST_SHARE, SEED = 0.3, 0
# Fields taken out of training pairs at random, chosen up front: real suppliers often send no operator, times, price or location,
# and a title may name no place TBO knows. A "bare" pair has none of the four.
BLANK = {"operator_sim": 0.4, "start_diff_h": 0.4, "price_ratio": 0.3, "minutes_diff": 0.15, "geo_km": 0.3}
BLANK_PLACES, BARE = 0.25, 0.2
PRECISION = 0.99                                                 # of the links made without a person, on held-out training pairs
CLOSE = 0.05                                                     # state.rs: two products this close in score go to a person
GEO_KM = 1.0


def _worker(args, lines):
    p = subprocess.run([WORKER, *args], input="".join(json.dumps(x, ensure_ascii=False) + "\n" for x in lines), capture_output=True, text=True, check=True)
    return [json.loads(ln) for ln in p.stdout.splitlines()]


def places():
    return [{"place": dict(attraction_id=a["attraction_id"], name=a["name"], other_name=a["other_name"], city=a["city"])}
            for a in csv.DictReader(open(DATA / "attractions.csv"))]


def tbo_city():
    """The supplier's city name in TBO's spelling, as the ingestor routes it."""
    m = {a["city"].lower(): a["city"] for a in csv.DictReader(open(DATA / "attractions.csv"))}
    return lambda c: m.get(str(c).strip().lower(), str(c).strip())


def record(listing_id, supplier, city, tour, options=()):
    return dict(listing_id=str(listing_id), supplier=supplier, city=city, tour=tour, options=list(options))


def simulated():
    """Every simulated tour of P, Q and R (also the held-back ones) and the answer key (product_id)."""
    city = tbo_city()
    recs = []
    for code in "PQR":
        for name in ("listings", "new_listings"):
            for ln in open(DATA / "suppliers" / code / f"{name}.jsonl"):
                m = json.loads(ln)
                m = m.get("listing", m)
                recs.append(record(m["listing_id"], m["supplier"], city(m["tour"]["city"]), m["tour"], m["options"]))
    truth = {r["listing_id"]: r["product_id"] for r in csv.DictReader(open(DATA / "listings_truth.csv"))}
    return recs, truth


def split():
    recs, truth = simulated()
    cities = sorted({r["city"] for r in recs})
    rng = np.random.default_rng(SEED)
    test = set(rng.choice(cities, size=int(round(TEST_SHARE * len(cities))), replace=False).tolist())
    return [r for r in recs if r["city"] not in test], [r for r in recs if r["city"] in test], truth, sorted(test)


def features(model_file, recs, pairs=None):
    """[(a, b, x[10], p or None, rules agree)]. Without pairs: every pair the worker's blocking and hard rules let it score."""
    out = _worker(["features", str(model_file)], places() + recs + [dict(a=a, b=b) for a, b in pairs or []])
    return [(o["a"], o["b"], [np.nan if v is None else v for v in o["x"]], o.get("p"), o["rules"]) for o in out]


def merge(model_file, recs):
    return {o["id"]: o for o in _worker(["merge", str(model_file)], places() + recs)}


def blank(X, seed=0):
    """Take values out of training pairs at random, the same way for every run."""
    X = X.copy()
    rng = np.random.default_rng(seed)
    col = {f: i for i, f in enumerate(FEATURES)}
    for f, p in BLANK.items():
        X[rng.random(len(X)) < p, col[f]] = np.nan
    gone = rng.random(len(X)) < BLANK_PLACES
    X[gone, col["att_jaccard"]] = X[gone, col["att_equal"]] = np.nan
    bare = rng.random(len(X)) < BARE
    for f in ("operator_sim", "start_diff_h", "price_ratio", "minutes_diff"):
        X[bare, col[f]] = np.nan
    return X


def empty_model(path):
    Path(path).write_text(json.dumps(dict(features=FEATURES, t_high=0.5, t_low=0.2, geo_km=GEO_KM, trees=[])))


def _forest():
    return RandomForestClassifier(n_estimators=200, min_samples_leaf=2, n_jobs=int(os.environ.get("TRAIN_JOBS", 4)), random_state=42)


def _thresholds(oof, y):
    """t_high: the lowest threshold whose links are right 99% of the time (PRECISION) on the held-out folds: a wrong link sells the
    traveller another tour. t_low: the highest one that still finds 99.5% of true pairs (trainer/matchlib.py's rule). Between the
    two a person decides. Also the F1 at t_high."""
    qs = np.unique(np.quantile(oof, np.linspace(0, 1, 801)))
    prec, rec, f1 = [], [], []
    for t in qs:
        pr = oof >= t
        tp = (pr & (y == 1)).sum()
        p, r = (tp / pr.sum() if pr.sum() else 1.0), tp / max((y == 1).sum(), 1)
        prec.append(p)
        rec.append(r)
        f1.append(2 * p * r / (p + r) if p + r else 0)
    ok = [i for i in range(len(qs)) if all(x >= PRECISION for x in prec[i:])]
    i = ok[0] if ok else int(np.argmax(f1))
    t_high = float(qs[i])
    t_low = float(max([t for t, r in zip(qs, rec) if r >= 0.995], default=qs[0]))
    return t_high, min(t_low, t_high), float(f1[i])


def _export(rf):
    trees = []
    for est in rf.estimators_:
        t = est.tree_
        mgl = getattr(t, "missing_go_to_left", np.zeros(t.node_count, dtype=np.uint8))
        thr = [float(x) if np.isfinite(x) else (1.7976931348623157e308 if x > 0 else -1.7976931348623157e308) for x in t.threshold]
        trees.append(dict(left=t.children_left.tolist(), right=t.children_right.tolist(), feature=t.feature.tolist(), threshold=thr,
                          missing_left=[int(x) for x in mgl], value=[float(v[0][1] / v[0].sum()) for v in t.value]))
    return trees


def train(reviews=(), tmp="/tmp", progress=lambda step: None):
    """reviews: [(listing record, other listing record, 1 same | 0 different)]. Returns the model as a dict, plus what it learnt from."""
    progress("reading the simulated tours")
    tr, _, truth, test_cities = split()
    voc = Path(tmp) / "tour_features_only.json"
    empty_model(voc)
    progress("computing features (worker)")
    sim = features(voc, tr)
    rev = features(voc, [x for a, b, _ in reviews for x in (a, b)], [(a["listing_id"], b["listing_id"]) for a, b, _ in reviews]) if reviews else []
    X = np.array([x for _, _, x, _, _ in sim], dtype=float)
    X = blank(X)
    if rev:
        X = np.vstack([X, np.array([x for _, _, x, _, _ in rev], dtype=float)])
    y = np.array([int(truth[a] == truth[b]) for a, b, *_ in sim] + [lab for _, _, lab in reviews])
    city = {r["listing_id"]: r["city"] for r in tr}
    groups = np.array([city[a] for a, *_ in sim] + ["review"] * len(rev))
    progress("cross-validating for the thresholds")
    oof = np.zeros(len(y))
    for a, b in GroupKFold(3).split(X, y, groups):
        oof[b] = _forest().fit(X[a], y[a]).predict_proba(X[b])[:, 1]
    t_high, t_low, f1 = _thresholds(oof, y)
    progress("training the forest")
    rf = _forest().fit(X, y)
    model = dict(features=FEATURES, t_high=t_high, t_low=t_low, geo_km=GEO_KM, trees=_export(rf))
    imp = {f: round(float(v), 4) for f, v in zip(FEATURES, rf.feature_importances_)}
    return model, dict(train_pairs=len(y), positives=int(y.sum()), review_pairs=len(rev), oof_f1=round(f1, 4), t_high=round(t_high, 4),
                       t_low=round(t_low, 4), train_cities=len({r["city"] for r in tr}), test_cities=test_cities, importance=imp)


def _pairs(groups):
    return sum(n * (n - 1) // 2 for n in Counter(groups).values())


def prf(items):
    """items: (predicted group, true group). Pairwise precision, recall and F1 over all pairs of items (tests/evaluate.py)."""
    tp, pred, true = _pairs(items), _pairs(p for p, _ in items), _pairs(t for _, t in items)
    p, r = tp / max(pred, 1), tp / max(true, 1)
    return p, r, 2 * p * r / max(p + r, 1e-9)


def sim_scores(model_file):
    """The test cities, never trained on."""
    m = json.loads(Path(model_file).read_text())
    _, te, truth, test_cities = split()
    out = features(model_file, te)
    y = np.array([truth[a] == truth[b] for a, b, *_ in out])
    pr = np.array([p for _, _, _, p, _ in out]) >= m["t_high"]
    tp = int((pr & y).sum())
    true_pairs = _pairs(truth[r["listing_id"]] for r in te)
    P, R = tp / max(pr.sum(), 1), tp / max(true_pairs, 1)
    merged = merge(model_file, te)
    mp, mr, mf = prf([(merged[r["listing_id"]]["product"] or "held " + r["listing_id"], truth[r["listing_id"]]) for r in te])
    held = sum(1 for o in merged.values() if o["product"] is None)
    reviews = sum(1 for o in merged.values() if o["reviews"])
    return dict(set=f"simulated tours of {len(test_cities)} test cities (never trained on)", listings=len(te), pairs=len(out), true_pairs=true_pairs,
                precision=round(float(P), 4), recall=round(float(R), 4), f1=round(float(2 * P * R / max(P + R, 1e-9)), 4),
                merge_precision=round(mp, 4), merge_recall=round(mr, 4), merge_f1=round(mf, 4), merge_to_person=reviews, merge_unlinked=held,
                merge_products=len({o["product"] for o in merged.values() if o["product"]}), true_products=len({truth[r["listing_id"]] for r in te}))


# ------------------------------------------------------------------------------------------------- real data
def has_real():
    return any(REAL.glob("osm_*.json"))


def real_attractions():
    """OpenStreetMap attractions as TBO's catalogue (supplier "OSM"), the Wikidata items they link to as a new supplier ("W").
    Each is a tour of its name only, at its location, in the TBO city it was downloaded for; tours are read against TBO's own
    places, as the live matcher reads them. -> records, entity of each record (the answer key: OpenStreetMap's wikidata= tag)."""
    recs, ent, linked = [], {}, set()
    for f in sorted(REAL.glob("osm_*.json")):
        for e in json.loads(f.read_text())["elements"]:
            t, name = e.get("tags", {}), (e.get("tags", {}).get("name:en") or e.get("tags", {}).get("name") or "").strip()
            lat, lon = e.get("lat", (e.get("center") or {}).get("lat")), e.get("lon", (e.get("center") or {}).get("lon"))
            if not name or lat is None:
                continue
            rid = f"O-{e['type'][0]}{e['id']}"
            q = t.get("wikidata", "").strip()
            ent[rid] = q if re.fullmatch(r"Q\d+", q) else rid
            linked.add(q)
            recs.append(record(rid, "OSM", e["tbo_city"], dict(title=name, lat=lat, lon=lon, city=e["tbo_city"])))
    city_of = defaultdict(set)                                       # a Wikidata item lies in the city of the OpenStreetMap elements linking to it
    for r in recs:
        city_of[ent[r["listing_id"]]].add(r["city"])
    for b in json.loads((REAL / "wikidata.json").read_text()):
        q, name = b["item"]["value"].rsplit("/", 1)[-1], (b.get("label") or {}).get("value", "").strip()
        m = re.match(r"Point\(([-\d.eE]+) ([-\d.eE]+)\)", (b.get("coord") or {}).get("value", ""))
        rid = f"W-{q}"
        if not name or q not in linked or rid in ent:                 # one row per item (an item with two locations comes twice)
            continue
        ent[rid] = q
        for city in sorted(city_of[q])[:1]:
            recs.append(record(rid, "W", city, dict(title=name, lat=float(m.group(2)) if m else None, lon=float(m.group(1)) if m else None, city=city)))
    return recs, ent


def real_scores(model_file):
    """The model on real attractions. For each Wikidata item, as the workers decide: link to the best OpenStreetMap attraction
    (at least t_high, and not as close as CLOSE to the next one), send it to a person (at least t_low), or leave it alone (missed);
    an OpenStreetMap attraction is linked once at most."""
    t0 = time.time()
    m = json.loads(Path(model_file).read_text())
    recs, ent = real_attractions()
    out = [o for o in features(model_file, recs) if (o[0][0] == "W") != (o[1][0] == "W")]      # Wikidata against OpenStreetMap only
    score = defaultdict(list)
    for a, b, _, p, _ in out:
        w, o = (a, b) if a.startswith("W-") else (b, a)
        score[w].append((p or 0.0, o))
    items = [r["listing_id"] for r in recs if r["supplier"] == "W"]
    n = dict(items=len(items), right=0, wrong=0, to_person=0, to_person_true_in_top3=0, missed=sum(1 for w in items if not score.get(w)))
    known = {a["attraction_id"] for a in csv.DictReader(open(DATA / "attractions.csv"))}       # TBO's own places come from Wikidata
    n.update(tbo_places=sum(1 for w in items if ent[w] in known), tbo_places_right=0)
    taken = set()
    for w in sorted(score, key=lambda w: (-max(s for s, _ in score[w]), w)):
        q = ent[w]
        open_ = sorted([(s, o) for s, o in score[w] if s >= m["t_low"] and o not in taken], reverse=True)
        if not open_:
            n["missed"] += 1
        elif open_[0][0] >= m["t_high"] and not (len(open_) > 1 and open_[0][0] - open_[1][0] < CLOSE):
            n["right" if ent[open_[0][1]] == q else "wrong"] += 1
            n["tbo_places_right"] += ent[open_[0][1]] == q and q in known
            taken.add(open_[0][1])
        else:
            n["to_person"] += 1
            n["to_person_true_in_top3"] += any(ent[o] == q for _, o in open_[:3])
    osm_of = Counter(ent[r["listing_id"]] for r in recs if r["supplier"] == "OSM")
    true_pairs = sum(osm_of[ent[w]] for w in items)                  # every (Wikidata item, OpenStreetMap element tagged with it)
    y = np.array([ent[a] == ent[b] for a, b, *_ in out], dtype=bool)
    pr = np.array([(p or 0.0) >= m["t_high"] for *_, p, _ in out], dtype=bool)
    tp = int((pr & y).sum())
    P, R = tp / max(int(pr.sum()), 1), tp / max(true_pairs, 1)
    k = max(n["items"], 1)
    return dict(set="OpenStreetMap <-> Wikidata attractions", cities=len({r["city"] for r in recs}),
                catalogue=sum(1 for r in recs if r["supplier"] == "OSM"), **n,
                auto_right_pct=round(100 * n["right"] / k, 1), to_person_pct=round(100 * n["to_person"] / k, 1), missed_pct=round(100 * n["missed"] / k, 1),
                auto_precision=round(n["right"] / max(n["right"] + n["wrong"], 1), 4), pairs=len(out), true_pairs=true_pairs,
                true_pairs_found=int(y.sum()), pair_precision=round(float(P), 4), pair_recall=round(float(R), 4),
                pair_f1=round(float(2 * P * R / max(P + R, 1e-9)), 4), t_high=m["t_high"], t_low=m["t_low"], seconds=round(time.time() - t0, 1))
