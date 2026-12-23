"""
Training and testing the hotel model. The numbers a model learns from are made by the Rust worker itself (`worker texts`,
`worker features`), so training, testing and the live matcher can never disagree. Python only fits the trees and counts results.

  train()         simulated training set (half of its addresses, phones and stars blanked, so "missing" is learnt as "unknown")
                  plus the decisions people made in the review queue
  sim_scores()    pairwise precision / recall / F1 on the simulated test set s2, at the model's link threshold
  real_scores()   real hotels: OpenStreetMap as TBO's catalogue, Wikidata as a new supplier, answer key = the wikidata= tags
                  OpenStreetMap volunteers added. Decided the way the worker decides (link / a person / new hotel).
"""
import csv
import glob
import json
import os
import re
import subprocess
import tempfile
from collections import defaultdict
from pathlib import Path

import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.model_selection import GroupKFold

WORKER = os.environ.get("WORKER_BIN", "worker")
DATA = Path(os.environ.get("TRAIN_DATA", "/app/model/data"))
REAL = Path(os.environ.get("REAL_DATA", "/app/real/osm_wikidata"))
FEATURES = ["name_jw", "name_tsr", "name_tset", "name_tfidf", "core_jw", "core_tset", "addr_tset", "addr_tfidf",
            "house_eq", "geo_km", "phone_eq", "star_diff"]
BLANK = {"address": 0.5, "phone": 0.5, "stars": 0.5}            # share of training listings without each field, chosen up front
CLOSE = 0.05                                                    # state.rs: two hotels this close in score go to a person
COUNTRY = {"IN": "India", "AE": "UAE", "TH": "Thailand", "SG": "Singapore", "GB": "UK"}


def _num(x):
    try:
        v = float(x)
        return v if v == v else None
    except (TypeError, ValueError):
        return None


def record(listing_id, supplier, name, address, city, lat, lon, phone, stars):
    return dict(listing_id=str(listing_id), supplier=supplier, hotel=dict(name=name or "", address=address or "", city=city or "",
                                                                          lat=_num(lat), lon=_num(lon), phone=phone or "", stars=_num(stars)))


def listings(name):
    """Simulated listings with their answer key (property_id)."""
    rows = list(csv.DictReader(open(DATA / name / "listings.csv")))
    recs = [record(r["listing_id"], r["supplier"], r["name"], r["address"], r["city"], r["lat"], r["lon"], r["phone"], r["stars"]) for r in rows]
    return recs, {r["listing_id"]: r["property_id"] for r in rows}


def blank(recs, seed=0):
    """Take fields out of training listings at random, the same way for every run."""
    rng = np.random.default_rng(seed)
    for field, p in BLANK.items():
        for r, gone in zip(recs, rng.random(len(recs)) < p):
            if gone:
                r["hotel"][field] = None if field == "stars" else ""
    return recs


def _worker(args, lines):
    p = subprocess.run([WORKER, *args], input="".join(json.dumps(x) + "\n" for x in lines), capture_output=True, text=True, check=True)
    return [json.loads(ln) for ln in p.stdout.splitlines()]


def features(model_file, recs, pairs=None):
    """[(a, b, x[12], p or None)]. Without pairs: every pair the worker's blocking would compare."""
    out = _worker(["features", str(model_file)], recs + [dict(a=a, b=b) for a, b in pairs or []])
    return [(o["a"], o["b"], [np.nan if v is None else v for v in o["x"]], o.get("p")) for o in out]


def vocabularies(recs, path):
    """Fit the two TF-IDF vocabularies on the worker's normalised text; write a model file without trees."""
    t = _worker(["texts"], recs)
    name, addr = (TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 3)).fit([x[k] for x in t]) for k in ("n_name", "n_addr"))
    voc = lambda v: dict(vocab={k: int(i) for k, i in v.vocabulary_.items()}, idf=v.idf_.tolist())
    model = dict(features=FEATURES, t_high=0.5, t_low=0.2, trees=[], tfidf_name=voc(name), tfidf_addr=voc(addr))
    Path(path).write_text(json.dumps(model))
    return model


def _forest():
    return RandomForestClassifier(n_estimators=300, min_samples_leaf=2, n_jobs=-1, random_state=42)


def _thresholds(oof, y):
    """t_high: the F1-best threshold; t_low: the highest one that still finds 99.5% of true pairs (train.py's rule)."""
    qs = np.unique(np.quantile(oof, np.linspace(0, 1, 801)))
    f1, rec = [], []
    for t in qs:
        pr = oof >= t
        tp = (pr & (y == 1)).sum()
        p, r = (tp / pr.sum() if pr.sum() else 0), tp / (y == 1).sum()
        f1.append(2 * p * r / (p + r) if p + r else 0)
        rec.append(r)
    t_high = float(qs[int(np.argmax(f1))])
    t_low = float(max(t for t, r in zip(qs, rec) if r >= 0.995))
    return t_high, min(t_low, t_high), float(max(f1))


def _export(rf):
    trees = []
    for est in rf.estimators_:
        t = est.tree_
        mgl = getattr(t, "missing_go_to_left", np.zeros(t.node_count, dtype=np.uint8))
        thr = [float(x) if np.isfinite(x) else (1.7976931348623157e308 if x > 0 else -1.7976931348623157e308) for x in t.threshold]
        trees.append(dict(left=t.children_left.tolist(), right=t.children_right.tolist(), feature=t.feature.tolist(), threshold=thr,
                          missing_left=[int(x) for x in mgl], value=[float(v[0][1] / v[0].sum()) for v in t.value]))
    return trees


def train(reviews=(), progress=lambda step: None):
    """reviews: [(listing record, hotel record, 1 same | 0 different)]. Returns the model as a dict, plus what it learnt from."""
    progress("reading the simulated training set")
    recs, truth = listings("train")
    blank(recs)
    with tempfile.TemporaryDirectory() as tmp:
        voc = Path(tmp) / "vocabularies.json"
        progress("fitting the vocabularies")
        model = vocabularies(recs + [x for a, b, _ in reviews for x in (a, b)], voc)
        progress("computing features (worker)")
        sim = features(voc, recs)
        rev = features(voc, [x for a, b, _ in reviews for x in (a, b)], [(a["listing_id"], b["listing_id"]) for a, b, _ in reviews]) if reviews else []
    X = np.array([x for _, _, x, _ in sim + rev], dtype=float)
    y = np.array([int(truth[a] == truth[b]) for a, b, _, _ in sim] + [lab for _, _, lab in reviews])
    city = {r["listing_id"]: r["hotel"]["city"] for r in recs}
    groups = np.array([city[a] for a, _, _, _ in sim] + ["review"] * len(rev))
    progress("cross-validating for the thresholds")
    oof = np.zeros(len(y))
    for a, b in GroupKFold(3).split(X, y, groups):
        oof[b] = _forest().fit(X[a], y[a]).predict_proba(X[b])[:, 1]
    t_high, t_low, f1 = _thresholds(oof, y)
    progress("training the forest")
    rf = _forest().fit(X, y)
    model.update(t_high=t_high, t_low=t_low, trees=_export(rf))
    return model, dict(train_pairs=len(y), positives=int(y.sum()), review_pairs=len(rev), oof_f1=round(f1, 4),
                       t_high=round(t_high, 4), t_low=round(t_low, 4))


def sim_scores(model_file):
    m = json.loads(Path(model_file).read_text())
    recs, truth = listings("s2")
    out = features(model_file, recs)
    y = np.array([truth[a] == truth[b] for a, b, _, _ in out])
    pr = np.array([p for *_, p in out]) >= m["t_high"]
    tp = int((pr & y).sum())
    P, R = tp / max(pr.sum(), 1), tp / max(y.sum(), 1)
    return dict(set="simulated s2", pairs=len(out), precision=round(float(P), 4), recall=round(float(R), 4), f1=round(float(2 * P * R / max(P + R, 1e-9)), 4))


# ------------------------------------------------------------------------------------------------- real data
def real_hotels():
    """OpenStreetMap hotels (the catalogue, supplier TBO) and the Wikidata hotels linked from them (supplier W), with entities."""
    osm, seen = [], set()
    for f in sorted(glob.glob(str(REAL / "osm_*.json"))):
        cc = Path(f).stem.split("_")[1]
        for e in json.load(open(f))["elements"]:
            lid = f"O-{e['type'][0]}{e['id']}"
            if lid in seen:
                continue
            seen.add(lid)
            t = e.get("tags", {})
            qid = t.get("wikidata", "").strip()
            addr = ", ".join(x for x in [" ".join(filter(None, [t.get("addr:housenumber"), t.get("addr:street")])), t.get("addr:city"), t.get("addr:postcode")] if x)
            osm.append(dict(id=lid, sup="TBO", cc=cc, name=t.get("name:en") or t.get("name", ""), address=addr,
                            phone=t.get("phone") or t.get("contact:phone") or "", stars=t.get("stars"),
                            lat=e.get("lat", e.get("center", {}).get("lat")), lon=e.get("lon", e.get("center", {}).get("lon")),
                            entity=qid if re.fullmatch(r"Q\d+", qid) else f"osm-{e['type'][0]}{e['id']}"))
    linked = {}
    for r in osm:
        if r["entity"].startswith("Q"):
            linked.setdefault(r["entity"], r["cc"])
    wd = {}
    for b in json.load(open(REAL / "wikidata.json")):
        q = b["item"]["value"].rsplit("/", 1)[1]
        r = wd.setdefault(q, dict(id=f"W-{q}", sup="W", cc=linked.get(q, ""), name="", address="", phone="", stars=None, lat=None, lon=None, entity=q))
        v = lambda k: b.get(k, {}).get("value", "")
        r["name"] = r["name"] or v("label")
        r["address"] = r["address"] or ", ".join(x for x in [v("addr"), v("postal")] if x)
        r["phone"] = r["phone"] or v("phone")
        m = re.match(r"Point\(([-\d.]+) ([-\d.]+)\)", v("coord"))
        if m and r["lat"] is None:
            r["lon"], r["lat"] = float(m.group(1)), float(m.group(2))
    rows = [r for r in osm + list(wd.values()) if r["name"].strip() and r["cc"] in COUNTRY]
    have = {r["entity"] for r in rows if r["sup"] == "TBO" and r["entity"].startswith("Q")}
    rows = [r for r in rows if r["sup"] == "TBO" or r["entity"] in have]
    recs = [record(r["id"], r["sup"], r["name"], r["address"], COUNTRY[r["cc"]], r["lat"], r["lon"], r["phone"], r["stars"]) for r in rows]
    return recs, {r["id"]: r["entity"] for r in rows}


def real_scores(model_file):
    m = json.loads(Path(model_file).read_text())
    recs, ent = real_hotels()
    out = features(model_file, recs)
    score = defaultdict(list)
    for a, b, _, p in out:
        w, o = (a, b) if a.startswith("W-") else (b, a)
        score[w].append((p, o))
    items = [r["listing_id"] for r in recs if r["supplier"] == "W"]
    n = dict(items=len(items), right=0, wrong=0, to_person=0, to_person_true_in_top3=0, missed=0)
    n["missed"] = sum(1 for w in items if not score.get(w))
    taken = set()
    for w in sorted(score, key=lambda w: (-max(s for s, _ in score[w]), w)):
        q = ent[w]
        open_ = sorted([(s, o) for s, o in score[w] if s >= m["t_low"] and o not in taken], reverse=True)
        if not open_:
            n["missed"] += 1
        elif open_[0][0] >= m["t_high"] and not (len(open_) > 1 and open_[0][0] - open_[1][0] < CLOSE):
            n["right" if ent[open_[0][1]] == q else "wrong"] += 1
            taken.add(open_[0][1])
        else:
            n["to_person"] += 1
            n["to_person_true_in_top3"] += any(ent[o] == q for _, o in open_[:3])
    y = np.array([ent[a] == ent[b] for a, b, _, _ in out])
    pr = np.array([p for *_, p in out]) >= m["t_high"]
    tp = int((pr & y).sum())
    P, R = tp / max(pr.sum(), 1), tp / max(y.sum(), 1)
    k = n["items"]
    return dict(set="OpenStreetMap ↔ Wikidata hotels", **n, auto_right_pct=round(100 * n["right"] / k, 1),
                to_person_pct=round(100 * n["to_person"] / k, 1), missed_pct=round(100 * n["missed"] / k, 1),
                auto_precision=round(n["right"] / max(n["right"] + n["wrong"], 1), 4), pairs=len(out), pair_precision=round(float(P), 4),
                pair_recall=round(float(R), 4), pair_f1=round(float(2 * P * R / max(P + R, 1e-9)), 4), t_high=m["t_high"], t_low=m["t_low"])
