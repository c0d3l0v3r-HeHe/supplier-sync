"""
Dashboard: one web page over the running system.

  python -m dashboard.server [--plan 3] [--load] [--port 8800]

On start it makes sure the master store holds S1 (a bulk merge with the chosen plan if the store is empty, or always
with --load), then serves:

  /                      the dashboard (dashboard/web/)
  /img/<file>            supplier photos from dataset/enrichment/images
  /api/overview          store counts, cities, health of PostgreSQL / Redis / Kafka
  /api/hotels            merged hotels (filter: city, q), cheapest available offer each
  /api/hotel/<key>       one merged hotel: supplier listings, rooms with every supplier's offers, amenities, photos
  /api/benchmarks        the measured results (mean, std over runs) for the charts

Every number comes from the store or from results/*.json; nothing is mocked.
"""
import argparse
import asyncio
import json
import os
import sys
import time
from collections import Counter, defaultdict

import pandas as pd
from aiohttp import web

SYSTEM = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, SYSTEM)

import infra                                                     # noqa: E402
from core.common import load_listings                            # noqa: E402
from core import enrich as E                                     # noqa: E402

WEB = os.path.join(SYSTEM, "dashboard", "web")
ENR = os.path.join(os.path.dirname(SYSTEM), "dataset", "enrichment")
RESULTS = os.path.join(SYSTEM, "results")
PLANS = {1: "PostgreSQL + workers", 2: "Kafka + Spark", 3: "Kafka + Rust"}


class State:
    def __init__(self, plan):
        self.plan, self.loaded_at, self.load_s = plan, None, None
        L = load_listings("s1")
        self.listing = {r["listing_id"]: r for r in L.to_dict("records")}
        # enrichment (every city): supplier texts and photos per listing, photo hashes computed once
        self.amen = defaultdict(list)
        self.photos = defaultdict(list)
        if os.path.exists(os.path.join(ENR, "supplier_amenities.csv")):
            for r in pd.read_csv(os.path.join(ENR, "supplier_amenities.csv")).itertuples():
                self.amen[r.listing_id].append((r.supplier, r.text))
            for r in pd.read_csv(os.path.join(ENR, "supplier_photos.csv")).itertuples():
                self.photos[r.listing_id].append(dict(file=r.file, supplier=r.supplier, width=int(r.width), height=int(r.height),
                                                      hash=E.dhash(os.path.join(ENR, "images", r.file))))

    def refresh(self):
        """Read the store's mapping into memory (fast: a few thousand rows)."""
        with infra.pg() as c:
            hm = c.execute("SELECT listing_id, hotel_key, supplier, city FROM hotel_map WHERE hotel_key <> ''").fetchall()
            self.cheapest = dict(c.execute(
                "SELECT h.hotel_key, min(o.total_inr) FROM offer_conv o JOIN room_listing r USING (room_listing_id) "
                "JOIN hotel_map h ON h.listing_id = r.listing_id WHERE o.available GROUP BY h.hotel_key").fetchall())
        self.hotel_listings = defaultdict(list)
        self.city_of = {}
        for l, h, s, city in hm:
            self.hotel_listings[h].append(l)
            self.city_of[h] = city


def name_of(st, lids):
    """Display name: supplier A's (the cleanest feed) if present, else the first listing's."""
    for sup in ("A", "B", "C"):
        for l in lids:
            r = st.listing.get(l)
            if r and r["supplier"] == sup:
                return r["name"]
    return lids[0]


def stars_of(st, lids):
    s = [st.listing[l]["stars"] for l in lids if l in st.listing and pd.notna(st.listing[l]["stars"])]
    return float(max(s)) if s else None


def clean(v):
    return None if isinstance(v, float) and v != v else v


# ------------------------------------------------------------------ API
async def overview(req):
    st = req.app["st"]
    health = {}
    t = time.perf_counter()
    try:
        with infra.pg() as c:
            n = dict(listings=c.execute("SELECT count(*) FROM hotel_map").fetchone()[0],
                     hotels=c.execute("SELECT count(DISTINCT hotel_key) FROM hotel_map WHERE hotel_key <> ''").fetchone()[0],
                     rooms=c.execute("SELECT count(*) FROM room_listing").fetchone()[0],
                     room_types=c.execute("SELECT count(DISTINCT room_type_key) FROM room_map").fetchone()[0],
                     offers=c.execute("SELECT count(*) FROM offer_conv").fetchone()[0],
                     available=c.execute("SELECT count(*) FROM offer_conv WHERE available").fetchone()[0],
                     review=c.execute("SELECT count(*) FROM review_queue").fetchone()[0])
            sup = dict(c.execute("SELECT supplier, count(*) FROM hotel_map GROUP BY supplier").fetchall())
        health["postgres"] = round(1000 * (time.perf_counter() - t), 1)
    except Exception as e:
        return web.json_response({"error": f"PostgreSQL unreachable: {e}"}, status=503)
    t = time.perf_counter()
    try:
        r = infra.redis(); r.ping(); health["redis"] = round(1000 * (time.perf_counter() - t), 1)
        n["cached_rooms"] = sum(1 for _ in r.scan_iter("rates:*", count=5000))
    except Exception:
        health["redis"] = None
    t = time.perf_counter()
    try:
        import kafka_common as K
        K.end_offsets("events.rates"); health["kafka"] = round(1000 * (time.perf_counter() - t), 1)
    except Exception:
        health["kafka"] = None
    cities = Counter(st.city_of.values())
    multi = sum(1 for ls in st.hotel_listings.values() if len({st.listing[l]["supplier"] for l in ls if l in st.listing}) > 1)
    return web.json_response(dict(plan=st.plan, plan_name=PLANS[st.plan], loaded_at=st.loaded_at, load_s=st.load_s,
                                  counts=n, suppliers=sup, cities=sorted(cities.items(), key=lambda x: -x[1]),
                                  merged_hotels=multi, health=health))


async def hotels(req):
    st = req.app["st"]
    city, q = req.query.get("city", ""), req.query.get("q", "").lower().strip()
    limit = int(req.query.get("limit", "60"))
    out = []
    for h, lids in st.hotel_listings.items():
        if city and st.city_of.get(h) != city:
            continue
        nm = name_of(st, lids)
        if q and q not in nm.lower():
            continue
        sups = sorted({st.listing[l]["supplier"] for l in lids if l in st.listing})
        cover = next((p["file"] for s in ("A", "B", "C") for l in lids for p in st.photos.get(l, []) if p["supplier"] == s), None)
        out.append(dict(key=h, name=nm, city=st.city_of.get(h), stars=stars_of(st, lids), suppliers=sups,
                        listings=len(lids), cheapest=st.cheapest.get(h), cover=cover))
    out.sort(key=lambda x: (-len(x["suppliers"]), x["cover"] is None, x["name"]))
    return web.json_response(dict(total=len(out), hotels=out[:limit]))


async def hotel(req):
    st = req.app["st"]
    key = req.match_info["key"]
    lids = st.hotel_listings.get(key)
    if not lids:
        raise web.HTTPNotFound(text="unknown hotel")
    with infra.pg() as c:
        rooms = c.execute("SELECT r.room_listing_id, r.listing_id, r.supplier, r.room_name, m.room_type_key FROM room_listing r "
                          "LEFT JOIN room_map m USING (room_listing_id) WHERE r.listing_id = ANY(%s)", (lids,)).fetchall()
        offers = c.execute("SELECT offer_id, room_listing_id, supplier, total_inr, free_cancel_h, pay_at_hotel, board, available, "
                           "rooms_left FROM offer_conv WHERE room_listing_id = ANY(%s)", ([r[0] for r in rooms],)).fetchall()
    by_room = defaultdict(list)
    for o in offers:
        by_room[o[1]].append(dict(offer_id=o[0], supplier=o[2], total_inr=o[3], free_cancel_h=o[4], pay_at_hotel=o[5],
                                  board=o[6], available=o[7], rooms_left=o[8]))
    types = defaultdict(lambda: dict(names={}, offers=[]))
    for rid, lid, sup, rname, tkey in rooms:
        t = types[tkey or rid]
        t["names"][sup] = rname
        t["offers"] += by_room.get(rid, [])
    room_types = []
    for tkey, t in types.items():
        av = [o for o in t["offers"] if o["available"]]
        best = min(av, key=lambda o: o["total_inr"]) if av else None
        room_types.append(dict(key=tkey, names=t["names"], offers=sorted(t["offers"], key=lambda o: o["total_inr"]),
                               cheapest=best["offer_id"] if best else None, from_inr=best["total_inr"] if best else None))
    room_types.sort(key=lambda t: (t["from_inr"] is None, t["from_inr"] or 0))
    listings = []
    for l in sorted(lids, key=lambda l: st.listing.get(l, {}).get("supplier", "Z")):
        r = st.listing.get(l, {})
        listings.append(dict(listing_id=l, supplier=r.get("supplier"), name=r.get("name"), address=clean(r.get("address")),
                             phone=clean(r.get("phone")), stars=clean(r.get("stars")), lat=clean(r.get("lat")), lon=clean(r.get("lon")),
                             amenities=[t for _, t in st.amen.get(l, [])], photos=[p["file"] for p in st.photos.get(l, [])]))
    # enrichment
    texts = [(s, t) for l in lids for s, t in st.amen.get(l, [])]
    am = defaultdict(set)
    dropped = []
    for s, t in texts:
        a = E.amenity(t)
        if a:
            am[a].add(s)
        else:
            dropped.append(dict(supplier=s, text=t))
    allp = [p for l in lids for p in st.photos.get(l, [])]
    groups = E.merge_photos(allp)
    photos = [dict(file=g["keep"]["file"], supplier=g["keep"]["supplier"], width=g["keep"]["width"],
                   copies=[dict(file=c["file"], supplier=c["supplier"], width=c["width"]) for c in g["copies"]]) for g in groups]
    return web.json_response(dict(
        key=key, name=name_of(st, lids), city=st.city_of.get(key), stars=stars_of(st, lids), listings=listings,
        room_types=room_types, amenities=[dict(name=a, sources=sorted(s)) for a, s in sorted(am.items())],
        amenities_dropped=dropped, amenity_lines=len(texts), photos=photos, photos_received=len(allp),
        enriched=bool(texts or allp)))


def _summ(d, key):
    s = d.get("summary", {}).get(key)
    return None if not s else dict(mean=s["mean"], std=s.get("std", 0), n=s.get("n", 1))


async def benchmarks(req):
    def load(n):
        p = os.path.join(RESULTS, f"{n}.json")
        return json.load(open(p)) if os.path.exists(p) else {}
    out = {}
    for ds in ("s1", "s2"):
        d = load(f"scenario_a_{ds}")
        out[f"bulk_{ds}"] = {p: _summ(d.get(f"plan{p}", {}), "timings.total_with_startup_s") for p in PLANS}
        out[f"f1_{ds}"] = {p: _summ(d.get(f"plan{p}", {}), "quality.hotels.f1") for p in PLANS}
    d = load("scenario_a_crash_s2")
    out["crash_restart"] = {p: _summ(d.get(f"plan{p}", {}), "restart_to_finish_s") for p in PLANS}
    d = load("scenario_b")
    out["batch"] = {b: {p: _summ(d.get(f"plan{p}", {}), f"batch_{b}.latency_p50_s") for p in PLANS} for b in (10, 100, 1000)}
    d = load("scenario_c_capacity")
    out["backlog"] = {c: {p: _summ(d.get(f"plan{p}_drain_{c}", {}), "restart_to_empty_s") for p in PLANS} for c in (1, 2, 4, 8)}
    out["ingest"] = {p: _summ(d.get(f"plan{p}_ingest", {}), "ingest_events_per_s") for p in PLANS}
    d = load("scenario_d")
    out["query"] = {p: dict(cache=_summ(d.get(f"plan{p}", {}), "hit_Q1_p95_ms"), live=_summ(d.get(f"plan{p}", {}), "miss_Q1_p95_ms"))
                    for p in PLANS}
    e = load("enrichment")
    out["enrichment"] = e
    n = max((v or {}).get("n", 0) for v in out["bulk_s1"].values()) if out["bulk_s1"] else 0
    out["runs"] = n
    out["plans"] = PLANS
    return web.json_response(out)


async def index(req):
    return web.FileResponse(os.path.join(WEB, "index.html"))


# ------------------------------------------------------------------ start
def ensure_store(st, force):
    with infra.pg() as c:
        try:
            n = c.execute("SELECT count(*) FROM hotel_map").fetchone()[0]
        except Exception:
            n = 0
    if force or n == 0:
        from bench.plans import bulk
        print(f"loading S1 into the store with Plan {st.plan} ({PLANS[st.plan]}) ...", flush=True)
        t = time.time()
        bulk(st.plan, "s1")
        st.load_s = round(time.time() - t, 1)
    st.loaded_at = time.strftime("%Y-%m-%d %H:%M:%S")
    st.refresh()
    print(f"store ready: {len(st.hotel_listings)} hotels", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--plan", type=int, default=3, choices=[1, 2, 3])
    ap.add_argument("--load", action="store_true", help="always reload S1 with this plan on start")
    ap.add_argument("--port", type=int, default=8800)
    a = ap.parse_args()
    st = State(a.plan)
    ensure_store(st, a.load)
    app = web.Application()
    app["st"] = st
    app.router.add_get("/", index)
    app.router.add_get("/api/overview", overview)
    app.router.add_get("/api/hotels", hotels)
    app.router.add_get("/api/hotel/{key}", hotel)
    app.router.add_get("/api/benchmarks", benchmarks)
    app.router.add_static("/img/", os.path.join(ENR, "images"))
    app.router.add_static("/static/", WEB)
    web.run_app(app, host="127.0.0.1", port=a.port)


if __name__ == "__main__":
    main()
