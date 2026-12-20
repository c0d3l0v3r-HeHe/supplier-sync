"""
Builds the data the supplier services start from, and TBO's own catalogue.

  python build_data.py            (run from anywhere; needs pandas and Pillow, i.e. the project venv)

Inputs, all in ../source/ (nothing new is invented about the hotels):
  round1/gen_hotels.py + listings.csv           Round 1 generator, re-run in memory to recover the true hotels behind
                                                the dataset (it is seeded; the listings it rebuilds are checked byte-for-byte)
  synthetic/*.csv                               rooms, offers and the availability-change feed of suppliers A, B, C
  enrichment/*.csv, gen_enrichment.py           photos and amenities (every city); the photo files themselves are the
                                                ones already in supplierN/data/images/ (or source/enrichment/images/ if present)

Outputs:
  supplierN/data/seed/                          what supplier N's database starts with, and what its simulator releases
     listings.jsonl     content messages live at start (hotel + rooms + photos + amenities)
     offers.jsonl       rate messages live at start
     new_listings.jsonl held back (HOLDBACK share): released by the simulator as new hotels, with their offers
     geo_fixes.jsonl    listings whose location is > 500 m off or missing, with the corrected location
     rate_changes.jsonl the supplier's own price / availability changes (from availability_events.csv), replayed
  supplierN/data/images/                        that supplier's photo files
  ../tbo/catalogue/                             TBO's catalogue (content only, no prices) + images
  truth/                                        answer keys, never served by any service
"""
import csv
import json
import math
import random
import shutil
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent                 # databases/suppliers
SRC = HERE.parent / "source"                           # databases/source
GEN = SRC / "round1" / "gen_hotels.py"
LISTINGS = SRC / "round1" / "listings.csv"
SYN = SRC / "synthetic"
ENR = SRC / "enrichment"
TBO = HERE.parent / "tbo" / "catalogue"
TRUTH = HERE / "truth"

SUPPLIERS = {"supplier1": "A", "supplier2": "B", "supplier3": "C"}
SEED = 31
HOLDBACK = 0.10          # share of each supplier's listings that only appear later, as "new hotel" events
TBO_SHARE = 0.70         # share of the true hotels TBO's catalogue already has
GEO_FIX_M = 500          # a listing this far from the true location (or with none) can receive a location fix


def true_hotels():
    """Re-run the Round 1 generator in memory and return its true hotels; refuse if the listings differ."""
    import tempfile
    src = GEN.read_text()
    with tempfile.TemporaryDirectory() as tmp:
        src = src.replace('OUT = Path(__file__).parent / "data" / "synthetic"', f'OUT = Path({tmp!r})')
        ns = {"__file__": str(GEN), "__name__": "regen"}
        exec(compile(src, str(GEN), "exec"), ns)
        if (Path(tmp) / "listings.csv").read_text() != LISTINGS.read_text():
            sys.exit("gen_hotels.py no longer rebuilds listings.csv exactly; not using it")
    return {p["property_id"]: p for p in ns["properties"]}


def clean(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    if hasattr(v, "item"):
        return v.item()
    return v


def metres(lat1, lon1, lat2, lon2):
    return 1000 * math.hypot((lat1 - lat2) * 111, (lon1 - lon2) * 111 * math.cos(math.radians((lat1 + lat2) / 2)))


def write_jsonl(path, rows):
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r, separators=(",", ":"), ensure_ascii=False) + "\n")


def build_suppliers(props):
    L = pd.read_csv(LISTINGS, dtype={"listing_id": str, "phone": str})
    RL = pd.read_csv(SYN / "room_listings.csv")
    OF = pd.read_csv(SYN / "offers.csv")
    EV = pd.read_csv(SYN / "availability_events.csv")
    PH = pd.read_csv(ENR / "supplier_photos.csv")
    AM = pd.read_csv(ENR / "supplier_amenities.csv")
    rooms = {k: g for k, g in RL.groupby("listing_id")}
    photos = {k: g for k, g in PH.groupby("listing_id")}
    amen = {k: list(g.text) for k, g in AM.groupby("listing_id")}
    offers_by_room = {k: g for k, g in OF.groupby("room_listing_id")}
    TRUTH.mkdir(exist_ok=True)
    truth_rows = []
    for folder, code in SUPPLIERS.items():
        rnd = random.Random(f"{SEED}-{code}")
        out = HERE / folder / "data"
        seed_dir, img_dir = out / "seed", out / "images"
        shutil.rmtree(seed_dir, ignore_errors=True)           # photo files are kept: they are also this script's input
        seed_dir.mkdir(parents=True)
        img_dir.mkdir(exist_ok=True)
        mine = L[L.supplier == code].sort_values("listing_id")
        ids = list(mine.listing_id)
        held = set(rnd.sample(ids, round(HOLDBACK * len(ids))))
        live_msgs, live_offers, new_msgs, fixes = [], [], [], []
        for r in mine.to_dict("records"):
            lid = r["listing_id"]
            hotel = {k: clean(r[k]) for k in ["name", "address", "city", "lat", "lon", "phone", "stars"]}
            rr = [{k: clean(x[k]) for k in ["room_listing_id", "room_name", "max_occupancy", "size_m2"]}
                  for x in (rooms[lid].to_dict("records") if lid in rooms else [])]
            ph = [{"url": f"/images/{p.file}", "width": int(p.width), "height": int(p.height)}
                  for p in photos[lid].itertuples()] if lid in photos else []
            for p in ph:
                name = p["url"].split("/")[-1]
                if (ENR / "images" / name).is_file():
                    shutil.copy(ENR / "images" / name, img_dir)
                elif not (img_dir / name).is_file():
                    sys.exit(f"photo {name} is in neither {ENR / 'images'} nor {img_dir}")
            msg = dict(kind="upsert", listing_id=lid, supplier=code, version=1, hotel=hotel, rooms=rr,
                       photos=ph, amenities=amen.get(lid, []))
            offs = []
            for x in rr:
                g = offers_by_room.get(x["room_listing_id"])
                if g is not None:
                    offs += [dict(kind="rate", offer_id=o["offer_id"], room_listing_id=o["room_listing_id"], supplier=code,
                                  version=1, offer={k: clean(o[k]) for k in ["board", "price", "currency", "price_basis",
                                                                             "taxes", "cancellation", "payment", "availability"]})
                             for o in g.to_dict("records")]
            if lid in held:
                new_msgs.append(dict(listing=msg, offers=offs))
            else:
                live_msgs.append(msg)
                live_offers += offs
            p = props[int(r["property_id"])]
            lat, lon = hotel["lat"], hotel["lon"]
            if lat is None or lon is None or metres(lat, lon, p["lat"], p["lon"]) > GEO_FIX_M:
                fixes.append(dict(listing_id=lid, lat=round(p["lat"], 6), lon=round(p["lon"], 6)))
            truth_rows.append((lid, code, int(r["property_id"]), "new" if lid in held else "initial"))
        rnd.shuffle(new_msgs)
        ev = EV[EV.supplier == code].sort_values(["ts", "event_id"])
        changes = [dict(offer_id=e["offer_id"], change=e["change"], price=clean(e["price"]), currency=e["currency"],
                        price_basis=e["price_basis"], availability=e["availability"]) for e in ev.to_dict("records")]
        write_jsonl(seed_dir / "listings.jsonl", live_msgs)
        write_jsonl(seed_dir / "offers.jsonl", live_offers)
        write_jsonl(seed_dir / "new_listings.jsonl", new_msgs)
        write_jsonl(seed_dir / "geo_fixes.jsonl", fixes)
        write_jsonl(seed_dir / "rate_changes.jsonl", changes)
        n_img = len(list(img_dir.iterdir()))
        print(f"{folder} ({code}): {len(live_msgs)} hotels and {len(live_offers)} offers at start, {len(new_msgs)} new hotels held back, "
              f"{len(fixes)} location fixes, {len(changes)} rate changes, {n_img} photos")
    with open(TRUTH / "supplier_listings_truth.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["listing_id", "supplier", "property_id", "appears"])
        w.writerows(truth_rows)


def room_name(cls, bed, view):
    beds = {"King": "1 King Bed", "Queen": "1 Queen Bed", "Double": "1 Double Bed", "Twin": "2 Twin Beds"}
    parts = [cls if "Suite" in cls else f"{cls} Room"]
    if isinstance(bed, str) and bed:
        parts.append(beds.get(bed, bed))
    if isinstance(view, str) and view:
        parts.append(f"{view} View")
    return ", ".join(parts)


def build_tbo(props):
    """TBO's catalogue: a clean, curated copy of most true hotels. Content only (no prices)."""
    sys.path.insert(0, str(ENR))
    import gen_enrichment as GE                                       # same drawings as the supplier photos
    rnd = random.Random(f"{SEED}-TBO")
    pids = sorted(props)
    have = sorted(rnd.sample(pids, round(TBO_SHARE * len(pids))))
    order = sorted(have, key=lambda p: (props[p]["city"], props[p]["name"], p))   # ids do not reveal the true id
    tbo_id = {p: f"TBO-{i + 1:05d}" for i, p in enumerate(order)}
    RT = pd.read_csv(SYN / "room_types_truth.csv")
    HP = pd.read_csv(ENR / "hotel_photos_truth.csv")
    HA = pd.read_csv(ENR / "hotel_amenities_truth.csv")
    L = pd.read_csv(LISTINGS)
    shutil.rmtree(TBO / "images", ignore_errors=True)          # only what this script writes (README.md stays)
    (TBO / "images").mkdir(parents=True)
    hotels, rooms, photos, amen, truth = [], [], [], [], []
    for p in order:
        h, t = props[p], tbo_id[p]
        hotels.append(dict(tbo_hotel_id=t, name=h["name"], chain=h.get("chain") or "",
                           address=f"{h['street']}, {h['locality']}, {h['city']} {h['pincode']}".strip(),
                           locality=h["locality"], city=h["city"], lat=round(h["lat"], 6), lon=round(h["lon"], 6),
                           phone=h["phone"], stars=h["stars"]))
        truth.append((t, p))
        for i, r in enumerate(RT[RT.property_id == p].itertuples()):
            rooms.append(dict(tbo_room_id=f"{t}-R{i + 1:02d}", tbo_hotel_id=t, room_name=room_name(r.cls, r.bed, r.view),
                              max_occupancy=int(r.occupancy), size_m2=int(r.size_m2)))
        g = L[L.property_id == p]
        stars = g.stars.dropna().median() if g.stars.notna().any() else 3
        pal = GE.palette(GE.rng_for("pal", p))
        for i, ph in enumerate(HP[HP.property_id == p].itertuples()):
            im = GE.DRAW[ph.kind](GE.rng_for("draw", p, ph.kind), pal, stars)
            fn = f"{t}_{i}.jpg"
            im.save(TBO / "images" / fn, "JPEG", quality=90)
            photos.append(dict(tbo_hotel_id=t, file=fn, kind=ph.kind, width=im.size[0], height=im.size[1]))
        amen += [dict(tbo_hotel_id=t, amenity=a.replace("_", " ").capitalize()) for a in HA[HA.property_id == p].amenity]
    for name, rows in [("hotels", hotels), ("rooms", rooms), ("photos", photos), ("amenities", amen)]:
        pd.DataFrame(rows).to_csv(TBO / f"{name}.csv", index=False)
    with open(TRUTH / "tbo_catalogue_truth.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["tbo_hotel_id", "property_id"])
        w.writerows(truth)
    listed = set(L.property_id)
    print(f"TBO catalogue: {len(hotels)} of {len(pids)} true hotels ({len(set(have) & listed)} also listed by a supplier, "
          f"{len(listed - set(have))} supplier-only hotels it lacks), {len(rooms)} room types, {len(photos)} photos, "
          f"{len(amen)} amenities")


if __name__ == "__main__":
    props = true_hotels()
    build_suppliers(props)
    build_tbo(props)
