"""
Enrichment data for every city (first built for Goa and Dubai, then extended to all 16): hotel photos and amenities, as three suppliers would send them.

The answer key is made first: each hotel's true amenities and its true photos (drawn illustrations, one per kind:
facade, room, and lobby / pool / restaurant). Then each supplier sends only part of it, in its own style:

  A  clean wholesaler   full-size photos            amenities in tidy words ("Free Wi-Fi")
  B  agency feed        smaller, sometimes cropped  amenities as codes ("WIFI", "PETS OK")
  C  local bed bank     lower quality, watermarked  amenities as free text ("Wi-fi free in all areas")

Traps:
  - the same photo arrives from two or three suppliers in different versions (size, crop, quality, watermark):
    the merged hotel must keep it once
  - "nearby" items ("Public pool nearby", "Beach 2 km away") describe the area, not the hotel: they must not
    become amenities

Outputs (in this folder):
  images/<listing_id>_<n>.jpg        the photos each supplier sends
  supplier_photos.csv                listing_id, supplier, file, width, height
  supplier_photos_truth.csv          file -> the true photo it shows (photo_id, kind)   [answer key]
  hotel_photos_truth.csv             property_id, photo_id, kind                         [answer key]
  supplier_amenities.csv             listing_id, supplier, text (as the supplier writes it)
  supplier_amenities_truth.csv       listing_id, text -> canonical amenity, or "" for a nearby trap   [answer key]
  hotel_amenities_truth.csv          property_id, amenity                                [answer key]

Re-running produces identical files (fixed seed per hotel).
"""
import csv
import math
import random
import sys
import zlib
from pathlib import Path

from PIL import Image, ImageDraw, ImageFilter, ImageFont

HERE = Path(__file__).resolve().parent
LISTINGS = HERE.parent / "round1" / "listings.csv"
CITIES = None                      # None = every city; randomness is fixed per hotel, so adding cities never changes existing ones
SEED = 21
W, H = 640, 427

# ------------------------------------------------------------------ amenities
AMENITIES = {  # canonical: (base chance, extra chance per star above 2)
    "wifi": (0.92, 0.02), "air_conditioning": (0.85, 0.04), "front_desk_24h": (0.45, 0.12), "parking": (0.55, 0.06),
    "restaurant": (0.40, 0.14), "breakfast": (0.55, 0.08), "room_service": (0.20, 0.16), "laundry": (0.40, 0.10),
    "pool": (0.25, 0.17), "bar": (0.20, 0.15), "gym": (0.10, 0.17), "spa": (0.02, 0.15), "airport_shuttle": (0.15, 0.10),
    "business_centre": (0.08, 0.10), "kids_club": (0.02, 0.07), "family_rooms": (0.30, 0.05), "ev_charging": (0.03, 0.05),
    "pet_friendly": (0.12, 0.00), "wheelchair_access": (0.25, 0.10), "beach_access": (0.00, 0.00),
}
WORDS = {  # how each supplier writes each amenity
    "A": {"wifi": "Free Wi-Fi", "air_conditioning": "Air conditioning", "front_desk_24h": "24-hour front desk",
          "parking": "Free parking", "restaurant": "On-site restaurant", "breakfast": "Breakfast available",
          "room_service": "Room service", "laundry": "Laundry service", "pool": "Outdoor swimming pool",
          "bar": "Bar / lounge", "gym": "Fitness centre", "spa": "Spa and wellness centre",
          "airport_shuttle": "Airport shuttle", "business_centre": "Business centre", "kids_club": "Kids' club",
          "family_rooms": "Family rooms", "ev_charging": "EV charging station", "pet_friendly": "Pets allowed",
          "wheelchair_access": "Wheelchair accessible", "beach_access": "Private beach access"},
    "B": {"wifi": "WIFI", "air_conditioning": "AC", "front_desk_24h": "24H DESK", "parking": "PARKING",
          "restaurant": "RESTAURANT", "breakfast": "BKFST", "room_service": "ROOM SVC", "laundry": "LAUNDRY",
          "pool": "POOL", "bar": "BAR", "gym": "GYM", "spa": "SPA", "airport_shuttle": "SHUTTLE",
          "business_centre": "BUSINESS CTR", "kids_club": "KIDS CLUB", "family_rooms": "FAMILY RM",
          "ev_charging": "EV CHARGER", "pet_friendly": "PETS OK", "wheelchair_access": "ACCESSIBLE",
          "beach_access": "BEACH"},
    "C": {"wifi": "Wi-fi free in all areas", "air_conditioning": "A/C", "front_desk_24h": "Reception 24 hrs",
          "parking": "Car park on site", "restaurant": "Restaurant & dining", "breakfast": "Brkfst avail.",
          "room_service": "In-room dining", "laundry": "Laundry", "pool": "Swimming pool (outdoor)",
          "bar": "Lounge bar", "gym": "Health club", "spa": "Spa", "airport_shuttle": "Airport transfer",
          "business_centre": "Meeting/business facilities", "kids_club": "Children's club",
          "family_rooms": "Family rooms", "ev_charging": "Electric vehicle charging", "pet_friendly": "Pet friendly",
          "wheelchair_access": "Disabled access", "beach_access": "Beachfront"},
}
NEARBY = {  # trap text, for an amenity the hotel does NOT have
    "B": {"pool": "PUBLIC POOL NEARBY", "beach_access": "BEACH 2KM", "parking": "PUBLIC PARKING NEARBY",
          "gym": "GYM NEARBY"},
    "C": {"pool": "Public pool nearby", "beach_access": "Beach 2 km away", "parking": "Street parking nearby",
          "gym": "Gym within walking distance", "restaurant": "Restaurants nearby"},
}
LISTS = {"A": 0.75, "B": 0.55, "C": 0.45}          # chance a supplier mentions each true amenity
TRAP = {"A": 0.0, "B": 0.10, "C": 0.20}             # chance a supplier adds one "nearby" item
PHOTO_SHARE = {"A": 0.75, "B": 0.55, "C": 0.50}     # chance a supplier has each true photo


def rng_for(*key):
    return random.Random(zlib.crc32("|".join(map(str, (SEED,) + key)).encode()))


BEACH = {"Goa": 0.45, "Dubai": 0.12, "Phuket": 0.45, "Bali": 0.40, "Kochi": 0.10, "Chennai": 0.08, "Mumbai": 0.06}


def true_amenities(pid, stars, city):
    r = rng_for("amen", pid)
    s = stars if stars == stars and stars else 3
    out = [a for a, (base, per) in AMENITIES.items() if r.random() < min(0.97, base + per * max(0, s - 2))]
    if city in BEACH and r.random() < BEACH[city]:
        out.append("beach_access")
    return sorted(set(out))


# ------------------------------------------------------------------ drawing
def palette(r):
    hue = r.random()
    def hsv(h, s, v):
        i = int(h * 6) % 6; f = h * 6 - int(h * 6); p, q, t = v * (1 - s), v * (1 - f * s), v * (1 - (1 - f) * s)
        c = [(v, t, p), (q, v, p), (p, v, t), (p, q, v), (t, p, v), (v, p, q)][i]
        return tuple(int(255 * x) for x in c)
    return dict(wall=hsv(hue, 0.25 + 0.2 * r.random(), 0.85 + 0.1 * r.random()), accent=hsv((hue + 0.5) % 1, 0.55, 0.65),
                trim=hsv(hue, 0.5, 0.45), warm=hsv((hue + 0.08) % 1, 0.35, 0.95))


def sky(d, r, top=(110, 170, 230), bottom=(200, 225, 245), h=H):
    for y in range(h):
        t = y / h
        d.line([(0, y), (W, y)], fill=tuple(int(top[i] + (bottom[i] - top[i]) * t) for i in range(3)))


def draw_facade(r, p, stars):
    im = Image.new("RGB", (W, H)); d = ImageDraw.Draw(im)
    sky(d, r)
    d.rectangle([0, H - 60, W, H], fill=(120, 125, 120))
    floors = max(2, min(12, int((stars or 3) * 2 + r.randint(-1, 3))))
    bw = r.randint(260, 420); x0 = (W - bw) // 2 + r.randint(-60, 60); fh = min(30, (H - 110) // floors)
    y0 = H - 60 - floors * fh - 20
    d.rectangle([x0, y0, x0 + bw, H - 60], fill=p["wall"], outline=p["trim"], width=3)
    cols = max(3, bw // 45)
    for f in range(floors):
        for c in range(cols):
            wx = x0 + 14 + c * (bw - 20) / cols; wy = y0 + 12 + f * fh
            lit = r.random() < 0.3
            d.rectangle([wx, wy, wx + (bw - 20) / cols - 12, wy + fh - 12], fill=(255, 230, 150) if lit else (90, 130, 170))
    d.rectangle([x0 + bw // 2 - 30, H - 100, x0 + bw // 2 + 30, H - 60], fill=p["trim"])
    d.rectangle([x0 - 10, y0 - 14, x0 + bw + 10, y0], fill=p["accent"])
    for k in range(r.randint(2, 5)):                       # palm trees
        tx = r.choice([r.randint(10, max(11, x0 - 30)), r.randint(min(W - 11, x0 + bw + 30), W - 10)])
        d.line([(tx, H - 60), (tx + 6, H - 150)], fill=(110, 80, 50), width=6)
        for a in range(6):
            ang = a * math.pi / 3
            d.line([(tx + 6, H - 150), (tx + 6 + 40 * math.cos(ang), H - 150 + 18 * math.sin(ang))], fill=(40, 130, 60), width=5)
    return im


def draw_room(r, p, stars):
    im = Image.new("RGB", (W, H), p["warm"]); d = ImageDraw.Draw(im)
    d.rectangle([0, H * 0.68, W, H], fill=tuple(int(c * 0.6) for c in p["trim"]))
    wx = r.randint(380, 470)
    d.rectangle([wx, 60, wx + 140, 220], fill=(150, 200, 240), outline=(255, 255, 255), width=6)
    d.line([(wx + 70, 60), (wx + 70, 220)], fill=(255, 255, 255), width=4)
    twin = r.random() < 0.35
    beds = [(60, 260), (230, 400)] if twin else [(70, 360)]
    for bx0, bx1 in beds:
        d.rectangle([bx0, 150, bx1, 230], fill=p["accent"])                     # headboard
        d.rectangle([bx0 - 10, 225, bx1 + 10, 300], fill=(245, 245, 245), outline=(200, 200, 200))
        d.rectangle([bx0 - 10, 260, bx1 + 10, 300], fill=p["trim"])
        d.ellipse([bx0 + 10, 200, bx0 + 70, 235], fill=(255, 255, 255))
        d.ellipse([bx1 - 70, 200, bx1 - 10, 235], fill=(255, 255, 255))
    d.rectangle([wx + 10, 250, wx + 50, 300], fill=p["trim"])                   # lamp table
    d.polygon([(wx + 15, 225), (wx + 45, 225), (wx + 38, 250), (wx + 22, 250)], fill=(255, 240, 180))
    return im


def draw_lobby(r, p, stars):
    im = Image.new("RGB", (W, H), tuple(min(255, c + 20) for c in p["wall"])); d = ImageDraw.Draw(im)
    for i in range(0, W, 40):                                                  # tiled floor
        d.polygon([(i, H), (i + 40, H), (W / 2 + (i + 40 - W / 2) * 0.3, H * 0.6), (W / 2 + (i - W / 2) * 0.3, H * 0.6)],
                  fill=(225, 220, 210) if (i // 40) % 2 else (205, 200, 190))
    d.rectangle([170, 180, 470, 260], fill=p["trim"]); d.rectangle([160, 170, 480, 185], fill=p["accent"])  # desk
    for cx in (60, 580):                                                       # plants
        d.rectangle([cx - 18, 300, cx + 18, 360], fill=(150, 100, 60))
        d.ellipse([cx - 45, 210, cx + 45, 310], fill=(50, 140, 70))
    d.ellipse([W / 2 - 50, 30, W / 2 + 50, 70], fill=(255, 235, 160))          # chandelier
    return im


def draw_pool(r, p, stars):
    im = Image.new("RGB", (W, H)); d = ImageDraw.Draw(im)
    sky(d, r, h=int(H * 0.45))
    d.rectangle([0, H * 0.45, W, H], fill=(225, 210, 180))
    d.rounded_rectangle([60, H * 0.55, W - 60, H - 40], radius=30, fill=(60, 170, 210), outline=(240, 240, 240), width=8)
    for k in range(6):
        y = H * 0.6 + k * 18
        d.arc([100 + 40 * k, y, 220 + 40 * k, y + 20], 0, 180, fill=(150, 220, 240), width=3)
    for k in range(r.randint(2, 4)):                                           # umbrellas
        ux = 80 + k * 150 + r.randint(-20, 20)
        d.line([(ux, H * 0.55), (ux, H * 0.38)], fill=(90, 90, 90), width=4)
        d.pieslice([ux - 50, H * 0.30, ux + 50, H * 0.46], 180, 360, fill=p["accent"])
    return im


def draw_restaurant(r, p, stars):
    im = Image.new("RGB", (W, H), tuple(int(c * 0.75) for c in p["warm"])); d = ImageDraw.Draw(im)
    d.rectangle([0, H * 0.62, W, H], fill=tuple(int(c * 0.5) for c in p["trim"]))
    for k in range(4):
        cx = 90 + k * 150
        d.ellipse([cx - 55, 240, cx + 55, 275], fill=(250, 250, 250))
        d.rectangle([cx - 5, 260, cx + 5, 330], fill=(80, 60, 50))
        for s in (-75, 75):
            d.rectangle([cx + s - 12, 250, cx + s + 12, 320], fill=p["accent"])
        d.ellipse([cx - 8, 230, cx + 8, 246], fill=(255, 200, 80))
    for k in range(5):
        d.ellipse([60 + k * 130, 40, 100 + k * 130, 80], fill=(255, 225, 150))
    return im


DRAW = {"facade": draw_facade, "room": draw_room, "lobby": draw_lobby, "pool": draw_pool, "restaurant": draw_restaurant}


def true_photos(pid, amen):
    r = rng_for("photos", pid)
    kinds = ["facade", "room"]
    if r.random() < 0.6:
        kinds.append("lobby")
    if "pool" in amen:
        kinds.append("pool")
    if "restaurant" in amen and r.random() < 0.7:
        kinds.append("restaurant")
    return kinds


# ------------------------------------------------------------------ supplier versions
def font(size):
    for f in ("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", "/usr/share/fonts/TTF/DejaVuSans-Bold.ttf"):
        if Path(f).exists():
            return ImageFont.truetype(f, size)
    return ImageFont.load_default()


def version(im, sup, r):
    """The supplier's copy of a true photo, and how it was changed."""
    how = []
    if sup == "A":
        return im.copy(), "original", 88
    if sup == "B":
        if r.random() < 0.35:
            w, h = im.size; c = 0.88
            im = im.crop((int(w * (1 - c) / 2), int(h * (1 - c) / 2), int(w * (1 + c) / 2), int(h * (1 + c) / 2))); how.append("cropped")
        im = im.resize((400, 267), Image.LANCZOS); how.append("smaller")
        return im, "+".join(how), 78
    im = im.copy()
    if r.random() < 0.3:
        im = im.point(lambda v: min(255, int(v * 1.12))); how.append("brighter")
    if r.random() < 0.6:
        d = ImageDraw.Draw(im); f = font(22)
        d.text((W - 190, H - 38), "C-BEDBANK", font=f, fill=(255, 255, 255))
        how.append("watermark")
    im = im.filter(ImageFilter.GaussianBlur(0.6)); how.append("low quality")
    return im, "+".join(how), 55


def main():
    import pandas as pd
    L = pd.read_csv(LISTINGS)
    L = (L[L.city.isin(CITIES)] if CITIES else L).sort_values("listing_id")
    img = HERE / "images"; img.mkdir(exist_ok=True)
    rows = {k: [] for k in ("hp", "sp", "spt", "sa", "sat", "ha")}
    for pid, g in L.groupby("property_id", sort=True):
        city, stars = g.city.iloc[0], g.stars.dropna().median() if g.stars.notna().any() else 3
        amen = true_amenities(pid, stars, city)
        rows["ha"] += [(pid, a) for a in amen]
        kinds = true_photos(pid, amen)
        pal = palette(rng_for("pal", pid))
        truth_imgs = {}
        for k in kinds:
            pho = f"{pid}-{k}"
            rows["hp"].append((pid, pho, k))
            truth_imgs[k] = DRAW[k](rng_for("draw", pid, k), pal, stars)
        for lst in g.itertuples():
            sup, r = lst.supplier, rng_for("sup", lst.listing_id)
            # photos
            n = 0
            for k in kinds:
                if r.random() < PHOTO_SHARE[sup] or (k == "facade" and n == 0 and sup == "A"):
                    copy, how, q = version(truth_imgs[k], sup, r)
                    fn = f"{lst.listing_id}_{n}.jpg"; n += 1
                    copy.save(img / fn, "JPEG", quality=q)
                    rows["sp"].append((lst.listing_id, sup, fn, copy.size[0], copy.size[1]))
                    rows["spt"].append((fn, f"{pid}-{k}", k, how))
            # amenities
            said = [a for a in amen if r.random() < LISTS[sup]]
            for a in said:
                rows["sa"].append((lst.listing_id, sup, WORDS[sup][a])); rows["sat"].append((lst.listing_id, WORDS[sup][a], a))
            if r.random() < TRAP[sup]:
                lacks = [a for a in NEARBY.get(sup, {}) if a not in amen]
                if lacks:
                    t = NEARBY[sup][r.choice(lacks)]
                    rows["sa"].append((lst.listing_id, sup, t)); rows["sat"].append((lst.listing_id, t, ""))
    out = {"hp": ("hotel_photos_truth.csv", ["property_id", "photo_id", "kind"]),
           "sp": ("supplier_photos.csv", ["listing_id", "supplier", "file", "width", "height"]),
           "spt": ("supplier_photos_truth.csv", ["file", "photo_id", "kind", "changes"]),
           "sa": ("supplier_amenities.csv", ["listing_id", "supplier", "text"]),
           "sat": ("supplier_amenities_truth.csv", ["listing_id", "text", "amenity"]),
           "ha": ("hotel_amenities_truth.csv", ["property_id", "amenity"])}
    for k, (name, head) in out.items():
        with open(HERE / name, "w", newline="") as f:
            w = csv.writer(f); w.writerow(head); w.writerows(rows[k])
    print(f"{L.property_id.nunique()} hotels, {len(L)} listings, {len(rows['hp'])} true photos, {len(rows['sp'])} supplier photos, "
          f"{len(rows['ha'])} true amenities, {len(rows['sa'])} supplier amenity lines "
          f"({sum(1 for x in rows['sat'] if not x[2])} nearby traps)")


if __name__ == "__main__":
    sys.exit(main())
