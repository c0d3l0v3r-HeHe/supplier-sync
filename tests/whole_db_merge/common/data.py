"""
Test data for the whole-database merge tests. Standard library only: it also runs inside the ingestor container (Python 3.12).

Two kinds of extra supplier:

  D, E, F   noisy copies of A, B and C (their starting data): some hotels dropped, names re-noised, locations shifted, phones and stars
            blanked, new ids, another currency and room-name style. The answer key is carried over from A, B and C.
  load      hotels made up from a fixed seed in test cities ("Loadcity 01", ...), far out in the southern Indian Ocean so that no
            real city is within 40 km (the ingestor would put them there). The generator knows which listing is which hotel,
            so every size has an answer key.
            "pair"   two suppliers share about 70% of their hotels (dump size, one large city)
            "block"  TBO's own catalogue for a block of 16 cities, and one supplier that lists 70% of it plus 30% new hotels (weak scaling)

  python data.py dump '<spec as JSON>' out.ndjson        write one supplier's dump (header, hotels, offers, end); prints its counts
  python data.py copies <out folder>                      write D, E, F dumps and their answer key (keys.json)
"""
import functools
import json
import math
import os
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[min(3, len(Path(__file__).resolve().parents) - 1)]   # supplier-sync (used on the host only)

# ------------------------------------------------------------------ word lists
SYL = ["ra", "ma", "ka", "sha", "vi", "na", "lo", "ta", "ri", "ya", "dev", "pur", "sun", "mi", "ja", "ga", "ha", "ni", "shi", "ki",
       "ve", "ro", "an", "am", "in", "ar", "bha", "dha", "ksha", "tri", "pra", "su", "ku", "le", "mo", "va", "da", "pa", "sa", "ti"]
KINDS = ["Hotel", "Inn", "Residency", "Suites", "Lodge", "Grand", "Palace", "Retreat", "Stay", "Comforts", "Regency", "International",
         "Heritage", "Homestay", "Guest House", "Resort", "Plaza", "Towers", "Court", "Manor"]
CHAINS = ["Treebo Trend", "FabHotel", "OYO Townhouse", "Lemon Tree", "Ginger", "Zostel", "Sterling", "Keys Lite", "Spree Hotel",
          "Clarks Inn", "Royal Orchid", "Fortune Select"]
STREET = ["Road", "Marg", "Street", "Lane", "Main Road", "Cross Road", "Ring Road", "Path"]
LOCALITY = ["Nagar", "Pura", "Colony", "Layout", "Bagh", "Ganj", "Vihar", "Puram", "Peth", "Wadi"]
ABBR = {"hotel": "Htl", "residency": "Res", "international": "Intl", "apartments": "Apts", "grand": "Grd", "palace": "Plc",
        "resort": "Rst", "suites": "Stes", "regency": "Rgcy", "heritage": "Hrtg", "guest": "Gst", "house": "Hse", "road": "Rd",
        "street": "St", "lane": "Ln", "towers": "Twrs", "plaza": "Plz", "and": "&"}
ROOMS = [("Deluxe", "King"), ("Standard", "Twin"), ("Superior", "Double"), ("Premium", "Queen"), ("Executive", "King"), ("Deluxe", "Twin")]
ROOM_ABBR = {"Deluxe": "DLX", "Standard": "STD", "Superior": "SUP", "Premium": "PREM", "Executive": "EXEC", "Junior Suite": "JR STE",
             "Suite": "STE", "King": "KNG", "Queen": "QN", "Double": "DBL", "Twin": "TWN", "Sea": "SV", "City": "CV", "Garden": "GV",
             "Pool": "PV"}
FX = {"INR": 1.0, "USD": 85.0, "AED": 23.1, "SGD": 65.0, "GBP": 110.0}     # the worker's own rates (worker/src/convert.rs)
DENSITY = 5.0                                                               # hotels per km2: a city grows in area, not in density


def rng(*parts):
    """A random generator that depends only on its parts: the same hotel gets the same data on every machine and run."""
    return random.Random("|".join(map(str, parts)))


def word(r):
    return "".join(r.choice(SYL) for _ in range(r.choice((2, 2, 3)))).capitalize()


# ------------------------------------------------------------------ test cities
def city_name(k):
    return f"Loadcity {k:02d}"


def city_centre(k):
    """City k (from 1) on a grid 1.5 degrees apart: no two test cities, and no real city, within 40 km of each other's hotels."""
    row, col = divmod(k - 1, 16)
    return -32.0 - 1.5 * row, 60.0 + 1.5 * col


@functools.lru_cache(maxsize=None)
def localities(k):
    r = rng("localities", k)
    return [f"{word(r)} {r.choice(LOCALITY)}" for _ in range(30)]


# ------------------------------------------------------------------ a true hotel, and a supplier's copy of it
def true_hotel(pid, k, hotels_in_city, seed):
    r = rng(seed, "hotel", pid)
    loc = r.choice(localities(k))
    if r.random() < 0.15:                                                    # a chain: several in one city, told apart by the area
        chain = r.choice(CHAINS)
        name = f"{chain} {loc.split()[0]}"
    else:
        pre = r.choices(["", "Hotel ", "The "], (65, 25, 10))[0]
        name, chain = pre + word(r) + (" " + word(r) if r.random() < 0.4 else "") + " " + r.choice(KINDS), None
    lat0, lon0 = city_centre(k)
    half = max(2.0, math.sqrt(hotels_in_city / DENSITY) / 2)                # km
    lat = lat0 + r.uniform(-half, half) / 111.32
    lon = lon0 + r.uniform(-half, half) / (111.32 * math.cos(math.radians(lat0)))
    house, street = r.randint(1, 999), f"{word(r)} {r.choice(STREET)}"
    return dict(name=name, chain=chain, house=house, street=street, locality=loc, city=city_name(k), lat=round(lat, 6), lon=round(lon, 6),
                pin=f"{r.randint(100, 999)}{r.randint(100, 999)}", phone=(r.randint(20, 99), r.randint(1000, 9999), r.randint(1000, 9999)),
                stars=r.choice([2, 3, 3, 3, 4, 4, 5]), price=r.uniform(1500, 4000) * r.choice([1, 1, 1.5, 2, 3]))


def typo(r, s):
    words = s.split()
    i = [j for j, w in enumerate(words) if len(w) >= 4]
    if not i:
        return s
    j = r.choice(i)
    w, p = words[j], r.randrange(1, len(words[j]) - 1)
    op = r.randrange(3)
    words[j] = w[:p] + w[p + 1:] if op == 0 else (w[:p] + w[p + 1] + w[p] + w[p + 2:] if op == 1 else w[:p] + r.choice("aeiou") + w[p + 1:])
    return " ".join(words)


def abbreviate(r, s, share=0.7):
    return " ".join(ABBR[w.lower()] if w.lower() in ABBR and r.random() < share else w for w in s.split())


def shifted(r, lat, lon, metres):
    if lat is None or lon is None:
        return lat, lon
    d, b = r.uniform(0, metres), r.uniform(0, 2 * math.pi)
    return round(lat + d * math.cos(b) / 111320, 6), round(lon + d * math.sin(b) / (111320 * math.cos(math.radians(lat))), 6)


STYLES = {   # how a supplier writes things; 0 is TBO's own clean form
    0: dict(geo=0, city_in_name=0, drop_word=0, typo=0, abbr=0, upper=0, no_phone=0, no_stars=0, short_addr=0, no_geo=0),
    1: dict(geo=150, city_in_name=0.35, drop_word=0.4, typo=0.15, abbr=0, upper=0, no_phone=0.4, no_stars=0.1, short_addr=0.5, no_geo=0),   # an OTA
    2: dict(geo=500, city_in_name=0, drop_word=0, typo=0.3, abbr=0.5, upper=0.2, no_phone=0.1, no_stars=0, short_addr=0, no_geo=0.05),    # a bed bank
}


def copy_hotel(t, code, pid, style):
    """The supplier's version of the true hotel t."""
    s, r = STYLES[style], rng("copy", code, pid)
    name = t["name"]
    if r.random() < s["drop_word"] and name.split()[0] in ("The", "Hotel") and len(name.split()) > 2:
        name = name.split(" ", 1)[1]
    if r.random() < s["abbr"]:
        name = abbreviate(r, name)
    if r.random() < s["typo"]:
        name = typo(r, name)
    if r.random() < s["city_in_name"]:
        name = f"{name} {t['city']}"
    if r.random() < s["upper"]:
        name = name.upper()
    addr = f"{t['house']}, {t['street']}, {t['locality']}, {t['city']} {t['pin']}"
    if r.random() < s["short_addr"]:
        addr = f"{t['house']}, {t['street']}, {t['city']}"
    if style == 2:
        addr = abbreviate(r, addr, 1.0).replace(", ", " ,", 1)
    a, b, c = t["phone"]
    phone = {0: f"+91 {a} {b} {c}", 1: f"+91 {a} {b} {c}", 2: f"0{a}-{b}-{c}"}[style]
    if r.random() < s["no_phone"]:
        phone = None
    lat, lon = shifted(r, t["lat"], t["lon"], s["geo"])
    if r.random() < s["no_geo"]:
        lat = lon = None
    stars = None if r.random() < s["no_stars"] else float(t["stars"])
    return dict(name=name, address=addr, city=t["city"], lat=lat, lon=lon, phone=phone, stars=stars)


def room_name(cls, bed, style):
    if style == 1:
        return f"{cls} {bed}"
    if style == 2:
        return f"{ROOM_ABBR[cls]} {ROOM_ABBR[bed]}"
    return f"{cls} Room, " + ("2 Single Beds" if bed == "Twin" else f"1 {bed} Bed")


def offer(style, price_inr, board, k):
    if style == 1:
        return dict(board=board, price=round(price_inr / FX["USD"] / 2, 2), currency="USD", price_basis="per night", taxes="excluded",
                    cancellation="Refundable until 2 day(s) prior to arrival", payment="prepaid", availability="AVAILABLE")
    if style == 2:
        return dict(board={"RO": "ROOM ONLY", "BB": "BED & BREAKFAST"}[board], price=round(price_inr / 2, 2), currency="INR", price_basis="PER NIGHT",
                    taxes="INCL", cancellation="CXL 48HRS PRIOR", payment="PREPAY", availability=f"ALLOT {1 + k % 4}")
    return dict(board={"RO": "Room only", "BB": "Breakfast included"}[board], price=round(price_inr, 2), currency="INR", price_basis="total stay",
                taxes="included", cancellation="Free cancellation until 48 hours before check-in", payment="Pay now", availability=f"Available, {1 + k % 5} left")


def records(code, lid, t, pid, style):
    """One hotel's upsert and its offers: 2 rooms, 3 offers."""
    r = rng("rooms", code, pid)
    kinds = r.sample(ROOMS, 2)
    rooms = [dict(room_listing_id=f"{lid}-R{i + 1}", room_name=room_name(c, b, style), max_occupancy=2.0, size_m2=None) for i, (c, b) in enumerate(kinds)]
    up = dict(kind="upsert", listing_id=lid, supplier=code, version=1, hotel=copy_hotel(t, code, pid, style), rooms=rooms, photos=[],
              amenities=r.sample(["Wi-Fi", "Parking", "Restaurant", "Room service", "Air conditioning", "Swimming pool", "Gym", "Airport shuttle"], 3))
    rates = []
    for k, (room, board, extra) in enumerate(((0, "RO", 1.0), (0, "BB", 1.12), (1, "RO", 1.3))):
        rates.append(dict(kind="rate", offer_id=f"{lid}-O{k + 1}", room_listing_id=rooms[room]["room_listing_id"], supplier=code, version=1,
                          offer=offer(style, t["price"] * extra, board, k)))
    return up, rates


# ------------------------------------------------------------------ load suppliers
def pair_items(spec):
    """(listing id, hotel id, city k) for a "pair" supplier: hotel j goes to city j mod cities; the first overlap*n are shared with the other one."""
    n, ks, shared = spec["n"], spec["cities"], round(spec["overlap"] * spec["n"])
    for j in range(n):
        yield f"{spec['code']}-{j:06d}", (f"S{j}" if j < shared else f"U{spec['idx']}.{j}"), ks[j % len(ks)]


def pair_hotels_per_city(spec):
    return spec["n"] * (2 - spec["overlap"]) / len(spec["cities"])


def block_cities(block):
    return list(range(16 * block + 1, 16 * block + 17))


def catalogue_items(block, per_city):
    for k in block_cities(block):
        for i in range(per_city):
            yield f"TBO-L{k:03d}{i:05d}", f"K{k}.{i}", k


def block_items(spec):
    """A "block" supplier: 70% of TBO's hotels in its 16 cities, plus 30% hotels TBO does not have."""
    code, per, j = spec["code"], spec["per_city"], 0
    for k in block_cities(spec["block"]):
        for i in range(per):
            if rng(spec["seed"], "pick", code, k, i).random() < spec["copy"]:
                yield f"{code}-{j:06d}", f"K{k}.{i}", k
                j += 1
        for i in range(round((1 - spec["copy"]) * per)):
            yield f"{code}-{j:06d}", f"N{code}.{k}.{i}", k
            j += 1


def items(spec):
    return pair_items(spec) if spec["kind"] == "pair" else block_items(spec)


def key(spec):
    """Listing id -> true hotel, without making the records."""
    return {lid: pid for lid, pid, _ in items(spec)}


def city_size(spec):
    return pair_hotels_per_city(spec) if spec["kind"] == "pair" else spec["per_city"] * (2 - spec["copy"])


def write_dump(spec, out):
    style, size = spec.get("style", 1 + spec.get("idx", 0) % 2), city_size(spec)
    ups, rates = [], []
    for lid, pid, k in items(spec):
        u, rs = records(spec["code"], lid, true_hotel(pid, k, size, spec["seed"]), pid, style)
        ups.append(u)
        rates += rs
    return write_lines(out, spec["code"], ups, rates)


def write_lines(out, code, ups, rates):
    n = dict(hotels=len(ups), offers=len(rates))
    tmp = f"{out}.tmp"
    with open(tmp, "w") as f:
        f.write(json.dumps(dict(type="header", supplier=f"test supplier {code}", code=code, position=0, **n)) + "\n")
        for e in ups + rates:
            f.write(json.dumps(e, separators=(",", ":"), ensure_ascii=False) + "\n")
        f.write(json.dumps(dict(type="end", position=0, **n)) + "\n")
    os.replace(tmp, out)
    return n


def catalogue_rows(block, per_city, seed):
    """TBO's own hotels for a block of cities: (tbo_hotel_id, name, chain, address, locality, city, lat, lon, phone, stars), clean form."""
    size = per_city * 1.3
    for hid, pid, k in catalogue_items(block, per_city):
        t = true_hotel(pid, k, size, seed)
        a, b, c = t["phone"]
        yield (hid, t["name"], t["chain"] or "", f"{t['house']}, {t['street']}, {t['locality']}, {t['city']} {t['pin']}", t["locality"], t["city"],
               t["lat"], t["lon"], f"+91 {a} {b} {c}", t["stars"])


# ------------------------------------------------------------------ D, E, F: copies of A, B, C
COPIES = {
    "D": dict(src="A", folder="supplier1", drop=0.25, renoise=0.30, metres=300, no_phone=0.30, no_stars=0.20, currency="USD", rooms="abbr"),
    "E": dict(src="B", folder="supplier2", drop=0.20, renoise=0.40, metres=400, no_phone=0.25, no_stars=0.15, currency="AED", rooms="words"),
    "F": dict(src="C", folder="supplier3", drop=0.30, renoise=0.50, metres=500, no_phone=0.35, no_stars=0.25, currency="SGD", rooms="words"),
}
WORDS = {v: k for k, v in ROOM_ABBR.items()} | {"RM": "Room"}


def renoise(r, name):
    ops = r.sample(["typo", "abbr", "the", "upper", "and"], r.choice((1, 1, 2)))
    for op in ops:
        if op == "typo":
            name = typo(r, name)
        elif op == "abbr":
            name = abbreviate(r, name)
        elif op == "the":
            name = name[4:] if name.startswith("The ") else "The " + name
        elif op == "upper":
            name = name.upper()
        elif op == "and":
            name = name.replace(" & ", " and ") if " & " in name else name.replace(" and ", " & ")
    return name


def restyle_room(name, how):
    """"Deluxe Room, 1 Queen Bed, Pool View" <-> "DLX QN PV"."""
    if how == "abbr":
        s = name.replace("2 Single Beds", "Twin").replace("Junior Suite", "JRSTE")
        out = [("JR STE" if t == "JRSTE" else ROOM_ABBR[t]) for t in s.replace(",", " ").split() if t in ROOM_ABBR or t == "JRSTE"]
        return " ".join(out) or name.upper()
    out = []
    for t in name.replace("JR STE", "JRSTE").split():
        if t in ("SV", "CV", "GV", "PV"):
            out.append(WORDS[t] + " View")
        else:
            out.append("Junior Suite" if t == "JRSTE" else WORDS.get(t, t))
    return " ".join(out)


def convert_price(o, currency):
    inr = o["price"] * FX[o["currency"]]
    return dict(o, price=round(inr / FX[currency], 2), currency=currency)


def make_copies(out, seed=11):
    """D, E, F dumps and keys.json (listing -> property, room -> room type), from A, B and C's starting data and answer keys."""
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    import csv
    truth = {r["listing_id"]: r["property_id"] for r in csv.DictReader(open(ROOT / "tests/truth/supplier_listings_truth.csv"))}
    room_truth = {r["room_listing_id"]: r["room_type_id"] for r in csv.DictReader(open(ROOT / "tests/truth/room_listings_truth.csv"))}
    keys, rooms_key, counts = {}, {}, {}
    for code, c in COPIES.items():
        seed_dir = ROOT / "databases/suppliers" / c["folder"] / "data/seed"
        listings = [json.loads(x) for x in open(seed_dir / "listings.jsonl") if x.strip()]
        offers = [json.loads(x) for x in open(seed_dir / "offers.jsonl") if x.strip()]
        r = rng(seed, "copies", code)
        keep = [l for l in listings if r.random() >= c["drop"]]
        r.shuffle(keep)
        room_id, ups = {}, []
        for k, l in enumerate(keep):
            lid, h, hr = f"{code}-{k:05d}", dict(l["hotel"]), rng(seed, code, l["listing_id"])
            if hr.random() < c["renoise"]:
                h["name"] = renoise(hr, h["name"])
            h["lat"], h["lon"] = shifted(hr, h["lat"], h["lon"], c["metres"])
            if hr.random() < c["no_phone"]:
                h["phone"] = None
            if hr.random() < c["no_stars"]:
                h["stars"] = None
            rooms = []
            for i, x in enumerate(l["rooms"]):
                rid = room_id[x["room_listing_id"]] = f"{lid}-R{i + 1:02d}"
                rooms.append(dict(x, room_listing_id=rid, room_name=restyle_room(x["room_name"], c["rooms"])))
                if x["room_listing_id"] in room_truth:
                    rooms_key[rid] = room_truth[x["room_listing_id"]]
            ups.append(dict(l, listing_id=lid, supplier=code, version=1, hotel=h, rooms=rooms, photos=[]))
            keys[lid] = truth[l["listing_id"]]
        rates = []
        for o in offers:
            if o["room_listing_id"] in room_id:
                rates.append(dict(o, offer_id=f"{code}-O{len(rates):06d}", room_listing_id=room_id[o["room_listing_id"]], supplier=code, version=1,
                                  offer=convert_price(o["offer"], c["currency"])))
        counts[code] = write_lines(out / f"{code}.ndjson", code, ups, rates)
    (out / "keys.json").write_text(json.dumps(dict(seed=seed, listings=keys, rooms=rooms_key, counts=counts)))
    return counts


if __name__ == "__main__":
    if sys.argv[1:2] == ["dump"]:
        print(json.dumps(write_dump(json.loads(sys.argv[2]), sys.argv[3])))
    elif sys.argv[1:2] == ["copies"]:
        print(json.dumps(make_copies(sys.argv[2])))
    else:
        raise SystemExit(__doc__)
