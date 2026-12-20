"""
Synthetic multi-supplier hotel inventory.

One set of real-world "properties" is generated first (the hidden truth). Three
suppliers then each list a subset of those properties, each with its own habits
and noise, the way bedbanks and wholesalers actually differ:

  Supplier A  clean wholesaler   precise coordinates, phone usually present
  Supplier B  OTA-style feed     appends city to names, phone often missing
  Supplier C  local bedbank      typos, abbreviations, coarse geocoding, gaps

Hard negatives are planted on purpose, because they are what breaks real
matchers: sibling brands in the same compound (Holiday Inn / Holiday Inn
Express), the same chain in two localities of one city, and independent hotels
that share a common name ("Hotel Sai Palace") in different parts of a city.

Output: data/synthetic/listings.csv with a hidden `property_id` column used
only as ground truth.
"""
import csv
import math
import random
import re
from pathlib import Path

random.seed(7)
OUT = Path(__file__).parent / "data" / "synthetic"
OUT.mkdir(parents=True, exist_ok=True)

# city -> (lat, lon, phone prefix, pincode prefix, localities)
CITIES = {
    "Mumbai": (19.07, 72.87, "+91 22", "400", ["Andheri East", "Andheri West", "Bandra West", "Juhu", "Colaba", "Powai", "Lower Parel", "Santacruz East", "Vile Parle", "Fort"]),
    "New Delhi": (28.61, 77.21, "+91 11", "110", ["Connaught Place", "Karol Bagh", "Paharganj", "Aerocity", "Saket", "Nehru Place", "Chanakyapuri", "Lajpat Nagar", "Dwarka"]),
    "Bengaluru": (12.97, 77.59, "+91 80", "560", ["MG Road", "Whitefield", "Koramangala", "Indiranagar", "Electronic City", "Hebbal", "Marathahalli", "Jayanagar"]),
    "Goa": (15.49, 73.83, "+91 832", "403", ["Calangute", "Baga", "Candolim", "Anjuna", "Panaji", "Colva", "Vagator", "Arpora"]),
    "Jaipur": (26.91, 75.79, "+91 141", "302", ["MI Road", "C Scheme", "Bani Park", "Malviya Nagar", "Amer Road", "Vaishali Nagar", "Sindhi Camp"]),
    "Chennai": (13.08, 80.27, "+91 44", "600", ["T Nagar", "Egmore", "Guindy", "Nungambakkam", "Velachery", "OMR", "Mylapore"]),
    "Hyderabad": (17.39, 78.49, "+91 40", "500", ["Banjara Hills", "Jubilee Hills", "Hitech City", "Gachibowli", "Begumpet", "Secunderabad", "Abids"]),
    "Kolkata": (22.57, 88.36, "+91 33", "700", ["Park Street", "Salt Lake", "New Town", "Esplanade", "Howrah", "Ballygunge"]),
    "Udaipur": (24.58, 73.71, "+91 294", "313", ["Lake Pichola", "Fateh Sagar", "City Palace Road", "Hiran Magri", "Ambamata"]),
    "Kochi": (9.93, 76.27, "+91 484", "682", ["Fort Kochi", "Marine Drive", "Edappally", "Kakkanad", "MG Road", "Mattancherry"]),
    "Dubai": (25.20, 55.27, "+971 4", "", ["Deira", "Bur Dubai", "Downtown Dubai", "Dubai Marina", "Jumeirah", "Al Barsha", "Business Bay"]),
    "Bangkok": (13.75, 100.50, "+66 2", "10", ["Sukhumvit", "Silom", "Khao San", "Pratunam", "Riverside", "Siam", "Sathorn"]),
    "Singapore": (1.29, 103.85, "+65", "", ["Orchard", "Marina Bay", "Little India", "Chinatown", "Bugis", "Sentosa", "Clarke Quay"]),
    "Bali": (-8.65, 115.22, "+62 361", "803", ["Kuta", "Seminyak", "Ubud", "Nusa Dua", "Legian", "Sanur", "Jimbaran"]),
    "London": (51.51, -0.13, "+44 20", "", ["Paddington", "Kensington", "Covent Garden", "Kings Cross", "Earls Court", "Victoria", "Canary Wharf"]),
    "Phuket": (7.88, 98.39, "+66 76", "83", ["Patong", "Kata", "Karon", "Kamala", "Phuket Town", "Bang Tao"]),
}

CHAINS = [
    # (brand, sibling brand that may share the compound, star)
    ("Taj", "Vivanta", 5), ("Marriott", "Courtyard by Marriott", 5), ("JW Marriott", "Marriott Executive Apartments", 5),
    ("Holiday Inn", "Holiday Inn Express", 4), ("Novotel", "ibis", 4), ("Radisson Blu", "Radisson", 4),
    ("Hyatt Regency", "Hyatt Place", 5), ("Hilton", "Hilton Garden Inn", 5), ("Sheraton", "Four Points by Sheraton", 5),
    ("Lemon Tree Premier", "Lemon Tree Hotel", 4), ("Crowne Plaza", "Holiday Inn Express", 4), ("ITC", "Fortune Park", 5),
    ("Trident", "The Oberoi", 5), ("Ginger", None, 3), ("Treebo Trend", None, 3), ("FabHotel", None, 3),
    ("Sarovar Portico", "Sarovar Premiere", 4), ("The Park", None, 4), ("Le Meridien", "Westin", 5),
    ("Keys Select", None, 3), ("Citadines", None, 4), ("Mercure", "ibis Styles", 4),
]
INDEP_CORE = ["Sai", "Shree", "Royal", "Grand", "Blue", "Sea", "Lotus", "Krishna", "Galaxy", "Sunshine", "Pearl",
              "Imperial", "Heritage", "Palm", "Golden", "Silver", "Ocean", "Green", "Orchid", "Rose", "Comfort",
              "City", "Metro", "Star", "Crown", "Regal", "Classic", "Empire", "Paradise", "Landmark", "Shanti",
              "Ganga", "Mayur", "Ashoka", "Kamal", "Lake View", "Hill Top", "Sea Breeze", "Coconut Grove", "Silk Route",
              "Tulip", "Jasmine", "Maple", "Riverside", "Sunrise", "Sunset", "Harbour", "Coral", "Sapphire", "Emerald"]
INDEP_TYPE = ["Palace", "Residency", "Inn", "Suites", "Resort", "Lodge", "Retreat", "Villa", "Guest House",
              "Boutique Hotel", "Homestay", "Grand", "International", "Comforts", "Plaza", "Regency", "Continental"]
STREETS = ["Station", "Temple", "Market", "Beach", "Lake", "Church", "Gandhi", "Nehru", "Park", "Airport", "Ring",
           "Hill", "College", "Fort", "Main", "Link", "Cross", "Palace", "Garden", "Canal"]
STREET_KIND = ["Road", "Street", "Marg", "Lane", "Avenue"]


def jitter(lat, lon, metres):
    dlat = random.gauss(0, metres) / 111_000
    dlon = random.gauss(0, metres) / (111_000 * math.cos(math.radians(lat)))
    return lat + dlat, lon + dlon


def make_phone(prefix):
    return f"{prefix} {random.randint(2000, 9999)} {random.randint(1000, 9999)}"


# ------------------------------------------------------------- properties --
properties = []
pid = 0
for city, (clat, clon, ph, pin, locs) in CITIES.items():
    loc_centre = {l: jitter(clat, clon, 4000) for l in locs}
    n = random.randint(70, 110)
    used_indep = []
    city_props = []
    for _ in range(n):
        loc = random.choice(locs)
        lat, lon = jitter(*loc_centre[loc], 700)
        if random.random() < 0.42:
            brand, sibling, star = random.choice(CHAINS)
            name = random.choice([f"{brand} {city} {loc}", f"{brand} {loc}", f"{brand} {city}"])
            if brand in ("Ginger", "FabHotel", "Treebo Trend", "Keys Select"):
                name = f"{brand} {loc}"
            chain = brand
        else:
            # ~10% reuse a common independent name already used in this city -> homonyms
            if used_indep and random.random() < 0.12:
                core, typ = random.choice(used_indep)
            else:
                core, typ = random.choice(INDEP_CORE), random.choice(INDEP_TYPE)
                used_indep.append((core, typ))
            name = random.choice([f"Hotel {core} {typ}", f"The {core} {typ}", f"{core} {typ}"])
            chain, sibling, star = "", None, random.choice([2, 3, 3, 3, 4])
        street = f"{random.randint(1, 250)}, {random.choice(STREETS)} {random.choice(STREET_KIND)}"
        pincode = f"{pin}{random.randint(1, 99):03d}" if pin and len(pin) == 3 else (f"{pin}{random.randint(100, 999)}" if pin else "")
        p = dict(property_id=pid, name=name, chain=chain, street=street, locality=loc, city=city,
                 pincode=pincode, lat=lat, lon=lon, phone=make_phone(ph), stars=star)
        city_props.append(p)
        pid += 1
        # sibling property in the same compound -> hard negative
        if sibling and random.random() < 0.30:
            slat, slon = jitter(lat, lon, 60)
            sname = name.replace(chain, sibling, 1)
            city_props.append(dict(property_id=pid, name=sname, chain=sibling, street=street, locality=loc,
                                   city=city, pincode=pincode, lat=slat, lon=slon, phone=make_phone(ph),
                                   stars=max(3, star - 1)))
            pid += 1
    properties.extend(city_props)

# ------------------------------------------------------------- noise ops --
ABBR = {"International": "Intl", "Residency": "Res.", "Hotel": "Htl", "and": "&", "Road": "Rd", "Street": "St",
        "Avenue": "Ave", "Marg": "Mg", "Lane": "Ln", "Express": "Exp", "Suites": "Stes", "Apartments": "Apts",
        "Guest House": "GH", "Premier": "Prem.", "East": "E", "West": "W", "Courtyard by Marriott": "Courtyard"}


def typo(s, p=1.0):
    if len(s) < 4 or random.random() > p:
        return s
    i = random.randint(1, len(s) - 2)
    op = random.choice("sdit")
    if op == "s":
        return s[:i] + random.choice("aeiourstnl") + s[i + 1:]
    if op == "d":
        return s[:i] + s[i + 1:]
    if op == "i":
        return s[:i] + s[i] + s[i:]
    return s[:i] + s[i + 1] + s[i] + s[i + 2:]


def abbreviate(s, p):
    for k, v in ABBR.items():
        if re.search(rf"\b{re.escape(k)}\b", s) and random.random() < p:
            s = re.sub(rf"\b{re.escape(k)}\b", v, s)
    return s


def supplier_a(p):
    name = p["name"]
    if random.random() < 0.15:
        name = name.replace(f" {p['city']}", "")
    lat, lon = jitter(p["lat"], p["lon"], 25)
    return dict(name=name, address=f"{p['street']}, {p['locality']}, {p['city']} {p['pincode']}".strip(),
                city=p["city"], lat=round(lat, 6), lon=round(lon, 6),
                phone=p["phone"] if random.random() < 0.85 else "", stars=p["stars"])


def supplier_b(p):
    name = p["name"]
    if p["city"] not in name and random.random() < 0.6:
        name = f"{name}, {p['city']}"
    if random.random() < 0.25:
        name = name.replace("Hotel ", "").replace("The ", "")
    if random.random() < 0.15:
        name = typo(name)
    lat, lon = jitter(p["lat"], p["lon"], 15)
    stars = p["stars"] + (0.5 if random.random() < 0.1 else 0)
    addr = f"{p['street']}, {p['locality']}" if random.random() < 0.5 else f"{p['street']}, {p['city']}"
    phone = p["phone"] if random.random() < 0.40 else ""
    if phone and random.random() < 0.15:          # reservations desk, not the front desk
        phone = make_phone(p["phone"].rsplit(" ", 2)[0])
    return dict(name=name, address=addr, city=p["city"], lat=round(lat, 6), lon=round(lon, 6),
                phone=phone, stars=stars)


def supplier_c(p):
    name = abbreviate(p["name"], 0.5)
    name = typo(name, 0.35)
    if random.random() < 0.3:
        name = name.upper()
    if random.random() < 0.2 and p["locality"] in name:
        name = name.replace(p["locality"], "").replace("  ", " ").strip()
    street = abbreviate(p["street"], 0.7)
    if random.random() < 0.3:
        street = street.split(", ", 1)[1]                 # house number dropped
    addr = f"{street}, {p['locality']}, {p['city']}"
    if random.random() < 0.25:
        addr = f"Near {random.choice(['Bus Stand', 'Metro Station', 'Railway Station', 'Clock Tower'])}, " + addr
    addr = typo(addr, 0.3)
    r = random.random()
    if r < 0.10:                                         # geocoded to the locality, not the building
        lat, lon = jitter(p["lat"], p["lon"], 900)
    elif r < 0.13:
        lat, lon = None, None
    else:
        lat, lon = jitter(p["lat"], p["lon"], 120)
    phone = p["phone"].replace("+91 ", "0").replace(" ", "-") if random.random() < 0.6 else ""
    stars = None if random.random() < 0.15 else p["stars"] + (random.choice([-1, 1]) if random.random() < 0.1 else 0)
    return dict(name=name, address=addr, city=p["city"],
                lat=round(lat, 6) if lat else "", lon=round(lon, 6) if lon else "", phone=phone, stars=stars)


SUPPLIERS = [("A", supplier_a, 0.80), ("B", supplier_b, 0.70), ("C", supplier_c, 0.60)]
rows = []
for p in properties:
    for code, fn, coverage in SUPPLIERS:
        if random.random() < coverage:
            r = fn(p)
            r.update(listing_id=f"{code}-{len(rows):05d}", supplier=code, property_id=p["property_id"])
            rows.append(r)

cols = ["listing_id", "supplier", "name", "address", "city", "lat", "lon", "phone", "stars", "property_id"]
with open(OUT / "listings.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=cols)
    w.writeheader()
    for r in rows:
        w.writerow({c: ("" if r.get(c) is None else r.get(c)) for c in cols})

print(f"properties: {len(properties)}  listings: {len(rows)}  "
      f"by supplier: { {c: sum(r['supplier'] == c for r in rows) for c, _, _ in SUPPLIERS} }")
