"""
The test worlds and their changes, made on the host from a seed. Nothing here touches the system.

A world is 16 test cities ("Streamcity 01" ... "Streamcity 16"), far from every real city and from each other (more than 40 km, so the
ingestor never files a test hotel under another city), with H hotels in each. Its suppliers list those hotels:
  a catalogue companion (dump only, no live feed), so that a hotel change is matched against real candidates in its city;
  the live suppliers, each with its own share of the cities (so two suppliers live at the same time never share a partition).

State keeps every supplier's current data, so the host knows exactly what TBO must hold after any number of changes (Correct),
and which city (so which partition) every change goes to.
"""
import json
import random

PARTITIONS = 16
ADJ = ["Royal", "Grand", "Blue", "Green", "Silver", "Golden", "Lotus", "Palm", "Coral", "Amber", "Ivory", "Jade", "Ruby", "Sapphire", "Pearl",
       "Cedar", "Maple", "Orchid", "Saffron", "Indigo", "Crimson", "Sunrise", "Sunset", "Harbour", "Hilltop", "Lakeside", "Riverside", "Garden"]
NOUN = ["Residency", "Inn", "Suites", "Retreat", "Lodge", "Palace", "Court", "Plaza", "Towers", "Heritage", "Manor", "Haven", "Square", "Grove",
        "Bay", "Point", "House", "Villa", "Regency", "Park", "Comforts", "Stay", "Orchard", "Crest"]
STREET = ["MG Road", "Station Road", "Beach Road", "Temple Street", "Lake View Road", "Church Street", "Market Road", "Hill Road", "Ring Road",
          "Fort Road", "Canal Road", "Park Street"]
ROOMS = ["Deluxe Room, 1 King Bed", "Superior Twin Room"]


class World:
    """16 cities with H hotels each. lat0/lon0: the corner of the 4 x 4 grid of cities, 1.5 degrees apart (about 110-130 km)."""

    def __init__(self, name, prefix, hotels_per_city, seed, lat0=-40.0, lon0=60.0):
        self.name, self.H, self.seed = name, hotels_per_city, seed
        self.cities = [f"{prefix} {i + 1:02d}" for i in range(PARTITIONS)]
        self.centre = [(lat0 + (i // 4) * 1.5, lon0 + (i % 4) * 1.5) for i in range(PARTITIONS)]
        rng = random.Random(seed)
        self.hotels = []                     # index c * H + j
        for c, city in enumerate(self.cities):
            names = set()
            for j in range(hotels_per_city):
                while True:
                    n = f"{rng.choice(ADJ)} {rng.choice(NOUN)} {rng.choice(STREET).split()[0]}"
                    if n not in names:
                        names.add(n)
                        break
                la, lo = self.centre[c]
                self.hotels.append(dict(name=n, address=f"{rng.randint(1, 250)} {rng.choice(STREET)}, {city}", city=city,
                                        lat=round(la + rng.uniform(-0.03, 0.03), 6), lon=round(lo + rng.uniform(-0.03, 0.03), 6),
                                        phone=f"+00 {c:02d} {j:04d} {rng.randint(1000, 9999)}", stars=float(rng.choice([2, 3, 3, 4, 4, 5]))))

    def hotel(self, c, j):
        return self.hotels[c * self.H + j]


class Supplier:
    """One test supplier's data and its change log (the host's copy). cities: the city indices it lists."""

    def __init__(self, code, world, cities=None, noise=0.0, seed=0):
        self.code, self.world = code, world
        self.cities = list(range(PARTITIONS)) if cities is None else sorted(cities)
        self.rng = random.Random(f"{world.seed}-{code}-{seed}")
        self.seq = 0                         # last change number given out (the dump is taken at 0)
        self.listings, self.offers = {}, {}  # listing_id -> {version, deleted, hotel, rooms, c}; offer_id -> {version, price, availability, room, lid, c}
        for c in self.cities:
            for j in range(world.H):
                h = dict(world.hotel(c, j))
                if noise and self.rng.random() < noise:          # the same hotel as another supplier writes it
                    h["name"] = self.rng.choice([h["name"] + " Hotel", "Hotel " + h["name"], h["name"].replace("Residency", "Res.")])
                    h["lat"], h["lon"] = round(h["lat"] + self.rng.uniform(-3e-4, 3e-4), 6), round(h["lon"] + self.rng.uniform(-3e-4, 3e-4), 6)
                lid = f"{code}-{c:02d}{j:04d}"
                rooms = [dict(room_listing_id=f"{lid}-R{r + 1}", room_name=ROOMS[r], max_occupancy=2, size_m2=24 + 6 * r) for r in range(len(ROOMS))]
                self.listings[lid] = dict(version=1, deleted=False, hotel=h, rooms=rooms, c=c)
                for r in range(len(ROOMS)):
                    for k in range(2):
                        oid = f"{code}-O{c:02d}{j:04d}{r + 1}{k + 1}"
                        self.offers[oid] = dict(version=1, price=float(self.rng.randint(25, 160) * 100), availability=f"ALLOT {self.rng.randint(1, 9)}",
                                                room=rooms[r]["room_listing_id"], lid=lid, c=c, board="RO" if k == 0 else "BB")
        self._order = {}                     # (what, city tuple) -> [shuffled ids, next index]

    # ---------------------------------------------------------------- events, in TBO's message format
    def upsert(self, lid):
        L = self.listings[lid]
        return dict(kind="upsert", listing_id=lid, supplier=self.code, version=L["version"], hotel=dict(L["hotel"]), rooms=L["rooms"], photos=[],
                    amenities=["Wi-Fi", "Air conditioning"])

    def rate(self, oid):
        o = self.offers[oid]
        return dict(kind="rate", offer_id=oid, room_listing_id=o["room"], supplier=self.code, version=o["version"],
                    offer=dict(board=o["board"], price=o["price"], currency="INR", price_basis="total stay", taxes="included",
                               cancellation="Non-refundable", payment="prepaid", availability=o["availability"]))

    def dump(self):
        """The supplier's whole database at position 0, as JSON lines (header, hotels, offers, end)."""
        live = [lid for lid, L in self.listings.items() if not L["deleted"]]
        offers = [oid for oid, o in self.offers.items() if not self.listings[o["lid"]]["deleted"]]
        n = dict(position=self.seq, hotels=len(live), offers=len(offers))
        yield json.dumps(dict(n, type="header"))
        for lid in live:
            yield json.dumps(self.upsert(lid), separators=(",", ":"))
        for oid in offers:
            yield json.dumps(self.rate(oid), separators=(",", ":"))
        yield json.dumps(dict(n, type="end"))

    # ---------------------------------------------------------------- changes
    def _next(self, what, cities):
        """The next live listing or offer in a shuffled round over the given cities: each one once before any comes back."""
        key = (what, tuple(cities))
        if key not in self._order:
            pool = [k for k, v in (self.listings if what == "l" else self.offers).items() if v["c"] in set(cities)]
            self.rng.shuffle(pool)
            self._order[key] = [pool, 0]
        pool, i = self._order[key]
        for _ in range(len(pool)):
            k = pool[i % len(pool)]
            i += 1
            lid = k if what == "l" else self.offers[k]["lid"]
            if not self.listings[lid]["deleted"]:
                self._order[key][1] = i
                return k
        raise RuntimeError(f"{self.code}: nothing left to change in cities {cities}")

    def changes(self, n, hotel_share=0.2, cities=None, sold_out=0.1, delete_share=0.005):
        """n changes. Returns [(seq, city index, kind, event)]. hotel_share of them change a hotel (phone and stars, so it is matched
        again), delete_share of those remove the hotel and its offers; the rest change a price or availability (sold_out of those: sold out)."""
        cities = self.cities if cities is None else [c for c in cities if c in self.cities]
        out = []
        for _ in range(n):
            self.seq += 1
            if self.rng.random() < hotel_share:
                lid = self._next("l", cities)
                L = self.listings[lid]
                L["version"] += 1
                if self.rng.random() < delete_share:
                    L["deleted"] = True
                    e = dict(kind="delete", listing_id=lid, supplier=self.code, version=L["version"])
                else:
                    h = L["hotel"]
                    h["phone"] = h["phone"][:-4] + f"{self.rng.randint(0, 9999):04d}"
                    h["stars"] = float(int(h["stars"]) % 5 + 1)
                    e = self.upsert(lid)
            else:
                oid = self._next("o", cities)
                o = self.offers[oid]
                o["version"] += 1
                o["price"] = float(max(500, round(o["price"] * self.rng.uniform(0.85, 1.15), -1)))
                o["availability"] = "SOLD_OUT" if self.rng.random() < sold_out else f"ALLOT {self.rng.randint(1, 9)}"
                e = self.rate(oid)
            out.append((self.seq, self.listings[e.get("listing_id") or self.offers[e["offer_id"]]["lid"]]["c"], e["kind"], e))
        return out

    def expected(self):
        """What TBO must hold for this supplier now: listings {id: (version, deleted, phone, stars)}, offers {id: (version, total_inr, available, rooms_left)}."""
        listings = {lid: (L["version"], L["deleted"], None if L["deleted"] else L["hotel"]["phone"], None if L["deleted"] else L["hotel"]["stars"])
                    for lid, L in self.listings.items()}
        offers = {}
        for oid, o in self.offers.items():
            if self.listings[o["lid"]]["deleted"]:
                continue
            a = o["availability"]
            avail, left = (False, 0) if a == "SOLD_OUT" else (int(a.split()[1]) > 0, int(a.split()[1]))
            offers[oid] = (o["version"], o["price"], avail, left)
        return listings, offers


# ------------------------------------------------------------------ release schedules: seconds after the start, one per change
def steady(n, rate, start=0.0):
    return [start + i / rate for i in range(n)]


def burst(steady_rate, before_s, burst_n, after_s):
    """steady_rate per second for before_s, then burst_n changes at one instant, then steady again for after_s."""
    a = steady(int(steady_rate * before_s), steady_rate)
    b = [before_s] * burst_n
    c = steady(int(steady_rate * after_s), steady_rate, before_s + 1.0 / steady_rate)
    return a + b + c


def lines(changes, at):
    """The file the server loads: one JSON line per change: [seq, seconds after the start, kind, event]."""
    assert len(changes) == len(at)
    for (seq, _, kind, e), t in zip(changes, at):
        yield json.dumps([seq, round(t, 6), kind, e], separators=(",", ":"))
