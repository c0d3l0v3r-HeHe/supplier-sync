"""
The batch API tests' data, made the same way on the host and inside the ingestor container (Python 3.12 there, any 3.x here).

Two load suppliers in 16 test cities ("Batchcity 01" ... "Batchcity 16"), far from every real city and more than 40 km apart, so the
ingestor makes one new city for each, with consecutive ids, so on 16 different partitions:
  LA  every hotel; it has a whole-database feed and a batch feed, and all the changes come from it
  LB  a copy of about 70% of LA's hotels with other ids and noisy names, whole-database feed only: LA's hotel changes are matched
      against it, so a hotel change costs what it costs in real life (blocking, scoring, linking)

Changes are made from a seeded random generator written here (splitmix64), not Python's random, so the host and the container make
exactly the same changes from the same segments. Kinds:
  price   a new price and availability for one live offer (version + 1)
  hotel   a new version of one hotel: phone, stars, name or address changed, or one room taken away (its offers go with it)

Standard library only: this file is copied into the ingestor container.
"""
import json

CITIES = 16
MASK = (1 << 64) - 1
ROOMS = (("Standard Room, 1 Double Bed", 2, 18), ("Deluxe Room, 1 King Bed", 2, 26), ("Family Suite, 2 Queen Beds", 4, 40))
BOARDS = ("RO", "BB")
A = ("Silver", "Coral", "Amber", "Lotus", "Saffron", "Indigo", "Cedar", "Jasmine", "Marigold", "Opal", "Teak", "Monsoon", "Peacock",
     "Banyan", "Harbour", "Garnet", "Willow", "Sandal", "Emerald", "Ivory")
B = ("Lagoon", "Palace", "Gardens", "Heights", "Bay", "Court", "Retreat", "Square", "Park", "Point", "Crest", "Valley", "Plaza",
     "Grove", "Terrace", "Harbour View", "Springs", "Meadows", "Ridge", "Quarter")
K = ("Hotel", "Residency", "Inn", "Suites", "Resort", "Grand", "Boutique Hotel", "Lodge")
STREETS = ("MG Road", "Station Road", "Lake Road", "Church Street", "Temple Street", "Market Road", "Ring Road", "Beach Road")
AMENITIES = ("Wi-Fi", "Swimming pool", "Parking", "Restaurant", "Gym", "Airport shuttle", "Spa", "Room service")
MIX = {"prices": 0.0, "normal": 0.2, "half": 0.5}          # share of hotel changes


class Rng:
    """splitmix64: small, fast and the same in every Python version."""

    def __init__(self, seed):
        self.s = seed & MASK

    def u64(self):
        self.s = (self.s + 0x9E3779B97F4A7C15) & MASK
        z = self.s
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
        return z ^ (z >> 31)

    def below(self, n):
        return self.u64() % n

    def unit(self):
        return (self.u64() >> 11) / 9007199254740992.0

    def choice(self, xs):
        return xs[self.below(len(xs))]


def city_name(i):
    return f"Batchcity {i + 1:02d}"


def city_centre(i):
    """Southern Indian Ocean: 2.5 degrees apart (> 250 km), thousands of km from every TBO city."""
    return round(-48.0 + (i // 4) * 2.5, 4), round(60.0 + (i % 4) * 3.0, 4)


def offer_body(price, board, allot, refundable):
    return dict(board=board, price=price, currency="INR", price_basis="total stay", taxes="included",
                cancellation="Free cancellation until 48 hours before check-in" if refundable else "Non-refundable",
                payment="prepaid", availability=f"ALLOT {allot}")


class World:
    """Both suppliers' current data and LA's change log. apply(segment) adds a segment's changes and returns them."""

    def __init__(self, seed=7, per_city=250, overlap=0.7):
        self.seed, self.per_city, self.overlap = seed, per_city, overlap
        r = Rng(seed)
        self.hotels = {}          # listing_id -> dict(supplier, city, version, hotel, rooms, photos, amenities)
        self.offers = {}          # offer_id -> dict(supplier, room, listing, version, offer)
        self.live = []            # LA's offer ids that can still change (their room exists)
        self.where = {}           # offer id -> index in live
        self.la = []              # LA's listing ids
        self.segments = []
        self.seq = 0              # LA's log: last seq given out
        self.gone = {}            # listing -> rooms taken away (the last one comes back first)
        self.pending = []         # offers of a room that came back: sent as the next price changes
        self.old_version = {}     # removed offer -> its last version
        for c in range(CITIES):
            lat0, lon0 = city_centre(c)
            names = [(a, b, k) for a in A for b in B for k in K]
            order = list(range(len(names)))
            for j in range(per_city):                       # a different name for every hotel of the city
                x = j + r.below(len(order) - j)
                order[j], order[x] = order[x], order[j]
            for j in range(per_city):
                a, b, k = names[order[j]]
                lid = f"LA-{c + 1:02d}-{j + 1:04d}"
                lat, lon = round(lat0 + (r.below(9001) - 4500) / 1e5, 6), round(lon0 + (r.below(9001) - 4500) / 1e5, 6)
                hotel = dict(name=f"{a} {b} {k}", address=f"{1 + r.below(250)}, {r.choice(STREETS)}, {city_name(c)}", city=city_name(c),
                             lat=lat, lon=lon, phone=f"+99 {c + 1:02d} {1000000 + r.below(9000000)}", stars=float(2 + r.below(4)))
                rooms = [dict(room_listing_id=f"{lid}-R{n + 1}", room_name=nm, max_occupancy=occ, size_m2=sz) for n, (nm, occ, sz) in enumerate(ROOMS)]
                am = sorted({r.choice(AMENITIES) for _ in range(3)})
                self.add_hotel(lid, "LA", c, hotel, rooms, am, r, live=True)
                self.la.append(lid)
                if r.unit() < overlap:
                    self.add_hotel(lid.replace("LA-", "LB-"), "LB", c, noisy(hotel, r), [dict(x, room_listing_id=x["room_listing_id"].replace("LA-", "LB-"),
                                   room_name=x["room_name"].replace(", ", " - ")) for x in rooms], am, r, live=False)

    def add_hotel(self, lid, sup, city, hotel, rooms, amenities, r, live):
        self.hotels[lid] = dict(supplier=sup, city=city, version=1, hotel=hotel, rooms=rooms, photos=[], amenities=amenities)
        for room in rooms:
            for n, board in enumerate(BOARDS):
                oid = f"{room['room_listing_id']}-O{n + 1}"
                price = 3000 + 500 * self.hotels[lid]["rooms"].index(room) + 400 * n + 100 * r.below(60)
                self.offers[oid] = dict(supplier=sup, room=room["room_listing_id"], listing=lid, version=1,
                                        offer=offer_body(price, board, 1 + r.below(9), r.unit() < 0.6))
                if live:
                    self.where[oid] = len(self.live)
                    self.live.append(oid)

    # ---------------------------------------------------------------- what the suppliers send
    def upsert(self, lid):
        h = self.hotels[lid]
        return dict(kind="upsert", listing_id=lid, supplier=h["supplier"], version=h["version"], hotel=dict(h["hotel"]),
                    rooms=[dict(x) for x in h["rooms"]], photos=list(h["photos"]), amenities=list(h["amenities"]))

    def rate(self, oid):
        o = self.offers[oid]
        return dict(kind="rate", offer_id=oid, room_listing_id=o["room"], supplier=o["supplier"], version=o["version"], offer=dict(o["offer"]))

    def dump(self, sup):
        """The supplier's whole database as ndjson lines (bytes), as the real suppliers serve /db."""
        ids = [i for i, h in self.hotels.items() if h["supplier"] == sup]
        rows = []
        for lid in ids:
            rows.append(self.upsert(lid))
            for room in self.hotels[lid]["rooms"]:
                rows += [self.rate(f"{room['room_listing_id']}-O{n + 1}") for n in range(len(BOARDS)) if f"{room['room_listing_id']}-O{n + 1}" in self.offers]
        head = dict(position=self.seq if sup == "LA" else 0, hotels=len(ids), offers=sum(r["kind"] == "rate" for r in rows))
        lines = [dict(head, type="header"), *rows, dict(head, type="end")]
        return b"".join(json.dumps(x, separators=(",", ":")).encode() + b"\n" for x in lines)

    def city_of(self, e):
        """The test city (0-15) a change belongs to: hotel changes by their hotel, prices by their offer's hotel."""
        lid = e["listing_id"] if e["kind"] == "upsert" else e["room_listing_id"].rsplit("-R", 1)[0]     # also for an offer removed since
        return self.hotels[lid]["city"]

    # ---------------------------------------------------------------- LA's changes
    def apply(self, seg):
        """seg: dict(seed, n, mix). Returns the n changes in order; each is (seq, event)."""
        r, share = Rng(seg["seed"]), MIX[seg["mix"]] if isinstance(seg["mix"], str) else float(seg["mix"])
        out = []
        for i in range(seg["n"]):
            self.seq += 1
            if self.pending:                                      # a room that came back gets its offers first
                e = self.price_change(r)
            else:
                e = self.hotel_change(r, room_back=seg["n"] - i - 1 >= len(BOARDS)) if r.unit() < share else self.price_change(r)
            out.append((self.seq, e))
        self.segments.append(dict(seg))
        return out

    def price_change(self, r):
        if self.pending:                                          # a room came back: its offers return, one change each
            oid, room, lid, body = self.pending.pop(0)
            self.offers[oid] = dict(supplier="LA", room=room, listing=lid, version=self.old_version.pop(oid, 1) + 1, offer=body)
            self.where[oid] = len(self.live)
            self.live.append(oid)
            return self.rate(oid)
        oid = self.live[r.below(len(self.live))]
        o = self.offers[oid]
        body = dict(o["offer"])
        body["price"] = max(500, body["price"] * (85 + r.below(31)) // 100)
        body["availability"] = f"ALLOT {r.below(10)}"           # 0: sold out
        o["version"] += 1
        o["offer"] = body
        return self.rate(oid)

    def hotel_change(self, r, room_back=True):
        lid = self.la[r.below(len(self.la))]
        h = self.hotels[lid]
        x, hotel = r.below(100), dict(h["hotel"])
        back = self.gone.get(lid)
        if x < 15 and back and room_back and (len(h["rooms"]) == 1 or r.below(2)):     # a room taken away earlier comes back; its offers follow
            room = back.pop()
            h["rooms"] = h["rooms"] + [room]
            for n, board in enumerate(BOARDS):
                self.pending.append((f"{room['room_listing_id']}-O{n + 1}", room["room_listing_id"], lid,
                                     offer_body(3000 + 100 * r.below(60), board, 1 + r.below(9), r.unit() < 0.6)))
        elif x < 15 and len(h["rooms"]) > 1:                        # a room taken away: its offers are removed
            gone = h["rooms"][-1]
            h["rooms"] = h["rooms"][:-1]
            self.gone.setdefault(lid, []).append(gone)
            for n in range(len(BOARDS)):
                self.drop_offer(f"{gone['room_listing_id']}-O{n + 1}")
            self.pending = [x for x in self.pending if not x[0].startswith(gone["room_listing_id"] + "-")]
        elif x < 50:
            hotel["phone"] = f"+99 {h['city'] + 1:02d} {1000000 + r.below(9000000)}"
        elif x < 70:
            hotel["stars"] = float(2 + r.below(4))
        elif x < 85:                                              # the name changes: the matcher looks again
            hotel["name"] = hotel["name"][:-len(" (new wing)")] if hotel["name"].endswith(" (new wing)") else hotel["name"] + " (new wing)"
        else:
            hotel["address"] = f"{1 + r.below(250)}, {r.choice(STREETS)}, {city_name(h['city'])}"
        h["hotel"], h["version"] = hotel, h["version"] + 1
        return self.upsert(lid)

    def drop_offer(self, oid):
        if oid not in self.offers:
            return
        self.old_version[oid] = self.offers.pop(oid)["version"]
        i = self.where.pop(oid)
        last = self.live.pop()
        if last != oid:
            self.live[i] = last
            self.where[last] = i


def noisy(h, r):
    """LB's spelling of a hotel: shorter or abbreviated name, other address format, phone written differently, a few metres off."""
    name = h["name"]
    x = r.below(4)
    if x == 0:
        name = name.replace("Hotel", "Htl").replace("Residency", "Res.")
    elif x == 1:
        name = name.upper()
    elif x == 2:
        name = " ".join(name.split()[:2])
    num, street, city = h["address"].split(", ")
    digits = h["phone"].replace("+", "").replace(" ", "")
    return dict(name=name, address=f"{street} {num}, {city}" if r.below(2) else h["address"], city=h["city"],
                lat=round(h["lat"] + (r.below(101) - 50) / 1e5, 6), lon=round(h["lon"] + (r.below(101) - 50) / 1e5, 6),
                phone="00" + digits if r.below(2) else h["phone"], stars=h["stars"])


def encode(seq, e):
    """One change as the batch API serves it: the event with its seq."""
    return json.dumps(dict(e, seq=seq), separators=(",", ":")).encode()


def digest(items):
    """What the server reports for a segment: the host checks it made exactly the same changes."""
    import hashlib
    return hashlib.sha1(b"\n".join(encode(s, e) for s, e in items)).hexdigest()
