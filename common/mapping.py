"""
Applies a supplier's saved schema mapping (made in the console, kept in supplier.mapping): its own field names -> the one message
format the rest of the system reads. No mapping saved: the supplier already sends that format, and nothing is changed.

A link is {"tbo": "hotel.name", "src": "property:info.title"}: records whose kind (or type) is "property", field info.title.
Which kind of record is a hotel, a price or a removal follows from the links themselves.
"""
import re

HOTEL = ("name", "chain", "address", "locality", "city", "lat", "lon", "phone", "stars")
TERMS = {"offer.total_inr": "price", "offer.board": "board", "offer.free_cancel_h": "cancellation", "offer.pay_at_hotel": "payment", "offer.available": "availability"}
# fields beside the price that say how to read it (TBO has no column for them, so they cannot be linked)
BESIDE = {"currency": ("currency", "cur", "ccy", "currencycode"), "price_basis": ("pricebasis", "basis", "per", "rateper"),
          "taxes": ("taxes", "tax", "taxincluded", "vat")}
NUMBERS = {"lat", "lon", "stars", "max_occupancy", "size_m2", "width", "height"}


def get(rec, path):
    if path == "$":
        return rec
    for k in path.split("."):
        if not isinstance(rec, dict):
            return None
        rec = rec.get(k)
    return rec


def number(v):
    if isinstance(v, str):
        m = re.search(r"-?\d+(\.\d+)?", v)
        return float(m.group()) if m else None
    return v


class Mapping:
    def __init__(self, code, doc):
        self.code, links = code, (doc or {}).get("links") or []
        self.on = bool(links)
        if not self.on:
            return
        self.src = {ln["tbo"]: ln["src"].split(":", 1) for ln in links if ":" in ln["src"]}
        need = [t for t in ("hotel.name", "supplier_listing.listing_id", "supplier_listing.version") if t not in self.src]
        if need:
            raise ValueError(f"the schema mapping of {code} has no field for {', '.join(need)}")
        self.hotel_kind = self.src["hotel.name"][0]
        self.rate_kind = self.src.get("offer.offer_id", [None])[0]

    def path(self, tbo):
        return self.src[tbo][1] if tbo in self.src else None

    def items(self, rec, fields):
        """A list inside the record: fields = {our name: path with one []}. Plain values come back as they are."""
        fields = {k: p for k, p in fields.items() if p and "[]" in p}
        if not fields:
            return []
        base = next(iter(fields.values())).split("[]")[0]
        out = []
        for x in get(rec, base) or []:
            row = {}
            for k, p in fields.items():
                b, rest = p.split("[]", 1)
                if b == base:
                    v = get(x, rest[1:]) if rest else x
                    row[k] = number(v) if k in NUMBERS else v
            out.append(row)
        return out

    def apply(self, e):
        """One record of the supplier -> our format, or None when nothing is mapped for its kind."""
        if not self.on:
            return e
        kind = str(e.get("kind") or e.get("type") or "record")
        lid, ver = get(e, self.path("supplier_listing.listing_id")), get(e, self.path("supplier_listing.version"))
        if kind == self.hotel_kind:
            hotel = {}
            for f in HOTEL:
                if p := self.path("hotel." + f):
                    v = get(e, p)
                    hotel[f] = number(v) if f in NUMBERS else v
            rooms = self.items(e, dict(room_listing_id=self.path("supplier_room.room_listing_id"), room_name=self.path("supplier_room.room_name") or self.path("room_type.room_name"),
                                       max_occupancy=self.path("room_type.max_occupancy"), size_m2=self.path("room_type.size_m2")))
            photos = self.items(e, dict(url=self.path("photo.file"), width=self.path("photo.width"), height=self.path("photo.height")))
            return dict(kind="upsert", listing_id=lid, supplier=self.code, version=int(ver), hotel=hotel, rooms=rooms, photos=photos,
                        amenities=[x["a"] for x in self.items(e, dict(a=self.path("amenity.amenity")))])
        if kind == self.rate_kind:
            offer = {name: get(e, self.path(t)) for t, name in TERMS.items() if self.path(t)}
            head = (self.path("offer.total_inr") or "").rpartition(".")[0]
            near = (get(e, head) if head else e) or {}
            for name, words in BESIDE.items():
                offer[name] = next((v for k, v in near.items() if re.sub(r"[^a-z]", "", k.lower()) in words), None)
            return dict(kind="rate", offer_id=get(e, self.path("offer.offer_id")), room_listing_id=get(e, self.path("offer.room_listing_id")), supplier=self.code,
                        version=int(get(e, self.path("offer.version"))), offer=offer)
        if lid is not None and ver is not None:                # neither a hotel nor a price, but about one of its hotels: a removal
            return dict(kind="delete", listing_id=lid, supplier=self.code, version=int(ver))
        return None
